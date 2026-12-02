"""Capture Ethereum blocks, their transactions and receipts, and native ETH whale transfers."""
import json
import time
from datetime import datetime, timezone
from decimal import Decimal

import requests

RPC_URL = "https://ethereum-rpc.publicnode.com"
WEI_PER_ETH = 10**18
THRESHOLD_ETH = 100  # Same strict threshold as the existing Gold whale table.
BRONZE_TABLE = "blockchain_project.bronze.eth_live_whale_blocks"
FEED_TYPE = """STRUCT<header_json:STRING, log_count:BIGINT, transactions:ARRAY<STRUCT<
    transaction_hash:STRING, value_wei:STRING, transaction_json:STRING, receipt_json:STRING>>>"""
BLOCK_SCHEMA = f"""
    block_number BIGINT, block_hash STRING, parent_hash STRING, block_time TIMESTAMP,
    observed_at TIMESTAMP, tx_count BIGINT,
    whales ARRAY<STRUCT<transaction_hash:STRING,from_address:STRING,to_address:STRING,value_eth:DECIMAL(38,18)>>,
    feed {FEED_TYPE}
"""


def prepare_feed(spark):
    from eth_feed_views import prepare_views

    spark.sql(f"CREATE TABLE IF NOT EXISTS {BRONZE_TABLE} ({BLOCK_SCHEMA}) USING DELTA")
    if "feed" not in spark.table(BRONZE_TABLE).columns:
        # Existing whale-only rows keep NULL, including for their unknown transaction/log coverage.
        try:
            spark.sql(f"ALTER TABLE {BRONZE_TABLE} ADD COLUMNS (feed {FEED_TYPE})")
        except Exception:
            if "feed" not in spark.table(BRONZE_TABLE).columns:
                raise
    prepare_views(spark, BRONZE_TABLE)


def saved_block(spark):
    row = spark.sql(f"""
        SELECT block_number, collect_set(block_hash) AS hashes
        FROM {BRONZE_TABLE}
        WHERE block_number = (SELECT max(block_number) FROM {BRONZE_TABLE})
        GROUP BY block_number
    """).first()
    if row is None:
        return None
    if len(row.hashes) != 1:
        raise RuntimeError(f"Expected one saved hash at block {row.block_number}. Inspect Bronze before resuming.")
    return {"block_number": row.block_number, "block_hash": row.hashes[0]}


def append_block(spark, block):
    frame = spark.createDataFrame([block], BLOCK_SCHEMA)
    append_range(spark, frame, [block["block_hash"]], block["block_number"], block["parent_hash"])


def append_range(spark, frame, hashes, first, parent):
    """Append any missing suffix. Competing writers share one Delta transaction per predecessor."""
    last = first + len(hashes) - 1
    while True:
        tip = saved_block(spark)
        height = tip["block_number"] if tip else first - 1
        if height < first - 1:
            raise RuntimeError(f"Gap before block {first}: durable tip is {height}")
        if height > last:
            row = spark.sql(f"SELECT block_hash FROM {BRONZE_TABLE} WHERE block_number = {last}").first()
            if row is None or row.block_hash != hashes[-1]:
                raise RuntimeError(f"Conflicting saved block at {last}")
            return
        if tip:
            expected = parent if height < first else hashes[height - first]
            if tip["block_hash"] != expected:
                raise RuntimeError(f"Conflicting saved block at {height}")
        if height == last:
            return
        # If two requests start at this tip, Delta accepts only one. Re-read the
        # winner's tip before trying any remaining suffix, even after an ambiguous retry.
        predecessor = str(height) if tip else 'bootstrap'
        (frame.where(f"block_number > {height}").write.format("delta").mode("append")
         .option("txnAppId", f"eth-whales-after/{predecessor}").option("txnVersion", 0)
         .saveAsTable(BRONZE_TABLE))


def rpc(session, method, params):
    for attempt in range(3):
        try:
            response = session.post(RPC_URL, json={"jsonrpc": "2.0", "id": 1, "method": method,
                                                   "params": params}, timeout=(4, 12))
            response.raise_for_status()
            body = response.json()
            if "error" in body:
                raise RuntimeError(f"{method}: {body['error']}")
            return body["result"]
        except requests.HTTPError as err:
            if err.response.status_code not in (429, 500, 502, 503, 504) or attempt == 2:
                raise
            delay = err.response.headers.get("Retry-After", "")
            if delay.isdigit() and int(delay) > 12:
                raise
            time.sleep(int(delay) if delay.isdigit() else 2 ** attempt)
        except (requests.ConnectionError, requests.Timeout):
            if attempt == 2:
                raise
            time.sleep(2 ** attempt)


def rpc_json(data):
    return json.dumps(data, separators=(",", ":"), allow_nan=False)


def check_location(record, height, block_hash, index, tx_hash, hash_field):
    if (record[hash_field] != tx_hash or record["blockHash"] != block_hash
            or int(record["blockNumber"], 16) != height or int(record["transactionIndex"], 16) != index):
        raise RuntimeError(f"Transaction or receipt data disagrees with block {height}, transaction {index}")


def observe_block(call, height):
    block = call("eth_getBlockByNumber", [hex(height), True])
    if not block or int(block["number"], 16) != height:
        raise RuntimeError(f"Block {height} is unavailable. Retry this capture.")
    txs = block["transactions"]
    receipts = call("eth_getBlockReceipts", [hex(height)]) if txs else []
    if not isinstance(receipts, list) or len(receipts) != len(txs):
        raise RuntimeError(f"Incomplete receipts for block {height}. Retry this capture.")
    receipts_by_hash = {receipt["transactionHash"]: receipt for receipt in receipts}
    captured, whales = [], []
    log_count = 0
    for index, tx in enumerate(txs):
        tx_hash = tx["hash"]
        check_location(tx, height, block["hash"], index, tx_hash, "hash")
        receipt = receipts_by_hash.pop(tx_hash, None)
        if receipt is None:
            raise RuntimeError(f"Missing or duplicate receipt for {tx_hash} in block {height}")
        check_location(receipt, height, block["hash"], index, tx_hash, "transactionHash")
        logs = receipt["logs"]
        if not isinstance(logs, list):
            raise RuntimeError(f"Missing receipt logs for {tx_hash}")
        for log in logs:
            check_location(log, height, block["hash"], index, tx_hash, "transactionHash")
            if log.get("removed") or int(log["logIndex"], 16) != log_count:
                raise RuntimeError(f"Removed or out-of-order log in block {height}, transaction {tx_hash}")
            log_count += 1
        wei = int(tx["value"], 16)
        captured.append((tx_hash, str(wei), rpc_json(tx), rpc_json(receipt)))
        if int(receipt["status"], 16) == 1 and wei > THRESHOLD_ETH * WEI_PER_ETH:
            whales.append((tx_hash, tx["from"], tx["to"] or receipt["contractAddress"], Decimal(f"{wei}e-18")))
    header = {key: value for key, value in block.items() if key != "transactions"}
    return {"block_number": height, "block_hash": block["hash"], "parent_hash": block["parentHash"],
            "block_time": datetime.fromtimestamp(int(block["timestamp"], 16), timezone.utc),
            "observed_at": datetime.now(timezone.utc), "tx_count": len(block["transactions"]),
            "whales": whales, "feed": (rpc_json(header), log_count, captured)}


def capture(call, publish, *, checkpoint=None, max_blocks=60, polls=3, pause=time.sleep):
    """Follow consecutive heights from the last committed block, or bootstrap near the tip."""
    if max_blocks < 1:
        raise ValueError("max_blocks must be positive")
    previous = checkpoint
    count = matches = 0
    for poll in range(polls):
        if poll:
            pause(12)
        head = int(call("eth_blockNumber", []), 16)
        if previous is not None and head < previous["block_number"]:
            raise RuntimeError(f"RPC head {head} is behind saved block {previous['block_number']}. Retry later.")
        if previous is not None and head == previous["block_number"]:
            tip = call("eth_getBlockByNumber", [hex(head), False])
            if tip is None or tip["hash"] != previous["block_hash"]:
                raise RuntimeError(f"Saved block {head} disagrees with the RPC chain. Check the saved hash.")
        start = max(0, head - 2) if previous is None else previous["block_number"] + 1
        for height in range(start, min(head + 1, start + max_blocks - count)):
            block = observe_block(call, height)
            if previous is not None and previous["block_hash"] != block["parent_hash"]:
                raise RuntimeError(f"Block {height} does not extend saved hash {previous['block_hash']}. "
                                   "Check the saved block against the RPC chain before resuming.")
            publish(block)
            previous = block
            count += 1
            matches += len(block["whales"])
        if count == max_blocks:
            break
    return count, matches
