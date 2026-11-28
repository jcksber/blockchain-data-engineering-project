"""Observe top-level native ETH transfers in recently mined mainnet blocks."""
import time
from datetime import datetime, timezone
from decimal import Decimal

import requests

RPC_URL = "https://ethereum-rpc.publicnode.com"
WEI_PER_ETH = 10**18
THRESHOLD_ETH = 100  # Same strict threshold as the existing Gold whale table.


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


def observe_block(call, height):
    block = call("eth_getBlockByNumber", [hex(height), True])
    if not block or int(block["number"], 16) != height:
        raise RuntimeError(f"Block {height} is unavailable. Retry this capture.")
    whales = []
    for tx in block["transactions"]:
        wei = int(tx["value"], 16)
        if wei <= THRESHOLD_ETH * WEI_PER_ETH:
            continue
        receipt = call("eth_getTransactionReceipt", [tx["hash"]])
        if (not receipt or receipt["blockHash"] != block["hash"]
                or receipt["transactionHash"] != tx["hash"]):
            raise RuntimeError(f"Receipt disagrees with block {height}. Retry this capture.")
        if int(receipt["status"], 16) == 1:
            whales.append((tx["hash"], tx["from"], tx["to"] or receipt["contractAddress"],
                           Decimal(wei).scaleb(-18)))
    return {"block_number": height, "block_hash": block["hash"], "parent_hash": block["parentHash"],
            "block_time": datetime.fromtimestamp(int(block["timestamp"], 16), timezone.utc),
            "observed_at": datetime.now(timezone.utc), "tx_count": len(block["transactions"]),
            "whales": whales}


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
