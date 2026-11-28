# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # Live Ethereum whale transfers
# MAGIC Run all to resume after the highest block saved in Bronze. An empty table starts three blocks from the tip, counting the tip itself. Each run follows up to three head observations and saves at most `max_blocks` blocks. For a restart check, set the widget to 2 and run twice. The second run's first block should immediately follow the first run's last block.

# COMMAND ----------

from pathlib import Path
from importlib import reload
import sys

import requests

sys.path.insert(0, str(Path("../src").resolve()))
import eth_whales

reload(eth_whales)  # Pick up synced helper changes in an already attached notebook.
dbutils.widgets.text("max_blocks", "60", "Maximum blocks per run")
max_blocks = int(dbutils.widgets.get("max_blocks"))
if max_blocks < 1:
    raise ValueError("Set max_blocks to a positive integer")

# COMMAND ----------

table = "blockchain_project.bronze.eth_live_whale_blocks"
view = "blockchain_project.gold.eth_live_whale_transfers"
schema = """
    block_number BIGINT, block_hash STRING, parent_hash STRING, block_time TIMESTAMP,
    observed_at TIMESTAMP, tx_count BIGINT,
    whales ARRAY<STRUCT<transaction_hash:STRING,from_address:STRING,to_address:STRING,value_eth:DECIMAL(38,18)>>
"""
spark.conf.set("spark.sql.session.timeZone", "UTC")
spark.sql(f"CREATE TABLE IF NOT EXISTS {table} ({schema}) USING DELTA")
spark.sql(f"""
    CREATE VIEW IF NOT EXISTS {view} AS
    SELECT b.block_number, b.block_hash, b.block_time, b.observed_at, w.*
    FROM {table} b LATERAL VIEW explode(b.whales) matches AS w
""")

# COMMAND ----------

saved = spark.sql(f"""
    SELECT block_number, collect_set(block_hash) AS hashes
    FROM {table}
    WHERE block_number = (SELECT max(block_number) FROM {table})
    GROUP BY block_number
""").first()
checkpoint = None
if saved is not None:
    if len(saved.hashes) != 1:
        raise RuntimeError(f"Expected one saved hash at block {saved.block_number}. Inspect Bronze before resuming.")
    checkpoint = {"block_number": saved.block_number, "block_hash": saved.hashes[0]}
    print(f"RESUMING | saved={saved.block_number} | next={saved.block_number + 1}")
else:
    print("STARTING | Bronze is empty")

heights = []


def publish(block):
    # One transaction per block hash, including blocks that had zero matches.
    # Overlapping captures reuse the same Delta transaction ID.
    (spark.createDataFrame([block], schema).write.format("delta").mode("append")
     .option("txnAppId", f"eth-whales-v1/{block['block_hash']}").option("txnVersion", 0)
     .saveAsTable(table))
    heights.append(block["block_number"])
    print(f"Block {block['block_number']:,} | {block['tx_count']} transactions | {len(block['whales'])} whales")


with requests.Session() as session:
    def call(method, params):
        return eth_whales.rpc(session, method, params)

    if int(call("eth_chainId", []), 16) != 1:
        raise ValueError("Expected Ethereum mainnet")
    blocks, whales = eth_whales.capture(call, publish, checkpoint=checkpoint, max_blocks=max_blocks)
    head = int(call("eth_blockNumber", []), 16)

print(f"LIVE ETH | {blocks} blocks observed | {whales} transfers over 100 ETH")
if heights:
    first, last = heights[0], heights[-1]
    stored = spark.sql(f"""
        SELECT count(*) AS total_rows, count(DISTINCT block_number) AS distinct_heights
        FROM {table} WHERE block_number BETWEEN {first} AND {last}
    """).first()
    assert stored.total_rows == stored.distinct_heights == blocks == last - first + 1, "Gap or duplicate in Bronze"
    if checkpoint is not None:
        assert first == saved.block_number + 1, "First block did not follow the saved checkpoint"
    result = "RESUME PASS" if saved is not None else "INITIAL CAPTURE"
    print(f"{result} | previous={saved.block_number if saved else 'empty'} | first={first} | last={last} | "
          f"blocks={blocks} | head={head} | blocks_behind={max(0, head - last)}")
else:
    print(f"NO NEW BLOCKS IN POLLS | saved={saved.block_number} | head={head}")

# COMMAND ----------

display(spark.table(view).orderBy("block_number", ascending=False).limit(20))
