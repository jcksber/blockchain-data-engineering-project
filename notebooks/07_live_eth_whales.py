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

table = eth_whales.BRONZE_TABLE
view = "blockchain_project.gold.eth_live_whale_transfers"
spark.conf.set("spark.sql.session.timeZone", "UTC")
eth_whales.prepare_feed(spark)

# COMMAND ----------

checkpoint = eth_whales.saved_block(spark)
if checkpoint is not None:
    print(f"RESUMING | saved={checkpoint['block_number']} | next={checkpoint['block_number'] + 1}")
else:
    print("STARTING | Bronze is empty")

heights = []


def publish(block):
    eth_whales.append_block(spark, block)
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
        assert first == checkpoint["block_number"] + 1, "First block did not follow the saved checkpoint"
    result = "RESUME PASS" if checkpoint is not None else "INITIAL CAPTURE"
    print(f"{result} | previous={checkpoint['block_number'] if checkpoint else 'empty'} | first={first} | last={last} | "
          f"blocks={blocks} | head={head} | blocks_behind={max(0, head - last)}")
else:
    print(f"NO NEW BLOCKS IN POLLS | saved={checkpoint['block_number']} | head={head}")

# COMMAND ----------

display(spark.table(view).orderBy("block_number", ascending=False).limit(20))
