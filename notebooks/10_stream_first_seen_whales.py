# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # Stream first-seen ETH whale senders
# MAGIC Run all on serverless compute. The scheduled run fetches consecutive Ethereum blocks within an acquisition budget and drains the sender stream once. Interactive rounds retain the 12-block restart exercise. The first drain includes the saved Bronze history. Later drains resume from the same Delta source offset. The Gold table keeps the earliest captured transfer over 100 ETH for each sender, including senders with no wallet profile.

# COMMAND ----------

import sys
import time
from importlib import reload
from pathlib import Path

import requests

sys.path.insert(0, str(Path("../src").resolve()))
import eth_whales

reload(eth_whales)
dbutils.widgets.text("rounds", "3", "Capture and stream rounds")
rounds = int(dbutils.widgets.get("rounds"))
if rounds < 1:
    raise ValueError("Set rounds to a positive integer")

dbutils.widgets.text("capture_seconds", "0", "Budget for scheduled RPC acquisition (0 uses rounds)")
dbutils.widgets.text("max_blocks", "1600", "Scheduled block limit")
capture_seconds = int(dbutils.widgets.get("capture_seconds"))
max_blocks = int(dbutils.widgets.get("max_blocks"))
if not 0 <= capture_seconds <= 300 or not 1 <= max_blocks <= 2000:
    raise ValueError("Use 0–300 seconds and 1–2000 blocks")

eth_whales.prepare_feed(spark)  # Apply the additive Bronze schema before opening the stream.
spark.sql("CREATE VOLUME IF NOT EXISTS blockchain_project.bronze.eth_whale_checkpoints")
checkpoint_path = "/Volumes/blockchain_project/bronze/eth_whale_checkpoints/first_seen_senders_v1"
spark.sql("""
    CREATE TABLE IF NOT EXISTS blockchain_project.gold.eth_first_seen_whale_senders (
        sender STRING NOT NULL, block_number BIGINT NOT NULL, whale_index INT NOT NULL,
        block_hash STRING, transaction_hash STRING, block_time TIMESTAMP, value_eth DECIMAL(38,18)
    ) USING DELTA TBLPROPERTIES ('delta.isolationLevel' = 'Serializable')
""")

# COMMAND ----------

def record_first_sightings(batch, batch_id):
    batch.createOrReplaceTempView("whale_sightings_batch")
    batch.sparkSession.sql("""
        MERGE INTO blockchain_project.gold.eth_first_seen_whale_senders AS saved
        USING (
            SELECT lower(whale.from_address) AS sender, block_number, whale_index, block_hash,
                   whale.transaction_hash AS transaction_hash, block_time, whale.value_eth AS value_eth
            FROM whale_sightings_batch
            QUALIFY row_number() OVER (
                PARTITION BY lower(whale.from_address) ORDER BY block_number, whale_index
            ) = 1
        ) AS seen
        ON saved.sender = seen.sender
        WHEN MATCHED AND (
            seen.block_number < saved.block_number OR
            (seen.block_number = saved.block_number AND seen.whale_index < saved.whale_index)
        ) THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
    """).collect()


# posexplode retains the order of qualifying transactions within a block.
sightings = (spark.readStream.table(eth_whales.BRONZE_TABLE)
             .selectExpr("block_number", "block_hash", "block_time",
                         "posexplode(whales) AS (whale_index, whale)"))

# COMMAND ----------

def publish(block):
    eth_whales.append_block(spark, block)


blocks_captured = 0
with requests.Session() as session:
    def call(method, params):
        return eth_whales.rpc(session, method, params)

    if int(call("eth_chainId", []), 16) != 1:
        raise ValueError("Expected Ethereum mainnet")
    cycles = 1 if capture_seconds else rounds
    for cycle in range(1, cycles + 1):
        checkpoint = eth_whales.saved_block(spark)
        if capture_seconds:
            import eth_catchup
            reload(eth_catchup)
            head = int(call("eth_blockNumber", []), 16)
            blocks = eth_catchup.catch_up(spark, checkpoint, head, max_blocks, capture_seconds)
        else:
            if cycle > 1:
                time.sleep(12)
            blocks, transfers = eth_whales.capture(call, publish, checkpoint=checkpoint, max_blocks=12, polls=1)
            print(f"CAPTURE | blocks={blocks} | transfers={transfers}")
        blocks_captured += blocks
        query = (sightings.writeStream.foreachBatch(record_first_sightings)
                 .option("checkpointLocation", checkpoint_path)
                 .trigger(availableNow=True).start())
        query.awaitTermination()
        print(f"ROUND {cycle}/{cycles} | blocks={blocks} | stream_id={query.id}")

    head = int(call("eth_blockNumber", []), 16)

last = eth_whales.saved_block(spark)["block_number"]
summary = spark.sql("""
    SELECT count(*) AS senders, count(*) - count(DISTINCT sender) AS duplicate_senders
    FROM blockchain_project.gold.eth_first_seen_whale_senders
""").first()
assert summary.duplicate_senders == 0, "More than one first sighting for a sender"
print(f"STREAM COMPLETE | rounds={cycles} | blocks_captured={blocks_captured} | last={last} | "
      f"blocks_behind={max(0, head - last)} | first_seen_senders={summary.senders} | "
      f"duplicate_senders={summary.duplicate_senders}")

# COMMAND ----------

display(spark.sql("""
    SELECT sender, block_number, block_time, value_eth, transaction_hash
    FROM blockchain_project.gold.eth_first_seen_whale_senders
    ORDER BY block_number DESC, whale_index DESC
    LIMIT 20
"""))
