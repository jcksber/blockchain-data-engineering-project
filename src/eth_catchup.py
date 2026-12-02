"""Budgeted, consecutive Ethereum capture for the scheduled Databricks job."""
import gzip
import json
import os
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from functools import partial
from uuid import uuid4

import requests

from eth_whales import BLOCK_SCHEMA, append_range, observe_block, rpc

STAGING = "/Volumes/blockchain_project/bronze/eth_whale_checkpoints/capture_staging"
WORKERS = 8
BLOCKS_PER_FILE = 96


def write_block(stream, row):
    header, logs, transactions = row["feed"]
    # Named fields let Spark decode the staging file with exactly the Bronze schema.
    whales = [{"transaction_hash": tx, "from_address": sender, "to_address": recipient,
               "value_eth": str(value)} for tx, sender, recipient, value in row["whales"]]
    feed = {"header_json": header, "log_count": logs, "transactions": [
        {"transaction_hash": tx, "value_wei": wei, "transaction_json": raw, "receipt_json": receipt}
        for tx, wei, raw, receipt in transactions]}
    record = dict(row, block_time=row["block_time"].isoformat(), observed_at=row["observed_at"].isoformat(),
                  whales=whales, feed=feed)
    stream.write(json.dumps(record, separators=(",", ":"), allow_nan=False).encode() + b"\n")


def capture_range(fetch_many, write, *, first, last, parent, deadline, workers=WORKERS, clock=time.monotonic):
    """Yield only contiguous parent-verified rows. Stop starting RPC waves at the deadline."""
    count = transfers = 0
    for start in range(first, last + 1, workers):
        if clock() >= deadline:
            break
        heights = range(start, min(last + 1, start + workers))
        for height, row in zip(heights, fetch_many(heights)):
            if row["block_number"] != height or (parent is not None and row["parent_hash"] != parent):
                raise RuntimeError(f"Block {height} does not extend the captured chain")
            write(row)
            parent = row["block_hash"]
            count += 1
            transfers += len(row["whales"])
    return count, transfers, parent


def catch_up(spark, checkpoint, head, max_blocks, seconds):
    started = time.monotonic()
    deadline = started + seconds
    if checkpoint and head < checkpoint["block_number"]:
        raise RuntimeError("RPC head is behind the durable checkpoint")
    first = checkpoint["block_number"] + 1 if checkpoint else max(0, head - 2)
    last = min(head, first + max_blocks - 1)
    height = first
    total_transfers = 0
    parent = checkpoint["block_hash"] if checkpoint else None
    local = threading.local()
    os.makedirs(STAGING, exist_ok=True)
    with ExitStack() as sessions, ThreadPoolExecutor(max_workers=WORKERS) as pool:
        def fetch(number):
            if not hasattr(local, "session"):
                local.session = sessions.enter_context(requests.Session())
            return observe_block(lambda method, params: rpc(local.session, method, params), number)

        if height > head and checkpoint:
            with requests.Session() as session:
                tip = rpc(session, "eth_getBlockByNumber", [hex(head), False])
                if not tip or tip["hash"] != parent:
                    raise RuntimeError(f"Saved block {head} disagrees with the RPC chain")
        while height <= last and time.monotonic() < deadline:
            path = f"{STAGING}/{uuid4().hex}.json.gz"
            hashes = []
            try:
                with gzip.open(path, "wb", compresslevel=1) as stream:
                    def write(row):
                        write_block(stream, row)
                        hashes.append(row["block_hash"])

                    count, transfers, end_hash = capture_range(
                        partial(pool.map, fetch), write, first=height, last=min(last, height + BLOCKS_PER_FILE - 1),
                        parent=parent, deadline=deadline)
                if count == 0:
                    break
                frame = spark.read.schema(BLOCK_SCHEMA).option("mode", "FAILFAST").json(path)
                append_range(spark, frame, hashes, height, parent)
                height += count
                parent = end_hash
                total_transfers += transfers
                print(f"CAPTURED | first={height-count} | last={height-1} | blocks={count}", flush=True)
            finally:
                if os.path.exists(path):
                    os.unlink(path)
    elapsed = time.monotonic() - started
    print(f"CAPTURE BUDGET | blocks={height-first} | transfers={total_transfers} | seconds={elapsed:.1f} | "
          f"blocks_per_minute={(height-first)*60/max(elapsed, 0.001):.1f} | acquisition_budget={seconds}")
    return height - first
