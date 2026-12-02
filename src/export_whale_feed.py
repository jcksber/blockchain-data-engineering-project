"""Export the latest public-facing whale alerts using an authenticated Databricks CLI."""

import argparse
import json
import math
import subprocess
import sys
import time
from pathlib import Path


DASHBOARD_ID = "01f1eaf12acb119688c4a88bdedf4c83"
QUERY = """
WITH latest AS (
  SELECT block_number, block_time
  FROM blockchain_project.bronze.eth_live_whale_blocks
  ORDER BY block_number DESC LIMIT 1
), alerts AS (
  SELECT block_time, value_eth, sender_max_multiple, token_transfers, transaction_hash
  FROM blockchain_project.gold.eth_whale_alert_token_activity
  WHERE block_time IS NOT NULL
  ORDER BY block_time DESC, transaction_hash ASC LIMIT 8
)
SELECT unix_timestamp(current_timestamp()), latest.block_number, unix_timestamp(latest.block_time),
       unix_timestamp(alerts.block_time), alerts.value_eth, alerts.sender_max_multiple, alerts.token_transfers
FROM latest LEFT JOIN alerts ON true
ORDER BY alerts.block_time DESC NULLS LAST, alerts.transaction_hash ASC
"""


def cli(*args):
    output = subprocess.check_output(["databricks", *args, "--output", "json"], timeout=75)
    return json.loads(output)


def get_rows():
    dashboard = cli("lakeview", "get", DASHBOARD_ID)
    request = {"warehouse_id": dashboard["warehouse_id"], "statement": QUERY, "wait_timeout": "10s"}
    result = cli("api", "post", "/api/2.0/sql/statements", "--json", json.dumps(request))
    deadline = time.monotonic() + 240
    while result["status"]["state"] in ("PENDING", "RUNNING"):
        if time.monotonic() >= deadline:
            cli("api", "post", f"/api/2.0/sql/statements/{result['statement_id']}/cancel")
            raise TimeoutError("Public whale feed query timed out")
        time.sleep(5)
        result = cli("api", "get", f"/api/2.0/sql/statements/{result['statement_id']}")
    if result["status"]["state"] != "SUCCEEDED":
        raise RuntimeError(f"Public whale feed query ended in {result['status']['state']}")
    return result["result"].get("data_array", [])


def public_snapshot(rows):
    if not rows:
        raise ValueError("No captured block yet")
    checked, block, captured = map(int, rows[0][:3])
    alerts = []
    for _, _, _, timestamp, value, multiple, tokens in rows:
        if value is None:  # The capture exists but the alert table is empty.
            continue
        if timestamp is None:
            continue
        amount, ratio = float(value), float(multiple)
        if not all(math.isfinite(n) for n in (amount, ratio)):
            raise ValueError("Invalid alert amount or multiple")
        alerts.append({"time": int(timestamp), "eth": amount, "multiple": ratio,
                       "tokens": None if tokens is None else int(tokens)})
    return {"checked": checked, "block": block, "blockTime": captured, "alerts": alerts}


def last_completed_run():
    config = Path(__file__).resolve().parents[1] / "resources" / "eth_whale_stream.tasks.json"
    job_id = json.loads(config.read_text())["job_id"]
    try:
        runs = cli("jobs", "list-runs", "--job-id", str(job_id), "--completed-only", "--limit", "1")
    except (subprocess.CalledProcessError, subprocess.TimeoutExpired):
        print("Run status unavailable; publishing the verified alerts.", file=sys.stderr)
        return None
    if not runs:
        return None
    run = runs[0]
    result = run.get("state", {}).get("result_state")
    if not result or not run.get("end_time"):
        return None
    return {"result": result, "ended": run["end_time"] // 1000}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path)
    path = parser.parse_args().output
    snapshot = public_snapshot(get_rows())
    snapshot["lastRun"] = last_completed_run()
    path.write_text(json.dumps(snapshot, allow_nan=False, indent=2) + "\n", encoding="utf-8")
