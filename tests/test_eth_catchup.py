import io
import json
import unittest
from unittest.mock import patch

from eth_catchup import capture_range, write_block
from eth_whales import append_range, observe_block
from test_eth_whales import block, receipt, transaction


def fetch(height):
    raw = block(height, [transaction(f"tx{height}", 101 * 10**18)])
    return observe_block(lambda method, _: raw if method == "eth_getBlockByNumber"
                         else [receipt(raw["transactions"][0])], height)


class CatchupTests(unittest.TestCase):
    def test_budget_stops_between_ordered_waves(self):
        ticks = iter([1, 10])
        rows = []
        result = capture_range(lambda heights: map(fetch, heights), rows.append, first=2, last=6, parent="block1",
                               deadline=10, workers=2, clock=lambda: next(ticks))
        self.assertEqual(result, (2, 2, "block3"))
        self.assertEqual([r["block_number"] for r in rows], [2, 3])
        out = io.BytesIO()
        write_block(out, rows[-1])
        data = json.loads(out.getvalue())
        self.assertEqual(json.loads(data["feed"]["transactions"][0]["receipt_json"])["status"], "0x1")
        self.assertEqual(data["whales"][0]["value_eth"], "101.000000000000000000")

    def test_fork_fails_before_row_is_written(self):
        with self.assertRaisesRegex(RuntimeError, "extend"):
            capture_range(lambda heights: map(fetch, heights), lambda _: self.fail("fork written"), first=3, last=3,
                          parent="wrong", deadline=10, clock=lambda: 0)

    def test_competing_shorter_commit_is_verified_and_suffix_retried(self):
        from unittest.mock import MagicMock
        frame = MagicMock()
        tips = [{"block_number": n, "block_hash": f"block{n}"} for n in (1, 2, 4)]
        with patch("eth_whales.saved_block", side_effect=tips):
            append_range(None, frame, ["block2", "block3", "block4"], 2, "block1")
        self.assertEqual([call.args[0] for call in frame.where.call_args_list], ["block_number > 1", "block_number > 2"])

    def test_competing_fork_rejected(self):
        with patch("eth_whales.saved_block", return_value={"block_number": 2, "block_hash": "fork"}):
            with self.assertRaisesRegex(RuntimeError, "Conflicting"):
                append_range(None, None, ["block2", "block3"], 2, "block1")
