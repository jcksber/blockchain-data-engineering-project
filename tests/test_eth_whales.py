import unittest
from decimal import Decimal

from eth_whales import WEI_PER_ETH, capture, observe_block


def transaction(name, wei):
    return {"hash": name, "value": hex(wei), "from": "sender", "to": "recipient"}


def block(height, txs):
    return {"number": hex(height), "hash": f"block{height}", "parentHash": f"block{height-1}",
            "timestamp": "0x100", "transactions": txs}


class WhaleTests(unittest.TestCase):
    def test_threshold_receipts_and_exact_units(self):
        txs = [transaction("equal", 100 * WEI_PER_ETH), transaction("ok", 100 * WEI_PER_ETH + 1),
               transaction("reverted", 200 * WEI_PER_ETH)]
        checked = []

        def call(method, params):
            if method == "eth_getBlockByNumber":
                return block(8, txs)
            tx, = params
            checked.append(tx)
            return {"transactionHash": tx, "blockHash": "block8", "status": hex(int(tx == "ok"))}

        row = observe_block(call, 8)
        self.assertEqual(checked, ["ok", "reverted"])
        self.assertEqual(row["whales"], [("ok", "sender", "recipient", Decimal("100.000000000000000001"))])

    def test_receipt_from_another_block_is_rejected(self):
        def call(method, params):
            if method == "eth_getBlockByNumber":
                return block(7, [transaction("tx", 101 * WEI_PER_ETH)])
            return {"transactionHash": "tx", "blockHash": "other", "status": "0x1"}
        with self.assertRaisesRegex(RuntimeError, "Receipt disagrees"):
            observe_block(call, 7)

    def test_polls_continue_across_missed_and_unchanged_heads(self):
        heads = iter([9, 9, 12])
        observed = []

        def call(method, params):
            if method == "eth_blockNumber":
                return hex(next(heads))
            return block(int(params[0], 16), [])

        self.assertEqual(capture(call, observed.append, pause=lambda _: None), (6, 0))
        self.assertEqual([b["block_number"] for b in observed], list(range(7, 13)))

    def test_restart_after_interrupted_write_then_bounded_catchup(self):
        def call(method, params):
            if method == "eth_blockNumber":
                return hex(30)
            return block(int(params[0], 16), [])

        saved = [observe_block(call, 10)]

        def interrupted_publish(row):
            if row["block_number"] == 13:
                raise RuntimeError("write interrupted")
            saved.append(row)

        with self.assertRaisesRegex(RuntimeError, "write interrupted"):
            capture(call, interrupted_publish, checkpoint=saved[-1], polls=1)
        self.assertEqual(saved[-1]["block_number"], 12)
        self.assertEqual(capture(call, saved.append, checkpoint=saved[-1], max_blocks=2, polls=1), (2, 0))
        self.assertEqual(saved[-1]["block_number"], 14)
        self.assertEqual(capture(call, saved.append, checkpoint=saved[-1], polls=1), (16, 0))
        self.assertEqual([r["block_number"] for r in saved], list(range(10, 31)))
        self.assertEqual(capture(call, saved.append, checkpoint=saved[-1], polls=1), (0, 0))

    def test_changed_checkpoint_or_lagging_rpc_writes_nothing(self):
        checkpoint = {"block_number": 10, "block_hash": "another-branch"}
        for head, error in [(9, "behind saved"), (10, "disagrees"), (11, "does not extend")]:
            with self.subTest(head=head):
                def call(method, params):
                    if method == "eth_blockNumber":
                        return hex(head)
                    return block(int(params[0], 16), [])

                with self.assertRaisesRegex(RuntimeError, error):
                    capture(call, lambda _: self.fail("unexpected write"), checkpoint=checkpoint, polls=1)
