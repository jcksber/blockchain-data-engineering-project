import json
import unittest
from decimal import Decimal

from eth_whales import WEI_PER_ETH, capture, observe_block


def transaction(name, wei):
    return {"hash": name, "value": hex(wei), "from": "sender", "to": "recipient"}


def block(height, txs):
    for index, tx in enumerate(txs):
        tx.update(blockNumber=hex(height), blockHash=f"block{height}", transactionIndex=hex(index))
    return {"number": hex(height), "hash": f"block{height}", "parentHash": f"block{height-1}",
            "timestamp": "0x100", "transactions": txs}


def receipt(tx, success=True):
    return {"transactionHash": tx["hash"], "blockHash": tx["blockHash"], "blockNumber": tx["blockNumber"],
            "transactionIndex": tx["transactionIndex"], "status": hex(int(success)), "logs": []}


class WhaleTests(unittest.TestCase):
    def test_threshold_receipts_and_exact_units(self):
        txs = [transaction("zero", 0), transaction("equal", 100 * WEI_PER_ETH), transaction("ok", 100 * WEI_PER_ETH + 1),
               transaction("reverted", 200 * WEI_PER_ETH)]
        raw_block = block(8, txs)
        receipts = [receipt(tx, tx["hash"] != "reverted") for tx in txs]
        event = {key: receipts[0][key] for key in ("transactionHash", "transactionIndex", "blockHash", "blockNumber")}
        receipts[0]["logs"] = [dict(event, logIndex="0x0", data="0xabc", topics=[], address="contract")]
        checked = []

        def call(method, params):
            checked.append(method)
            return raw_block if method == "eth_getBlockByNumber" else list(reversed(receipts))

        row = observe_block(call, 8)
        self.assertEqual(checked, ["eth_getBlockByNumber", "eth_getBlockReceipts"])
        self.assertEqual(row["whales"], [("ok", "sender", "recipient", Decimal("100.000000000000000001"))])
        header, log_count, pairs = row["feed"]
        self.assertEqual(dict(json.loads(header), transactions=[json.loads(p[2]) for p in pairs]), raw_block)
        self.assertEqual([json.loads(p[3]) for p in pairs], receipts)
        self.assertEqual(log_count, 1)

    def test_incomplete_or_mixed_block_is_never_published(self):
        data = block(7, [transaction("a", 1), transaction("b", 100 * WEI_PER_ETH)])
        a, b = [receipt(tx) for tx in data["transactions"]]
        wrong_log = dict(a, transactionHash="b", logIndex="0x0")
        for receipts in (None, [a], [a, a], [a, dict(b, blockHash="fork")], [dict(a, logs=[wrong_log]), b],
                         [dict(a, logs=None), b]):
            with self.subTest(receipts=receipts):
                def call(method, params):
                    return {"eth_blockNumber": "0x7", "eth_getBlockByNumber": data,
                            "eth_getBlockReceipts": receipts}[method]
                with self.assertRaises(RuntimeError):
                    capture(call, lambda _: self.fail("partial block published"),
                            checkpoint={"block_number": 6, "block_hash": "block6"}, polls=1)

    def test_receipt_from_another_block_is_rejected(self):
        data = block(7, [transaction("tx", 101 * WEI_PER_ETH)])
        def call(method, params):
            if method == "eth_getBlockByNumber":
                return data
            return [dict(receipt(data["transactions"][0]), blockHash="other")]
        with self.assertRaisesRegex(RuntimeError, "disagrees"):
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
