-- Databricks notebook source
-- MAGIC %md
-- MAGIC # Verify the shared ETH feed
-- MAGIC Run all after a capture. For the latest three heights since full capture started, compare each Bronze block with the Part 1 transaction and log views. Independently derive successful transfers over 100 ETH from those transactions and compare their hashes, parties and exact amounts with the Part 2 whale records.

-- COMMAND ----------

WITH cutover AS (
  SELECT min(block_number) AS height FROM blockchain_project.bronze.eth_live_whale_blocks
  WHERE feed IS NOT NULL
), sample AS (
  SELECT b.block_number, b.block_hash, b.tx_count, b.feed.log_count AS expected_logs, b.whales
  FROM blockchain_project.bronze.eth_live_whale_blocks b CROSS JOIN cutover
  WHERE b.block_number >= cutover.height
  ORDER BY b.block_number DESC LIMIT 3
), tx AS (
  SELECT t.block_hash, count(*) AS transactions, count(DISTINCT hash) AS unique_hashes,
         count(DISTINCT transaction_index) AS unique_positions,
         count_if(get_json_object(receipt_json, '$.transactionHash') = hash
              AND get_json_object(receipt_json, '$.blockHash') = t.block_hash) AS matched_receipts,
         array_sort(collect_list(named_struct(
           'transaction_hash', hash, 'from_address', from_address,
           'to_address', coalesce(to_address, receipt_contract_address), 'value_eth', value_eth
         )) FILTER (WHERE receipt_status = 1 AND value > 100000000000000000000BD)) AS expected_whales
  FROM blockchain_project.bronze.eth_live_transactions t JOIN sample s ON s.block_hash = t.block_hash
  GROUP BY t.block_hash
), logs AS (
  SELECT l.block_hash, count(*) AS n, count(DISTINCT log_index) AS unique_indices
  FROM blockchain_project.bronze.eth_live_receipt_logs l JOIN sample s ON s.block_hash = l.block_hash
  GROUP BY l.block_hash
), checked AS (
  SELECT s.*, coalesce(transactions,0) AS n_tx, coalesce(matched_receipts,0) AS n_receipts,
         coalesce(logs.n,0) AS n_logs,
         expected_logs IS NOT NULL AND tx_count = coalesce(transactions,0)
           AND tx_count = coalesce(unique_hashes,0) AND tx_count = coalesce(unique_positions,0)
           AND tx_count = coalesce(matched_receipts,0)
           AND expected_logs = coalesce(logs.n,0) AND expected_logs = coalesce(unique_indices,0)
           AND array_sort(s.whales) = coalesce(expected_whales,array()) AS valid
  FROM sample s LEFT JOIN tx USING (block_hash) LEFT JOIN logs USING (block_hash)
)
SELECT CASE WHEN count(*) = 0 THEN raise_error('Run capture first: no full ETH blocks yet')
            WHEN count_if(valid) = count(*) AND count(DISTINCT block_number) = count(*)
                 AND max(block_number) - min(block_number) + 1 = count(*) THEN 'SHARED FEED PASS'
            ELSE raise_error('Shared ETH block, receipt, log or whale parity check failed') END AS result,
       min(block_number) AS first_block, max(block_number) AS last_block, count(*) AS blocks,
       sum(n_tx) AS transactions, sum(n_receipts) AS receipts, sum(n_logs) AS receipt_logs,
       sum(size(whales)) AS whale_transfers
FROM checked;
