-- Databricks notebook source
-- MAGIC %md
-- MAGIC # Live ETH token transfers
-- MAGIC Run all once to install the Silver view and check three captured blocks. Each subsequent Bronze capture appears in the view automatically. The event layout distinguishes fungible amounts (in token base units) from NFT IDs. Both are exact decimal strings. A matching layout alone cannot certify a contract's token standard.

-- COMMAND ----------

CREATE OR REPLACE FUNCTION blockchain_project.silver.eth_uint256_decimal(word STRING)
RETURNS STRING
LANGUAGE PYTHON
DETERMINISTIC
AS $$
import re
if word is None or re.fullmatch(r"0x[0-9a-fA-F]{64}", word) is None:
    return None
return str(int(word, 16))
$$;

-- COMMAND ----------

CREATE OR REPLACE VIEW blockchain_project.silver.eth_live_token_transfers AS
WITH candidates AS (
  SELECT *, lower(get(topics, 1)) AS sender_word, lower(get(topics, 2)) AS recipient_word,
         CASE
           WHEN size(topics) = 3 AND lower(data) RLIKE '^0x[0-9a-f]{64}$' THEN 'ERC-20'
           WHEN size(topics) = 4 AND lower(data) = '0x'
             AND lower(get(topics, 3)) RLIKE '^0x[0-9a-f]{64}$' THEN 'ERC-721'
         END AS event_layout
  FROM blockchain_project.bronze.eth_live_receipt_logs
  WHERE NOT coalesce(removed, false)
    AND lower(get(topics, 0)) = '0xddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef'
    AND lower(address) RLIKE '^0x[0-9a-f]{40}$'
)
SELECT date, block_number, block_hash, block_timestamp, transaction_hash, transaction_index, log_index,
       lower(address) AS token_address, concat('0x', right(sender_word, 40)) AS from_address,
       concat('0x', right(recipient_word, 40)) AS to_address, event_layout,
       blockchain_project.silver.eth_uint256_decimal(CASE WHEN event_layout = 'ERC-20' THEN lower(data) END) AS amount_raw,
       blockchain_project.silver.eth_uint256_decimal(CASE WHEN event_layout = 'ERC-721' THEN lower(get(topics, 3)) END) AS token_id
FROM candidates
WHERE event_layout IS NOT NULL
  AND sender_word RLIKE '^0x0{24}[0-9a-f]{40}$'
  AND recipient_word RLIKE '^0x0{24}[0-9a-f]{40}$';

-- COMMAND ----------

-- Pin the sample so the check and preview use the same blocks even as new ones arrive.
DECLARE OR REPLACE VARIABLE token_check_head BIGINT;
SET VAR token_check_head = (
  SELECT max(block_number) FROM blockchain_project.bronze.eth_live_whale_blocks WHERE feed IS NOT NULL
);

-- COMMAND ----------

SELECT block_number, token_address, from_address, to_address, event_layout, amount_raw, token_id
FROM blockchain_project.silver.eth_live_token_transfers
WHERE block_number BETWEEN session.token_check_head - 2 AND session.token_check_head
ORDER BY block_number DESC, log_index LIMIT 20;

-- COMMAND ----------

WITH blocks AS (
  SELECT count(*) AS block_count, sum(feed.log_count) AS expected_logs
  FROM blockchain_project.bronze.eth_live_whale_blocks
  WHERE feed IS NOT NULL AND block_number BETWEEN session.token_check_head - 2 AND session.token_check_head
), logs AS (
  SELECT * FROM blockchain_project.bronze.eth_live_receipt_logs
  WHERE block_number BETWEEN session.token_check_head - 2 AND session.token_check_head
), expected AS (
  SELECT block_hash, transaction_hash, log_index, lower(address) AS token_address,
         concat('0x', right(lower(get(topics, 1)), 40)) AS from_address,
         concat('0x', right(lower(get(topics, 2)), 40)) AS to_address,
         CASE WHEN size(topics) = 3 THEN blockchain_project.silver.eth_uint256_decimal(lower(data)) END AS amount_raw,
         CASE WHEN size(topics) = 4 THEN blockchain_project.silver.eth_uint256_decimal(lower(get(topics, 3))) END AS token_id
  FROM logs
  WHERE NOT coalesce(removed, false)
    AND lower(get(topics, 0)) = '0xddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef'
    AND lower(address) RLIKE '^0x[0-9a-f]{40}$'
    AND lower(get(topics, 1)) RLIKE '^0x0{24}[0-9a-f]{40}$'
    AND lower(get(topics, 2)) RLIKE '^0x0{24}[0-9a-f]{40}$'
    AND ((size(topics) = 3 AND lower(data) RLIKE '^0x[0-9a-f]{64}$')
      OR (size(topics) = 4 AND lower(data) = '0x' AND lower(get(topics, 3)) RLIKE '^0x[0-9a-f]{64}$'))
), actual AS (
  SELECT * FROM blockchain_project.silver.eth_live_token_transfers
  WHERE block_number BETWEEN session.token_check_head - 2 AND session.token_check_head
), compared AS (
  SELECT e.transaction_hash AS expected_hash, a.transaction_hash AS actual_hash,
         e.token_address = a.token_address AND e.from_address = a.from_address AND e.to_address = a.to_address
           AND (e.amount_raw <=> a.amount_raw) AND (e.token_id <=> a.token_id)
           AND ((e.amount_raw IS NOT NULL AND a.event_layout = 'ERC-20')
             OR (e.token_id IS NOT NULL AND a.event_layout = 'ERC-721')) AS fields_match
  FROM expected e FULL OUTER JOIN actual a
    ON e.block_hash = a.block_hash AND e.transaction_hash = a.transaction_hash AND e.log_index = a.log_index
), totals AS (
  SELECT count(*) AS transfers, count_if(event_layout = 'ERC-20') AS erc20,
         count_if(event_layout = 'ERC-721') AS erc721,
         count(*) - count(DISTINCT transaction_hash, log_index) AS duplicate_keys
  FROM actual
)
SELECT CASE WHEN block_count = 0 THEN raise_error('Run the shared ETH capture first')
            WHEN receipt_logs <> expected_logs THEN raise_error('Bronze receipt log count mismatch')
            WHEN duplicate_keys <> 0 OR EXISTS (
              SELECT 1 FROM compared WHERE expected_hash IS NULL OR actual_hash IS NULL OR NOT coalesce(fields_match, false)
            ) THEN raise_error('Live token transfer parity failed')
            WHEN NOT (blockchain_project.silver.eth_uint256_decimal(concat('0x', repeat('f', 64)))
                 <=> '115792089237316195423570985008687907853269984665640564039457584007913129639935')
              THEN raise_error('uint256 precision check failed')
            ELSE 'TOKEN TRANSFERS PASS' END AS result,
       session.token_check_head AS last_block, block_count AS blocks, receipt_logs, transfers, erc20, erc721, duplicate_keys
FROM totals CROSS JOIN blocks CROSS JOIN (SELECT count(*) AS receipt_logs FROM logs);
