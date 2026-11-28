-- Databricks notebook source
-- MAGIC %md
-- MAGIC # Token activity in whale alerts
-- MAGIC Run all once. Gold keeps one row per logged alert and counts the ERC-20 and ERC-721 transfers decoded from the same transaction. Zero means the receipt was captured and had no matching events. NULL means full receipts are unavailable for that block.

-- COMMAND ----------

CREATE OR REPLACE VIEW blockchain_project.gold.eth_whale_alert_token_activity AS
WITH covered_blocks AS (
  SELECT DISTINCT block_hash
  FROM blockchain_project.bronze.eth_live_whale_blocks
  WHERE feed IS NOT NULL
), activity AS (
  SELECT a.block_hash, a.transaction_hash,
         count(t.log_index) AS token_transfers,
         count_if(t.event_layout = 'ERC-20') AS erc20_transfers,
         count_if(t.event_layout = 'ERC-721') AS nft_transfers,
         sort_array(collect_set(t.token_address)) AS token_contracts
  FROM blockchain_project.gold.eth_whale_alert_log a
  JOIN covered_blocks b ON a.block_hash = b.block_hash
  LEFT JOIN blockchain_project.silver.eth_live_token_transfers t
    ON a.block_hash = t.block_hash AND a.transaction_hash = t.transaction_hash
  GROUP BY a.block_hash, a.transaction_hash
)
SELECT a.*, t.block_hash IS NOT NULL AS receipts_captured,
       t.token_transfers, t.erc20_transfers, t.nft_transfers, t.token_contracts
FROM blockchain_project.gold.eth_whale_alert_log a
LEFT JOIN activity t ON a.block_hash = t.block_hash AND a.transaction_hash = t.transaction_hash;

-- COMMAND ----------

SELECT block_number, transaction_hash, value_eth, token_transfers, erc20_transfers, nft_transfers, token_contracts
FROM blockchain_project.gold.eth_whale_alert_token_activity
WHERE receipts_captured
ORDER BY block_number DESC, transaction_hash
LIMIT 25;

-- COMMAND ----------

WITH summary AS (
  SELECT count(*) AS enriched_alerts,
         count(*) - count(DISTINCT struct(block_hash, transaction_hash)) AS duplicate_keys,
         count_if(token_transfers > 0) AS with_token_transfers,
         count_if(token_transfers = 0) AS without_token_transfers,
         count_if(NOT receipts_captured) AS missing_receipts,
         count_if(NOT (token_transfers <=> erc20_transfers + nft_transfers)) AS count_mismatches
  FROM blockchain_project.gold.eth_whale_alert_token_activity
), source AS (
  SELECT count(*) AS logged_alerts FROM blockchain_project.gold.eth_whale_alert_log
)
SELECT CASE WHEN logged_alerts = enriched_alerts AND duplicate_keys = 0 AND count_mismatches = 0
                 AND enriched_alerts = with_token_transfers + without_token_transfers + missing_receipts
            THEN 'ALERT TOKEN ACTIVITY PASS'
            ELSE raise_error('Check alert row counts, event totals and receipt coverage') END AS result,
       logged_alerts, enriched_alerts, with_token_transfers, without_token_transfers, missing_receipts, duplicate_keys
FROM summary CROSS JOIN source;
