-- Databricks notebook source
-- MAGIC %md
-- MAGIC # Live ETH whale alerts
-- MAGIC Run all to see the 20 highest-ranked transfers. For full-feed blocks, compare against earlier successful sends in recorded history. Start with pre-cutover Silver transactions and saved whale sightings, then advance in block and transaction order. Older whale-only captures use their existing wallet-profile comparison. The model score still comes from the latest trained wallet model.

-- COMMAND ----------

CREATE OR REPLACE VIEW blockchain_project.gold.eth_live_whale_alerts AS
WITH cutover AS (
  SELECT min(block_number) AS height FROM blockchain_project.bronze.eth_live_whale_blocks
  WHERE feed IS NOT NULL
), before_feed AS (
  SELECT from_address, cast(value_eth AS DECIMAL(38,18)) AS value_eth
  FROM blockchain_project.silver.eth_transactions CROSS JOIN cutover
  WHERE block_number < cutover.height AND tx_success
  UNION ALL
  SELECT from_address, value_eth
  FROM blockchain_project.gold.eth_live_whale_transfers CROSS JOIN cutover
  WHERE block_number < cutover.height
), history AS (
  SELECT lower(from_address) AS sender, max(value_eth) AS prior_max
  FROM before_feed
  GROUP BY lower(from_address)
), ordered AS (
  SELECT block_hash, hash, from_address, value_eth, receipt_status,
         max(CASE WHEN receipt_status = 1 THEN value_eth END) OVER (
           PARTITION BY lower(from_address) ORDER BY block_number, transaction_index
           ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING
         ) AS prior_live_max
  FROM blockchain_project.bronze.eth_live_transactions
), shared AS (
  SELECT o.block_hash, o.hash, greatest(h.prior_max, o.prior_live_max) AS prior_max
  FROM ordered o LEFT JOIN history h ON lower(o.from_address) = h.sender
  WHERE o.receipt_status = 1 AND o.value_eth > 100
)
SELECT
  w.block_number,
  w.block_hash,
  w.block_time,
  w.observed_at,
  w.transaction_hash,
  w.from_address AS sender,
  w.to_address AS recipient,
  w.value_eth,
  f.total_tx_count AS historical_tx_count,
  CASE WHEN s.hash IS NOT NULL THEN s.prior_max
       WHEN f.sent_tx_count > 0 THEN cast(f.sent_max_value_eth AS DECIMAL(38,18)) END AS profile_max_sent_eth,
  w.value_eth > profile_max_sent_eth AS above_profile_max,
  a.anomaly_score,
  a.is_anomaly,
  CASE
    WHEN a.address IS NOT NULL THEN 'scored'
    WHEN f.address IS NULL THEN 'no wallet history'
    WHEN f.total_tx_count < 10 THEN 'insufficient history'
    ELSE 'eligible but missing score'
  END AS score_status,
  try_divide(double(w.value_eth), double(profile_max_sent_eth)) AS sender_max_multiple
FROM blockchain_project.gold.eth_live_whale_transfers AS w
LEFT JOIN shared AS s ON s.block_hash = w.block_hash AND s.hash = w.transaction_hash
LEFT JOIN blockchain_project.gold.eth_wallet_features AS f
  ON lower(w.from_address) = lower(f.address)
LEFT JOIN blockchain_project.gold.eth_wallet_anomalies AS a
  ON lower(w.from_address) = lower(a.address);

-- COMMAND ----------

SELECT
  block_number, transaction_hash, sender, value_eth,
  profile_max_sent_eth, round(sender_max_multiple, 4) AS sender_max_multiple,
  above_profile_max, score_status, is_anomaly
FROM blockchain_project.gold.eth_live_whale_alerts AS alerts
ORDER BY alerts.sender_max_multiple DESC NULLS LAST, block_number DESC, transaction_hash, block_hash
LIMIT 20;
