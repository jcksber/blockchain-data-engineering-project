-- Databricks notebook source
-- MAGIC %md
-- MAGIC # Live ETH whale alerts
-- MAGIC Run all to see the 20 highest-ranked transfers across all captures. A `sender_max_multiple` of 1.5 means the transfer was 1.5 times the sender's largest outgoing transfer in the latest stored wallet profile. Missing or zero maxima give a null multiple and sort last. Refreshing the wallet tables can change the ranking for earlier transfers.

-- COMMAND ----------

CREATE OR REPLACE VIEW blockchain_project.gold.eth_live_whale_alerts AS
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
  CASE WHEN f.sent_tx_count > 0 THEN f.sent_max_value_eth END AS profile_max_sent_eth,
  CASE WHEN f.sent_tx_count > 0 THEN w.value_eth > f.sent_max_value_eth END AS above_profile_max,
  a.anomaly_score,
  a.is_anomaly,
  CASE
    WHEN a.address IS NOT NULL THEN 'scored'
    WHEN f.address IS NULL THEN 'no wallet history'
    WHEN f.total_tx_count < 10 THEN 'insufficient history'
    ELSE 'eligible but missing score'
  END AS score_status,
  try_divide(w.value_eth, profile_max_sent_eth) AS sender_max_multiple
FROM blockchain_project.gold.eth_live_whale_transfers AS w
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
