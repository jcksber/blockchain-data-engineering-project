-- Databricks notebook source
-- MAGIC %md
-- MAGIC # ETH transfers above the sender's recorded maximum
-- MAGIC Run all twice on the same captures to test the log. Check `num_inserted_rows` in the MERGE result, then compare `logged_alerts` and `duplicate_keys` in the next cell. The log evaluates all captured transfers using the wallet profile available at evaluation time. Each entry keeps the evidence from the first time it qualified.

-- COMMAND ----------

CREATE TABLE IF NOT EXISTS blockchain_project.gold.eth_whale_alert_log (
  block_hash STRING NOT NULL,
  transaction_hash STRING NOT NULL,
  block_number BIGINT NOT NULL,
  block_time TIMESTAMP,
  observed_at TIMESTAMP,
  alerted_at TIMESTAMP NOT NULL,
  sender STRING,
  recipient STRING,
  value_eth DECIMAL(38,18),
  profile_max_sent_eth DOUBLE,
  sender_max_multiple DOUBLE,
  historical_tx_count BIGINT,
  score_status STRING,
  anomaly_score DOUBLE,
  is_anomaly BOOLEAN
)
USING DELTA
TBLPROPERTIES ('delta.isolationLevel' = 'Serializable');

-- COMMAND ----------

MERGE INTO blockchain_project.gold.eth_whale_alert_log AS logged
USING (
  SELECT
    block_hash, transaction_hash, block_number, block_time, observed_at,
    current_timestamp() AS alerted_at,
    sender, recipient, value_eth, profile_max_sent_eth, sender_max_multiple,
    historical_tx_count, score_status, anomaly_score, is_anomaly
  FROM blockchain_project.gold.eth_live_whale_alerts
  WHERE sender_max_multiple > 1
  -- Repeated observations of the same transfer produce one candidate for insertion.
  QUALIFY row_number() OVER (
    PARTITION BY block_hash, transaction_hash
    ORDER BY observed_at, historical_tx_count DESC, profile_max_sent_eth DESC, anomaly_score DESC
  ) = 1
) AS candidate
ON  logged.block_hash = candidate.block_hash
AND logged.transaction_hash = candidate.transaction_hash
WHEN NOT MATCHED THEN INSERT *;

-- COMMAND ----------

SELECT
  count(*) AS logged_alerts,
  count(*) - count(DISTINCT struct(block_hash, transaction_hash)) AS duplicate_keys
FROM blockchain_project.gold.eth_whale_alert_log;

-- COMMAND ----------

SELECT
  block_number, transaction_hash, sender, value_eth, profile_max_sent_eth,
  round(sender_max_multiple, 4) AS sender_max_multiple, score_status, is_anomaly, alerted_at
FROM blockchain_project.gold.eth_whale_alert_log AS logged
ORDER BY alerted_at DESC, logged.sender_max_multiple DESC, block_hash, transaction_hash
LIMIT 20;
