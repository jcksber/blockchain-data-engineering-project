"""Relational inputs for the Digital Gold pipeline over the shared Bronze block."""

TRANSACTIONS = "blockchain_project.bronze.eth_live_transactions"
RECEIPT_LOGS = "blockchain_project.bronze.eth_live_receipt_logs"
WHALE_TRANSFERS = "blockchain_project.gold.eth_live_whale_transfers"


def prepare_views(spark, blocks):
    if not spark.catalog.tableExists(WHALE_TRANSFERS):
        spark.sql(f"""
            CREATE VIEW IF NOT EXISTS {WHALE_TRANSFERS} AS
            SELECT b.block_number, b.block_hash, b.block_time, b.observed_at, w.*
            FROM {blocks} b LATERAL VIEW explode(b.whales) matches AS w
        """)
    # The raw JSON preserves all RPC fields, including optional fields on newer transaction types.
    if not spark.catalog.tableExists(TRANSACTIONS):
        spark.sql(f"""
            CREATE VIEW IF NOT EXISTS {TRANSACTIONS} AS
            WITH items AS (
                SELECT b.block_number, b.block_hash, b.block_time AS block_timestamp, b.observed_at,
                       pos AS transaction_index, item.*,
                       from_json(item.transaction_json, 'from STRING, to STRING, nonce STRING,
                           gas STRING, gasPrice STRING, input STRING, type STRING,
                           maxFeePerGas STRING, maxPriorityFeePerGas STRING') AS tx,
                       from_json(item.receipt_json, 'status STRING, gasUsed STRING,
                           cumulativeGasUsed STRING, effectiveGasPrice STRING, contractAddress STRING,
                           logs ARRAY<STRUCT<address:STRING, topics:ARRAY<STRING>, data:STRING,
                               logIndex:STRING, removed:BOOLEAN>>') AS receipt
                FROM {blocks} b LATERAL VIEW posexplode(b.feed.transactions) t AS pos, item
            )
            SELECT CAST(date_from_unix_date(CAST(floor(unix_timestamp(block_timestamp)/86400) AS INT)) AS STRING) AS date,
                   block_number, block_hash, block_timestamp, transaction_index, transaction_hash AS hash,
                   tx.`from` AS from_address, tx.`to` AS to_address, tx.input,
                   CAST(value_wei AS DECIMAL(38,0)) AS value,
                   CAST(concat(value_wei, 'E-18') AS DECIMAL(38,18)) AS value_eth,
                   CAST(conv(substr(tx.nonce,3),16,10) AS BIGINT) AS nonce,
                   CAST(conv(substr(tx.gas,3),16,10) AS BIGINT) AS gas,
                   CAST(conv(substr(tx.gasPrice,3),16,10) AS BIGINT) AS gas_price,
                   CAST(conv(substr(tx.maxFeePerGas,3),16,10) AS BIGINT) AS max_fee_per_gas,
                   CAST(conv(substr(tx.maxPriorityFeePerGas,3),16,10) AS BIGINT) AS max_priority_fee_per_gas,
                   CAST(conv(substr(tx.type,3),16,10) AS BIGINT) AS transaction_type,
                   CAST(conv(substr(receipt.status,3),16,10) AS BIGINT) AS receipt_status,
                   CAST(conv(substr(receipt.gasUsed,3),16,10) AS BIGINT) AS receipt_gas_used,
                   CAST(conv(substr(receipt.cumulativeGasUsed,3),16,10) AS BIGINT) AS receipt_cumulative_gas_used,
                   CAST(conv(substr(receipt.effectiveGasPrice,3),16,10) AS BIGINT) AS receipt_effective_gas_price,
                   receipt.contractAddress AS receipt_contract_address, receipt.logs AS receipt_logs,
                   transaction_json, receipt_json, observed_at AS _ingested_at,
                   concat('ethereum-mainnet/', block_hash) AS _source_path
            FROM items
        """)
    if not spark.catalog.tableExists(RECEIPT_LOGS):
        spark.sql(f"""
            CREATE VIEW IF NOT EXISTS {RECEIPT_LOGS} AS
            SELECT date, block_number, block_hash, block_timestamp, transaction_index, hash AS transaction_hash,
                   CAST(conv(substr(event.logIndex,3),16,10) AS BIGINT) AS log_index,
                   event.address AS address, event.topics AS topics, event.data AS data, event.removed AS removed
            FROM {TRANSACTIONS} LATERAL VIEW explode(receipt_logs) e AS event
        """)
