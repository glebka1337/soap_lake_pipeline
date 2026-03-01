#!/bin/bash
set -e

# Load defaults if variables are somehow not passed
KAFKA_BROKER="${KAFKA_BROKER:-kafka:29092}"
KAFKA_TOPIC="${KAFKA_TOPIC:-raw_events}"
CLICKHOUSE_DB="${CLICKHOUSE_DB:-soap_lake}"

echo "=========================================================="
echo "Initializing ClickHouse with dynamic Kafka configuration"
echo "Broker: $KAFKA_BROKER"
echo "Topic:  $KAFKA_TOPIC"
echo "Database: $CLICKHOUSE_DB"
echo "=========================================================="

# Wait for ClickHouse server to be ready (it starts in the background)
# Using HTTP port since it becomes available before native TCP
echo "Waiting for ClickHouse server to accept connections..."
for i in $(seq 1 60); do
    if clickhouse-client -q "SELECT 1" > /dev/null 2>&1; then
        echo "  ClickHouse is ready after $i attempts!"
        break
    fi
    if [ "$i" -eq 60 ]; then
        echo "ERROR: ClickHouse did not start in time"
        exit 1
    fi
    echo "  attempt $i/60 — not ready yet, waiting 3s..."
    sleep 3
done

clickhouse-client -n <<-EOSQL
CREATE DATABASE IF NOT EXISTS ${CLICKHOUSE_DB};

USE ${CLICKHOUSE_DB};

-- 1. Destination Table (MergeTree) where data will be stored permanently
CREATE TABLE IF NOT EXISTS raw_events (
    event_id UUID,
    timestamp DateTime64(3, 'UTC'),
    session_id UUID,
    user_id Nullable(UUID),
    event_type String,
    platform String,
    traffic_source String,
    item_id String,
    quantity Nullable(UInt16),
    price Nullable(Float32),
    total_value Nullable(Float32)
) ENGINE = MergeTree()
PARTITION BY toYYYYMM(timestamp)
ORDER BY (timestamp, event_type, item_id)
SETTINGS index_granularity = 8192;

-- 2. Kafka Engine Table (acts as a consumer)
CREATE TABLE IF NOT EXISTS kafka_raw_events_queue (
    event_id String,
    timestamp String,
    session_id String,
    user_id Nullable(String),
    event_type String,
    platform String,
    traffic_source String,
    item_id String,
    quantity Nullable(UInt16),
    price Nullable(Float32),
    total_value Nullable(Float32)
) ENGINE = Kafka()
SETTINGS
    kafka_broker_list = '${KAFKA_BROKER}',
    kafka_topic_list = '${KAFKA_TOPIC}',
    kafka_group_name = 'clickhouse_raw_events_consumer',
    kafka_format = 'JSONEachRow',
    kafka_max_block_size = 1048576,
    kafka_skip_broken_messages = 100;

-- 3. Materialized View to transfer data from Kafka queue to Destination Table
CREATE MATERIALIZED VIEW IF NOT EXISTS mv_raw_events TO raw_events AS
SELECT 
    toUUID(event_id) AS event_id,
    parseDateTime64BestEffort(timestamp, 3, 'UTC') AS timestamp,
    toUUID(session_id) AS session_id,
    if(isNull(user_id), NULL, toUUID(user_id)) AS user_id,
    event_type,
    platform,
    traffic_source,
    item_id,
    quantity,
    price,
    total_value
FROM kafka_raw_events_queue;

EOSQL

echo "ClickHouse Kafka Materialized View setup completed successfully."
