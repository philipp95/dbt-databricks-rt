-- Requires a broker supported by a Unity Catalog service credential.
-- Configuration values are non-secret identifiers from databricks.yml.
-- Use a new sandbox topic. Only messages still retained are available.
CREATE OR REFRESH STREAMING TABLE ps_broker_raw
AS SELECT
    topic AS source_topic,
    `partition` AS source_partition,
    `offset` AS source_offset,
    `timestamp` AS kafka_timestamp,
    `key` AS message_key,
    value AS payload,
    current_timestamp() AS processed_at
FROM STREAM read_kafka(
    bootstrapServers => '${ps_bootstrap}',
    subscribe => '${ps_topic}',
    serviceCredential => '${ps_credential}',
    startingOffsets => 'earliest'
);

-- The original bytes remain in Bronze for diagnosis and controlled replay.
-- The demo contract uses explicit DELETE messages and full UPSERT images.
CREATE OR REFRESH STREAMING TABLE ps_order_changes (
  CONSTRAINT valid_change EXPECT (
    event_id IS NOT NULL AND length(trim(event_id)) > 0
    AND order_id IS NOT NULL AND source_version IS NOT NULL
    AND op IS NOT NULL AND (
      op = 'DELETE' OR
      (op = 'UPSERT' AND status IS NOT NULL AND amount_cents IS NOT NULL)
    )
  ) ON VIOLATION DROP ROW
)
AS
WITH parsed AS (
  SELECT source_topic, source_partition, source_offset, kafka_timestamp, processed_at,
         from_json(cast(payload AS STRING),
           'event_id STRING, order_id BIGINT, source_version BIGINT, op STRING, status STRING, amount_cents BIGINT, produced_at_ms BIGINT'
         ) AS evt
  FROM STREAM(ps_broker_raw)
)
SELECT source_topic, source_partition, source_offset, kafka_timestamp, processed_at,
       evt.event_id, evt.order_id, evt.source_version, evt.op, evt.status,
       evt.amount_cents, evt.produced_at_ms
FROM parsed;
