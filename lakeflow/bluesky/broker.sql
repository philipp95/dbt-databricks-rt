-- Bronze for the Bluesky reference feed. Each Kafka message is one Jetstream frame,
-- keyed by the record's at:// URI. The original bytes stay here for diagnosis and replay.
-- Configuration values are non-secret identifiers from databricks.yml.
CREATE OR REFRESH STREAMING TABLE ps_bsky_raw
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

-- One row per accepted commit event. A commit is one create, update or delete of one record.
-- rev is the revision of the author's repository: a 13-character sortable id that grows with
-- every commit of that author, so it orders the changes of one record.
-- The post text stays in Bronze. Silver keeps its length only.
CREATE OR REFRESH STREAMING TABLE ps_bsky_changes (
  CONSTRAINT valid_change EXPECT (
    did IS NOT NULL AND collection IS NOT NULL AND rkey IS NOT NULL
    AND rev IS NOT NULL AND length(rev) = 13
    AND event_at IS NOT NULL
    AND operation IS NOT NULL AND operation IN ('create', 'update', 'delete')
    AND (operation = 'delete' OR record_cid IS NOT NULL)
  ) ON VIOLATION DROP ROW
)
AS
WITH parsed AS (
  SELECT source_topic, source_partition, source_offset, kafka_timestamp, processed_at,
         from_json(cast(payload AS STRING),
           'payload STRUCT<did: STRING, seq: BIGINT, time: STRING, operation: STRING, collection: STRING, rkey: STRING, rev: STRING, cid: STRING, record: STRUCT<createdAt: STRING, subject: STRING, text: STRING>>'
         ).payload AS evt
  FROM STREAM(ps_bsky_raw)
)
SELECT source_topic, source_partition, source_offset, kafka_timestamp, processed_at,
       concat('at://', evt.did, '/', evt.collection, '/', evt.rkey, '@', evt.rev) AS event_id,
       evt.did, evt.collection, evt.rkey, evt.rev, evt.operation,
       evt.cid AS record_cid,
       coalesce(get_json_object(evt.record.subject, '$.uri'), evt.record.subject) AS subject,
       try_cast(evt.record.createdAt AS TIMESTAMP) AS record_created_at,
       char_length(evt.record.text) AS text_length,
       evt.seq AS source_seq,
       try_cast(evt.time AS TIMESTAMP) AS event_at
FROM parsed;
