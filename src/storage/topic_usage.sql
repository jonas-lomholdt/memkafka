-- Upgrade v1 in the same transaction as the initial accounting scan.
CREATE INDEX batches_by_topic ON batches(topic, id);
CREATE INDEX batches_by_topic_age ON batches(topic, ingested);
CREATE TABLE topic_usage (
    topic TEXT PRIMARY KEY,
    bytes INTEGER NOT NULL CHECK(bytes >= 0),
    evicted INTEGER NOT NULL DEFAULT 0
);
INSERT INTO topic_usage(topic, bytes)
    SELECT topic, sum(length(data)) FROM batches GROUP BY topic;
CREATE TRIGGER topic_append AFTER INSERT ON batches BEGIN
    INSERT INTO topic_usage(topic, bytes) VALUES(new.topic, length(new.data))
        ON CONFLICT(topic) DO UPDATE SET bytes=bytes+excluded.bytes;
END;
CREATE TRIGGER topic_eviction AFTER DELETE ON batches BEGIN
    UPDATE topic_usage SET bytes=bytes-length(old.data), evicted=evicted+1 WHERE topic=old.topic;
END;
PRAGMA user_version=2;
