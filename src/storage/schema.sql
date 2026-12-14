CREATE TABLE meta (
    id INTEGER PRIMARY KEY CHECK(id=1),
    producer_id INTEGER NOT NULL DEFAULT 0,
    retained_bytes INTEGER NOT NULL DEFAULT 0,
    appended INTEGER NOT NULL DEFAULT 0,
    evicted INTEGER NOT NULL DEFAULT 0
);
INSERT INTO meta(id) VALUES(1);
CREATE TABLE topics (name TEXT PRIMARY KEY, uuid TEXT UNIQUE NOT NULL, partitions INTEGER NOT NULL);
CREATE TABLE offsets (
    group_id TEXT, topic TEXT, part INTEGER, committed INTEGER NOT NULL, metadata TEXT,
    PRIMARY KEY(group_id, topic, part)
);
CREATE TABLE schemas (
    subject TEXT, version INTEGER, schema_id INTEGER NOT NULL, schema_text TEXT NOT NULL,
    PRIMARY KEY(subject, version)
);
CREATE TABLE watermarks (
    topic TEXT, part INTEGER, next_offset INTEGER NOT NULL,
    PRIMARY KEY(topic, part)
);
CREATE TABLE batches (
    id INTEGER PRIMARY KEY,
    topic TEXT NOT NULL, part INTEGER NOT NULL, base INTEGER NOT NULL, last INTEGER NOT NULL,
    ingested INTEGER NOT NULL, data BLOB NOT NULL
);
CREATE UNIQUE INDEX batch_lookup ON batches(topic, part, last);
CREATE INDEX batch_age ON batches(ingested);
CREATE TRIGGER count_append AFTER INSERT ON batches BEGIN
    UPDATE meta SET retained_bytes=retained_bytes+length(new.data), appended=appended+1;
END;
CREATE TRIGGER count_eviction AFTER DELETE ON batches BEGIN
    UPDATE meta SET retained_bytes=retained_bytes-length(old.data), evicted=evicted+1;
END;
-- Keep retry evidence independently of the payload retention window.
CREATE TABLE receipts (
    topic TEXT, part INTEGER, producer INTEGER, base INTEGER,
    first_sequence INTEGER NOT NULL, next_sequence INTEGER NOT NULL, digest BLOB NOT NULL,
    PRIMARY KEY(topic, part, producer, base)
);
PRAGMA user_version=1;
