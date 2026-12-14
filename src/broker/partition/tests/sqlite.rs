use super::{AppendError, FetchError, PartitionLog, batch, idempotent_batch};
use crate::{
    broker::BrokerState,
    config::{Storage, StorageConfig},
    storage::Database,
};
use std::{num::NonZeroU32, path::PathBuf};

struct Directory(PathBuf);
impl Directory {
    fn new() -> Self {
        Self(std::env::temp_dir().join(format!("memkafka-{}", uuid::Uuid::new_v4())))
    }

    fn config(&self) -> StorageConfig {
        StorageConfig {
            mode: Storage::Sqlite,
            data_dir: Some(self.0.clone()),
            retention_minutes: 1,
            max_storage_mb: 1,
            topic_retention: Vec::new(),
        }
    }
}
impl Drop for Directory {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

#[tokio::test]
async fn eviction_is_global_preserves_empty_watermarks_and_retries_after_reopen() {
    let dir = Directory::new();
    let original = idempotent_batch(1, 0, 0, &["first", "second"]);
    {
        let mut db = Database::open(dir.config()).await.unwrap();
        assert!(Database::open(dir.config()).await.is_err());
        db.budget = original.len() as i64;
        let first = PartitionLog::persistent(db.clone(), "edi".into(), 0);
        let other = PartitionLog::persistent(db.clone(), "edi".into(), 1);
        first.append(original.clone()).await.unwrap();
        let snapshot = first.fetch(1, 1).await.unwrap();
        assert_eq!(snapshot.records, original);
        other.append(batch(&["another"])).await.unwrap();
        assert_eq!(first.bounds().await.unwrap(), (2, 2));
        assert_eq!(
            first.fetch(1, 1000).await.unwrap_err(),
            FetchError::OutOfRange
        );
        assert!(first.fetch(2, 1000).await.unwrap().records.is_empty());
        assert!(
            db.metrics()
                .await
                .unwrap()
                .contains("memkafka_evicted_batches_total 1")
        );
    }
    let db = Database::open(dir.config()).await.unwrap();
    let log = PartitionLog::persistent(db.clone(), "edi".into(), 0);
    let retry = log.append(original).await.unwrap();
    assert!(!retry.appended);
    assert_eq!((retry.base_offset, retry.start_offset), (0, 2));
    assert_eq!(
        log.append(idempotent_batch(1, 0, 0, &["changed"])).await,
        Err(AppendError::DuplicateSequence)
    );
    assert_eq!(
        log.append(idempotent_batch(1, 0, 3, &["gap"])).await,
        Err(AppendError::OutOfOrderSequence)
    );
    let next = log
        .append(idempotent_batch(1, 0, 2, &["new"]))
        .await
        .unwrap();
    assert_eq!(next.base_offset, 2);
    assert_eq!(log.bounds().await.unwrap(), (2, 3));
}

#[tokio::test]
async fn expiry_uses_broker_time_and_failed_writes_cannot_advance_state() {
    let dir = Directory::new();
    let mut db = Database::open(dir.config()).await.unwrap();
    let log = PartitionLog::persistent(db.clone(), "t".into(), 0);
    log.append(batch(&["one"])).await.unwrap();
    db.run(|conn| {
        conn.execute("UPDATE batches SET ingested=unixepoch()-61", [])?;
        Ok(())
    })
    .await
    .unwrap();
    log.append(batch(&["two"])).await.unwrap();
    db.prune().await.unwrap();
    assert_eq!(log.bounds().await.unwrap(), (1, 2));
    db.budget = 1;
    let tiny = PartitionLog::persistent(db.clone(), "t".into(), 0);
    let records = idempotent_batch(8, 0, 0, &["three"]);
    assert_eq!(
        tiny.append(records.clone()).await,
        Err(AppendError::TooLarge)
    );
    assert_eq!(log.bounds().await.unwrap(), (1, 2));
    assert_eq!(log.append(records).await.unwrap().base_offset, 2);
    db.run(|conn| {
        conn.execute_batch("PRAGMA query_only=ON")?;
        Ok(())
    })
    .await
    .unwrap();
    assert_eq!(
        log.append(batch(&["four"])).await,
        Err(AppendError::Storage)
    );
    assert!(!db.healthy());
    drop((db, log, tiny));
    let reopened = Database::open(dir.config()).await.unwrap();
    let restored = PartitionLog::persistent(reopened, "t".into(), 0);
    assert_eq!(restored.bounds().await.unwrap(), (1, 3));
}

#[tokio::test]
async fn restart_keeps_topic_ids_partition_counts_and_producer_allocation() {
    let dir = Directory::new();
    let broker = || BrokerState::new(1, true, false, NonZeroU32::new(2).unwrap());
    let mut before = broker();
    before
        .restore(Database::open(dir.config()).await.unwrap())
        .await
        .unwrap();
    let explicit = before
        .topics()
        .create_explicit("explicit", 6, 1)
        .await
        .unwrap();
    let auto = before
        .topics()
        .get_or_auto_create("auto", true)
        .await
        .unwrap()
        .unwrap();
    let pid = before.producers().allocate().await.unwrap().producer_id;
    drop(before);
    let mut after = broker();
    after
        .restore(Database::open(dir.config()).await.unwrap())
        .await
        .unwrap();
    for meta in [explicit, auto] {
        assert_eq!(after.topics().get_by_id(meta.id).await.unwrap(), meta);
    }
    after.producers().validate(pid, 0).await.unwrap();
    assert_eq!(
        after.producers().allocate().await.unwrap().producer_id,
        pid + 1
    );
}

#[tokio::test]
async fn reservations_and_shared_pressure_protect_quiet_topics_and_survive_reconfiguration() {
    let dir = Directory::new();
    let mut config = dir.config();
    config.max_storage_mb = 2;
    config
        .topic_retention
        .push("reserved:10:1".parse().unwrap());
    let db = Database::open(config.clone()).await.unwrap();
    let log = |name: &str| PartitionLog::persistent(db.clone(), name.into(), 0);
    let reserved = log("reserved");
    let quiet = log("quiet");
    let hot = log("hot");
    let large = batch(&[&"a".repeat(600_000)]);
    quiet.append(batch(&["quiet"])).await.unwrap();
    for _ in 0..3 {
        reserved.append(large.clone()).await.unwrap();
        hot.append(large.clone()).await.unwrap();
    }
    assert_eq!(quiet.bounds().await.unwrap(), (0, 1));
    assert_eq!(hot.bounds().await.unwrap(), (2, 3));
    assert_eq!(reserved.bounds().await.unwrap(), (2, 3));
    let huge = batch(&[&"x".repeat(1_100_000)]);
    assert_eq!(
        reserved.append(huge.clone()).await,
        Err(AppendError::TooLarge)
    );
    assert_eq!(hot.append(huge).await, Err(AppendError::TooLarge));
    assert_eq!(hot.bounds().await.unwrap(), (2, 3));
    db.run(|conn| {
        conn.execute("UPDATE batches SET ingested=unixepoch()-90", [])?;
        Ok(())
    })
    .await
    .unwrap();
    drop((hot, quiet, reserved, db));

    let db = Database::open(config.clone()).await.unwrap();
    let hot = PartitionLog::persistent(db.clone(), "hot".into(), 0);
    let reserved = PartitionLog::persistent(db.clone(), "reserved".into(), 0);
    assert_eq!(hot.bounds().await.unwrap(), (3, 3));
    assert_eq!(reserved.bounds().await.unwrap(), (2, 3));
    let metrics = db.metrics().await.unwrap();
    assert!(metrics.contains("memkafka_topic_evicted_batches_total{topic=\"hot\"} 3\n"));
    assert!(metrics.contains("memkafka_shared_limit_bytes 1048576\n"));
    assert!(metrics.contains("memkafka_topic_reserved_bytes{topic=\"reserved\"} 1048576\n"));
    drop((hot, reserved, db));

    config.topic_retention.clear();
    let db = Database::open(config).await.unwrap();
    let reserved = PartitionLog::persistent(db, "reserved".into(), 0);
    assert_eq!(reserved.bounds().await.unwrap(), (3, 3));
}

#[tokio::test]
async fn invalid_rules_are_rejected_before_pruning() {
    use crate::config::Cli;
    use clap::Parser;
    for rule in ["bad name:4:5", "a:1:0", "b:0:1", "c:1", "d:1:1:1"] {
        assert!(
            Cli::try_parse_from([
                "memkafka",
                "--storage",
                "sqlite",
                "--data-dir",
                "unused",
                "--topic-retention",
                rule
            ])
            .is_err()
        );
    }
    let dir = Directory::new();
    let mut config = dir.config();
    config.topic_retention.push("edi:60:1".parse().unwrap());
    assert!(
        Database::open(config.clone())
            .await
            .unwrap_err()
            .to_string()
            .contains("leave space")
    );
    config.max_storage_mb = 4;
    config.topic_retention.push("edi:10:2".parse().unwrap());
    assert!(
        Database::open(config)
            .await
            .unwrap_err()
            .to_string()
            .contains("duplicate")
    );
}

#[tokio::test]
async fn upgrade_v1_preserves_data_and_reports_lag_expiry_and_disk_space() {
    let dir = Directory::new();
    std::fs::create_dir_all(&dir.0).unwrap();
    let original = batch(&["one", "two"]);
    {
        let conn = rusqlite::Connection::open(dir.0.join("memkafka.sqlite3")).unwrap();
        conn.execute_batch(include_str!("../../../storage/schema.sql"))
            .unwrap();
        conn.execute("INSERT INTO batches(topic,part,base,last,ingested,data) VALUES('t',0,0,1,unixepoch(),?)",
            [original.as_ref()]).unwrap();
        conn.execute("INSERT INTO watermarks VALUES('t',0,2)", [])
            .unwrap();
        conn.execute("INSERT INTO offsets VALUES(?,'t',0,1,NULL)", ["g\"\\\n"])
            .unwrap();
    }
    let db = Database::open(dir.config()).await.unwrap();
    let log = PartitionLog::persistent(db.clone(), "t".into(), 0);
    assert_eq!(log.fetch(0, 2048).await.unwrap().records, original);
    let text = db.metrics().await.unwrap();
    let labels = r#"{group="g\"\\\n",topic="t",partition="0"}"#;
    assert!(
        text.contains(&format!("memkafka_consumer_lag_records{labels} 1\n")),
        "{text}"
    );
    assert!(text.contains(&format!("memkafka_consumer_expired_records{labels} 0\n")));
    assert!(text.contains(&format!(
        "memkafka_consumer_time_to_expiry_seconds{labels} "
    )));
    assert!(text.contains(&format!(
        "memkafka_topic_retained_bytes{{topic=\"t\"}} {}\n",
        original.len()
    )));
    assert!(text.contains("memkafka_sqlite_files_bytes "));
    #[cfg(unix)]
    assert!(text.contains("memkafka_volume_available_bytes "));
    db.run(|conn| {
        conn.execute("UPDATE batches SET ingested=unixepoch()-120", [])?;
        Ok(())
    })
    .await
    .unwrap();
    db.prune().await.unwrap();
    let text = db.metrics().await.unwrap();
    assert!(text.contains(&format!("memkafka_consumer_expired_records{labels} 1\n")));
    assert!(!text.contains("memkafka_consumer_time_to_expiry_seconds"));
    assert!(text.contains("memkafka_topic_retained_bytes{topic=\"t\"} 0\n"));
}

#[tokio::test]
async fn shrinking_the_shared_budget_on_reopen_trims_existing_batches() {
    let dir = Directory::new();
    let mut config = dir.config();
    config.max_storage_mb = 3;
    let db = Database::open(config.clone()).await.unwrap();
    let shared = PartitionLog::persistent(db.clone(), "large".into(), 0);
    let reserved = PartitionLog::persistent(db.clone(), "history".into(), 0);
    let payload = batch(&[&"a".repeat(600_000)]);
    for _ in 0..2 {
        shared.append(payload.clone()).await.unwrap();
        reserved.append(payload.clone()).await.unwrap();
    }
    drop((db, shared, reserved));

    config.max_storage_mb = 2;
    config.topic_retention.push("history:10:1".parse().unwrap());
    let db = Database::open(config).await.unwrap();
    for topic in ["large", "history"] {
        let log = PartitionLog::persistent(db.clone(), topic.into(), 0);
        assert_eq!(log.bounds().await.unwrap(), (1, 2));
        assert_eq!(log.append(payload.clone()).await.unwrap().base_offset, 2);
        assert_eq!(log.bounds().await.unwrap(), (2, 3));
    }
    assert!(
        db.metrics()
            .await
            .unwrap()
            .contains(&format!("memkafka_retained_bytes {}\n", payload.len() * 2))
    );
}
