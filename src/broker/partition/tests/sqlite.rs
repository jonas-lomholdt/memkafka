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
