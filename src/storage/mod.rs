//! Single-writer experimental storage. All database work runs off the async executor.
mod metrics;
mod retention;

pub(crate) use retention::make_room;

use std::{
    fs::{self, File},
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use anyhow::{Context, Result, ensure};
use rusqlite::Connection;
use tokio::sync::{Mutex, watch};

use crate::config::StorageConfig;

#[derive(Clone, Debug)]
pub(crate) struct Database {
    inner: Arc<Mutex<Writer>>,
    failed: Arc<AtomicBool>,
    pub(crate) budget: i64,
    age_seconds: i64,
    dir: Arc<std::path::PathBuf>,
}

#[derive(Debug)]
struct Writer {
    conn: Connection,
    _lease: File,
}

impl Database {
    pub(crate) async fn open(config: StorageConfig) -> Result<Self> {
        let dir = config
            .data_dir
            .context("--storage sqlite requires --data-dir")?;
        let budget = i64::from(config.max_storage_mb) * 1024 * 1024;
        let data_dir = Arc::new(dir.clone());
        let writer = tokio::task::spawn_blocking(move || -> Result<Writer> {
            fs::create_dir_all(&dir)?;
            let lease = File::options()
                .create(true)
                .truncate(false)
                .write(true)
                .open(dir.join("memkafka.lock"))?;
            lease
                .try_lock()
                .context("cannot exclusively lock MemKafka data directory")?;
            let mut conn = Connection::open(dir.join("memkafka.sqlite3"))?;
            let journal: String =
                conn.query_row("PRAGMA journal_mode=WAL", [], |row| row.get(0))?;
            ensure!(journal == "wal", "storage requires WAL support");
            conn.execute_batch("PRAGMA synchronous=FULL; PRAGMA secure_delete=FAST;")?;
            let version: i64 = conn.query_row("PRAGMA user_version", [], |row| row.get(0))?;
            ensure!(
                (0..=2).contains(&version),
                "unsupported storage schema version {version}"
            );
            retention::configure(&conn, &config.topic_retention, budget)?;
            if version < 2 {
                let tx = conn.transaction()?;
                if version == 0 {
                    tx.execute_batch(include_str!("schema.sql"))?;
                }
                tx.execute_batch(include_str!("topic_usage.sql"))?;
                tx.commit()?;
            }
            Ok(Writer {
                conn,
                _lease: lease,
            })
        })
        .await??;
        let db = Self {
            inner: Arc::new(Mutex::new(writer)),
            failed: Arc::new(AtomicBool::new(false)),
            budget,
            dir: data_dir,
            age_seconds: i64::from(config.retention_minutes) * 60,
        };
        db.prune().await?;
        Ok(db)
    }

    pub(crate) fn healthy(&self) -> bool {
        !self.failed.load(Ordering::Acquire)
    }

    // Acquire the permit before spawning, so queued requests never occupy blocking threads.
    pub(crate) async fn run<T: Send + 'static>(
        &self,
        work: impl FnOnce(&mut Connection) -> Result<T> + Send + 'static,
    ) -> Result<T> {
        let mut writer = self.inner.clone().lock_owned().await;
        ensure!(self.healthy(), "storage offline");
        let failed = self.failed.clone();
        tokio::task::spawn_blocking(move || {
            let result = work(&mut writer.conn);
            if let Err(error) = &result {
                failed.store(true, Ordering::Release);
                tracing::error!(%error, "storage failure, restart required");
            }
            result
        })
        .await?
    }

    pub(crate) async fn prune(&self) -> Result<()> {
        let age = self.age_seconds;
        let budget = self.budget;
        self.run(move |conn| {
            let tx = conn.transaction()?;
            retention::prune(&tx, age, budget)?;
            tx.commit()?;
            Ok(())
        })
        .await
    }

    pub(crate) async fn maintain(self, mut stop: watch::Receiver<bool>) -> Result<()> {
        loop {
            tokio::select! {
                _ = stop.changed() => return Ok(()),
                () = tokio::time::sleep(Duration::from_secs(15)) => self.prune().await?,
            }
        }
    }
}
