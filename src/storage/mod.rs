//! Single-writer experimental storage. All database work runs off the async executor.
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
            match version {
                0 => {
                    let tx = conn.transaction()?;
                    tx.execute_batch(include_str!("schema.sql"))?;
                    tx.commit()?;
                }
                1 => {}
                _ => anyhow::bail!("unsupported storage schema version {version}"),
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
            budget: i64::from(config.max_storage_mb) * 1024 * 1024,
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
            tx.execute(
                "DELETE FROM batches WHERE ingested <= unixepoch() - ?1",
                [age],
            )?;
            trim_bytes(&tx, budget)?;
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

    pub(crate) async fn metrics(&self) -> Result<String> {
        let budget = self.budget;
        self.run(move |conn| {
            let (bytes, appended, evicted): (i64, i64, i64) = conn.query_row(
                "SELECT retained_bytes, appended, evicted FROM meta WHERE id=1",
                [],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )?;
            Ok(format!(
                "memkafka_retained_bytes {bytes}\n\
                 memkafka_retention_limit_bytes {budget}\n\
                 memkafka_appended_batches_total {appended}\n\
                 memkafka_evicted_batches_total {evicted}\n"
            ))
        })
        .await
    }
}

pub(crate) fn trim_bytes(conn: &Connection, budget: i64) -> Result<()> {
    let used: i64 = conn.query_row("SELECT retained_bytes FROM meta WHERE id=1", [], |r| {
        r.get(0)
    })?;
    if used > budget {
        let mut excess = used - budget;
        let mut stmt = conn.prepare_cached("SELECT id, length(data) FROM batches ORDER BY id")?;
        let mut rows = stmt.query([])?;
        while let Some(row) = rows.next()? {
            excess -= row.get::<_, i64>(1)?;
            if excess <= 0 {
                let cutoff: i64 = row.get(0)?;
                drop(rows);
                conn.execute("DELETE FROM batches WHERE id <= ?1", [cutoff])?;
                return Ok(());
            }
        }
        anyhow::bail!("stored byte count is inconsistent");
    }
    Ok(())
}
