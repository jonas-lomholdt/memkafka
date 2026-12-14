use std::{fmt::Write, path::Path};

use anyhow::Result;
use rusqlite::Connection;

use super::Database;

impl Database {
    pub(crate) async fn metrics(&self) -> Result<String> {
        let budget = self.budget;
        let age = self.age_seconds;
        let dir = self.dir.clone();
        // Keep scrape failures separate from the health of the write path.
        let writer = self.inner.clone().lock_owned().await;
        anyhow::ensure!(self.healthy(), "storage offline");
        tokio::task::spawn_blocking(move || {
            let conn = &writer.conn;
            let (bytes, appended, evicted): (i64, i64, i64) = conn.query_row(
                "SELECT retained_bytes, appended, evicted FROM meta WHERE id=1",
                [],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )?;
            let reserved: i64 = conn.query_row(
                "SELECT coalesce(sum(budget),0) FROM reservations",
                [],
                |row| row.get(0),
            )?;
            let mut out = format!(
                "memkafka_retained_bytes {bytes}\n\
                 memkafka_retention_limit_bytes {budget}\n\
                 memkafka_shared_limit_bytes {}\n\
                 memkafka_appended_batches_total {appended}\n\
                 memkafka_evicted_batches_total {evicted}\n",
                budget - reserved
            );
            topic_metrics(conn, age, &mut out)?;
            consumer_metrics(conn, age, &mut out)?;
            drop(writer);
            disk_metrics(&dir, &mut out)?;
            Ok(out)
        })
        .await?
    }
}

fn label(raw: &str) -> String {
    raw.replace('\\', "\\\\")
        .replace('"', "\\\"")
        .replace('\n', "\\n")
}

fn topic_metrics(conn: &Connection, age: i64, out: &mut String) -> Result<()> {
    let mut stmt = conn.prepare(
        "SELECT topic, coalesce(bytes,0), coalesce(evicted,0), coalesce(budget,0),
                coalesce(age_seconds,?1), coalesce((SELECT max(0,unixepoch()-ingested)
                FROM batches b WHERE b.topic=t.topic ORDER BY id LIMIT 1),0)
         FROM (SELECT topic FROM topic_usage UNION SELECT topic FROM reservations
               UNION SELECT name FROM topics) t
         LEFT JOIN topic_usage USING(topic) LEFT JOIN reservations USING(topic) ORDER BY topic",
    )?;
    let mut rows = stmt.query([age])?;
    while let Some(row) = rows.next()? {
        let topic = label(row.get_ref(0)?.as_str()?);
        for (i, name) in [
            "retained_bytes",
            "evicted_batches_total",
            "reserved_bytes",
            "retention_seconds",
            "oldest_age_seconds",
        ]
        .iter()
        .enumerate()
        {
            let value: i64 = row.get(i + 1)?;
            writeln!(out, "memkafka_topic_{name}{{topic=\"{topic}\"}} {value}")?;
        }
    }
    Ok(())
}

fn consumer_metrics(conn: &Connection, age: i64, out: &mut String) -> Result<()> {
    let mut stmt = conn.prepare(
        "SELECT o.group_id, o.topic, o.part, o.committed, coalesce(w.next_offset,0),
            coalesce((SELECT base FROM batches b WHERE b.topic=o.topic AND b.part=o.part
                      ORDER BY last LIMIT 1), w.next_offset, 0),
            (SELECT b.ingested FROM batches b WHERE b.topic=o.topic AND b.part=o.part
                    AND b.last>=o.committed ORDER BY last LIMIT 1)
                + coalesce(r.age_seconds,?1) - unixepoch()
         FROM offsets o LEFT JOIN watermarks w USING(topic,part)
         LEFT JOIN reservations r USING(topic)
         WHERE o.committed>=0 ORDER BY o.group_id,o.topic,o.part",
    )?;
    let mut rows = stmt.query([age])?;
    while let Some(row) = rows.next()? {
        let group = label(row.get_ref(0)?.as_str()?);
        let topic = label(row.get_ref(1)?.as_str()?);
        let part: i64 = row.get(2)?;
        let committed: i64 = row.get(3)?;
        let end: i64 = row.get(4)?;
        let start: i64 = row.get(5)?;
        let remaining: Option<i64> = row.get(6)?;
        let labels = format!("group=\"{group}\",topic=\"{topic}\",partition=\"{part}\"");
        writeln!(
            out,
            "memkafka_consumer_lag_records{{{labels}}} {}",
            (end - committed).max(0)
        )?;
        writeln!(
            out,
            "memkafka_consumer_expired_records{{{labels}}} {}",
            (start - committed).max(0)
        )?;
        if let Some(seconds) = remaining {
            writeln!(
                out,
                "memkafka_consumer_time_to_expiry_seconds{{{labels}}} {}",
                seconds.max(0)
            )?;
        }
    }
    Ok(())
}

fn disk_metrics(dir: &Path, out: &mut String) -> Result<()> {
    let mut total = 0;
    for suffix in ["", "-wal", "-shm"] {
        match dir.join(format!("memkafka.sqlite3{suffix}")).metadata() {
            Ok(meta) => total += meta.len(),
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
            Err(err) => return Err(err.into()),
        }
    }
    writeln!(out, "memkafka_sqlite_files_bytes {total}")?;
    #[cfg(unix)]
    {
        let stats = rustix::fs::statvfs(dir)?;
        writeln!(
            out,
            "memkafka_volume_available_bytes {}",
            stats.f_bavail.saturating_mul(stats.f_frsize)
        )?;
        writeln!(
            out,
            "memkafka_volume_capacity_bytes {}",
            stats.f_blocks.saturating_mul(stats.f_frsize)
        )?;
    }
    Ok(())
}
