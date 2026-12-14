use anyhow::{Result, ensure};
use rusqlite::{Connection, OptionalExtension, params};

use crate::config::TopicRetention;

pub(super) fn configure(conn: &Connection, rules: &[TopicRetention], budget: i64) -> Result<()> {
    // Policy belongs to this process. A change to CLI flags takes effect on reopen.
    conn.execute_batch(
        "CREATE TEMP TABLE reservations (
            topic TEXT PRIMARY KEY, age_seconds INTEGER NOT NULL, budget INTEGER NOT NULL
        )",
    )?;
    let mut remaining = budget;
    for rule in rules {
        let bytes = i64::from(rule.mib.get()) * 1024 * 1024;
        remaining -= bytes;
        ensure!(
            remaining > 0,
            "topic reservations must leave space in --max-storage-mb for other topics"
        );
        let inserted = conn.execute(
            "INSERT OR IGNORE INTO reservations VALUES(?,?,?)",
            params![rule.topic, i64::from(rule.minutes.get()) * 60, bytes],
        )?;
        ensure!(
            inserted == 1,
            "duplicate --topic-retention for {}",
            rule.topic
        );
    }
    Ok(())
}

pub(super) fn prune(conn: &Connection, age: i64, budget: i64) -> Result<()> {
    conn.execute(
        "DELETE FROM batches WHERE ingested <= unixepoch() - ?1
         AND topic NOT IN (SELECT topic FROM reservations)",
        [age],
    )?;
    let mut rules = conn.prepare("SELECT topic,age_seconds,budget FROM reservations")?;
    let mut rows = rules.query([])?;
    while let Some(row) = rows.next()? {
        let topic: String = row.get(0)?;
        let age: i64 = row.get(1)?;
        let limit: i64 = row.get(2)?;
        conn.execute(
            "DELETE FROM batches WHERE topic=? AND ingested <= unixepoch() - ?",
            params![topic, age],
        )?;
        trim_topic(conn, &topic, limit)?;
    }
    reserve_shared(conn, budget, "", 0)?;
    Ok(())
}

// Free space before inserting so a successful append can never evict its own new batches.
// This and the append share a transaction, including receipt and watermark updates.
pub(crate) fn make_room(
    conn: &Connection,
    budget: i64,
    topic: &str,
    incoming: i64,
) -> Result<bool> {
    let reserved: Option<i64> = conn
        .prepare_cached("SELECT budget FROM reservations WHERE topic=?")?
        .query_row([topic], |r| r.get(0))
        .optional()?;
    match reserved {
        Some(limit) if incoming > limit => Ok(false),
        Some(limit) => {
            trim_topic(conn, topic, limit - incoming)?;
            Ok(true)
        }
        None => reserve_shared(conn, budget, topic, incoming),
    }
}

fn reserve_shared(conn: &Connection, budget: i64, topic: &str, incoming: i64) -> Result<bool> {
    let (reserved, occupied): (i64, i64) = conn
        .prepare_cached(
            "SELECT coalesce(sum(r.budget),0), coalesce(sum(u.bytes),0)
         FROM reservations r LEFT JOIN topic_usage u USING(topic)",
        )?
        .query_row([], |r| Ok((r.get(0)?, r.get(1)?)))?;
    let shared = budget - reserved;
    if incoming > shared {
        return Ok(false);
    }
    let used: i64 = conn
        .prepare_cached("SELECT retained_bytes FROM meta WHERE id=1")?
        .query_row([], |r| r.get(0))?;
    let mut excess = used - occupied + incoming - shared;
    while excess > 0 {
        // Count pending bytes when selecting the largest user, but trim only older data.
        let (victim, bytes): (String, i64) = conn
            .prepare_cached(
                "SELECT topic, bytes FROM topic_usage
             WHERE bytes > 0 AND topic NOT IN (SELECT topic FROM reservations)
             ORDER BY bytes + CASE WHEN topic=? THEN ? ELSE 0 END DESC, topic LIMIT 1",
            )?
            .query_row(params![topic, incoming], |r| Ok((r.get(0)?, r.get(1)?)))?;
        let amount = excess.min(bytes);
        evict(conn, &victim, amount)?;
        excess -= amount;
    }
    Ok(true)
}

fn trim_topic(conn: &Connection, topic: &str, target: i64) -> Result<()> {
    let used: i64 = conn
        .prepare_cached("SELECT bytes FROM topic_usage WHERE topic=?")?
        .query_row([topic], |r| r.get(0))
        .optional()?
        .unwrap_or(0);
    if used > target {
        evict(conn, topic, used - target)?;
    }
    Ok(())
}

fn evict(conn: &Connection, topic: &str, mut excess: i64) -> Result<()> {
    let mut stmt =
        conn.prepare_cached("SELECT id, length(data) FROM batches WHERE topic=? ORDER BY id")?;
    let mut rows = stmt.query([topic])?;
    while let Some(row) = rows.next()? {
        excess -= row.get::<_, i64>(1)?;
        if excess <= 0 {
            let cutoff: i64 = row.get(0)?;
            drop(rows);
            conn.execute(
                "DELETE FROM batches WHERE topic=? AND id<=?",
                params![topic, cutoff],
            )?;
            return Ok(());
        }
    }
    anyhow::bail!("stored byte count is inconsistent for {topic}")
}
