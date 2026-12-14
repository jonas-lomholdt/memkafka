use anyhow::Result;
use bytes::BytesMut;
use kafka_protocol::records::NO_PRODUCER_ID;
use rusqlite::{Connection, OptionalExtension, params};
use sha2::{Digest, Sha256};

use super::{
    AppendError, AppendResult, FetchError, FetchSnapshot, RECENT_APPEND_LIMIT, ValidatedBatch,
    assign_offsets, next_sequence, validate_sequences,
};
use crate::storage::{Database, make_room};

#[derive(Debug, Clone)]
pub(super) struct DiskLog {
    db: Database,
    topic: String,
    part: u32,
}

impl DiskLog {
    pub(super) fn new(db: Database, topic: String, part: u32) -> Self {
        Self { db, topic, part }
    }

    fn read_bounds(&self, conn: &Connection) -> Result<(i64, i64)> {
        let next = conn
            .query_row(
                "SELECT next_offset FROM watermarks WHERE topic=?1 AND part=?2",
                params![self.topic, self.part],
                |r| r.get(0),
            )
            .optional()?
            .unwrap_or(0);
        let start = conn
            .query_row(
                "SELECT base FROM batches WHERE topic=?1 AND part=?2 ORDER BY last LIMIT 1",
                params![self.topic, self.part],
                |r| r.get(0),
            )
            .optional()?
            .unwrap_or(next);
        Ok((start, next))
    }

    pub(super) async fn bounds(&self) -> Result<(i64, i64), FetchError> {
        let log = self.clone();
        self.db
            .run(move |conn| log.read_bounds(conn))
            .await
            .map_err(|_| FetchError::Storage)
    }

    pub(super) async fn fetch(
        &self,
        offset: i64,
        max_bytes: usize,
    ) -> Result<FetchSnapshot, FetchError> {
        let log = self.clone();
        self.db
            .run(move |conn| {
                let (start_offset, high_watermark) = log.read_bounds(conn)?;
                if !(start_offset..=high_watermark).contains(&offset) {
                    return Ok(Err(FetchError::OutOfRange));
                }
                let mut stmt = conn.prepare_cached(
                "SELECT data FROM batches WHERE topic=?1 AND part=?2 AND last>=?3 ORDER BY last")?;
                let mut rows = stmt.query(params![log.topic, log.part, offset])?;
                let mut records = BytesMut::new();
                while let Some(row) = rows.next()? {
                    let bytes = row.get_ref(0)?.as_blob()?;
                    if !records.is_empty() && records.len().saturating_add(bytes.len()) > max_bytes
                    {
                        break;
                    }
                    records.extend_from_slice(bytes);
                }
                Ok(Ok(FetchSnapshot {
                    start_offset,
                    high_watermark,
                    records: records.freeze(),
                }))
            })
            .await
            .map_err(|_| FetchError::Storage)?
    }

    pub(super) async fn append(
        &self,
        batches: Vec<ValidatedBatch>,
    ) -> Result<AppendResult, AppendError> {
        let log = self.clone();
        self.db
            .run(move |conn| log.write(conn, batches))
            .await
            .map_err(|_| AppendError::Storage)?
    }

    fn write(
        &self,
        conn: &mut Connection,
        batches: Vec<ValidatedBatch>,
    ) -> Result<Result<AppendResult, AppendError>> {
        let tx = conn.transaction()?;
        let (start_offset, base_offset) = self.read_bounds(&tx)?;
        let Some(count) = batches
            .iter()
            .try_fold(0i32, |n, b| n.checked_add(b.record_count))
        else {
            return Ok(Err(AppendError::OffsetOverflow));
        };
        let Some(next) = base_offset.checked_add(i64::from(count)) else {
            return Ok(Err(AppendError::OffsetOverflow));
        };
        let producer = batches[0].producer_id;
        if producer != NO_PRODUCER_ID {
            // Hash original producer bytes before assigning offsets. The last five receipts
            // survive eviction without keeping a second copy of any application payload.
            let mut hash = Sha256::new();
            for batch in &batches {
                hash.update(&batch.bytes);
            }
            let digest = hash.finalize();
            let first = batches[0].base_sequence;
            let prior: Option<i64> = tx
                .query_row(
                    "SELECT base FROM receipts WHERE topic=? AND part=? AND producer=?
                 AND first_sequence=? AND digest=? ORDER BY base DESC LIMIT 1",
                    params![self.topic, self.part, producer, first, &digest[..]],
                    |r| r.get(0),
                )
                .optional()?;
            if let Some(base) = prior {
                return Ok(Ok(AppendResult {
                    start_offset,
                    base_offset: base,
                    last_offset: base + i64::from(count) - 1,
                    record_count: count,
                    appended: false,
                }));
            }
            let expected: Option<i32> = tx
                .query_row(
                    "SELECT next_sequence FROM receipts WHERE topic=? AND part=? AND producer=?
                 ORDER BY base DESC LIMIT 1",
                    params![self.topic, self.part, producer],
                    |r| r.get(0),
                )
                .optional()?;
            if expected.is_none() && first != 0 {
                return Ok(Err(AppendError::OutOfOrderSequence));
            }
            if let Err(error) = validate_sequences(&batches, expected.unwrap_or(0)) {
                return Ok(Err(error));
            }
            tx.execute(
                "INSERT INTO receipts VALUES(?,?,?,?,?,?,?)",
                params![
                    self.topic,
                    self.part,
                    producer,
                    base_offset,
                    first,
                    next_sequence(first, count),
                    &digest[..]
                ],
            )?;
            tx.execute(
                "DELETE FROM receipts WHERE topic=?1 AND part=?2 AND producer=?3 AND base <=
                 (SELECT base FROM receipts WHERE topic=?1 AND part=?2 AND producer=?3
                  ORDER BY base DESC LIMIT 1 OFFSET ?4)",
                params![self.topic, self.part, producer, RECENT_APPEND_LIMIT as i64],
            )?;
        }
        let incoming = batches.iter().map(|b| b.bytes.len() as i64).sum::<i64>();
        if !make_room(&tx, self.db.budget, &self.topic, incoming)? {
            return Ok(Err(AppendError::TooLarge));
        }
        for batch in assign_offsets(batches, base_offset) {
            tx.execute(
                "INSERT INTO batches(topic,part,base,last,ingested,data)
                VALUES(?,?,?,?,max(unixepoch(),coalesce((SELECT max(ingested) FROM batches),0)),?)",
                params![
                    self.topic,
                    self.part,
                    batch.base_offset,
                    batch.last_offset,
                    batch.bytes.as_ref()
                ],
            )?;
        }
        tx.execute(
            "INSERT OR REPLACE INTO watermarks VALUES(?,?,?)",
            params![self.topic, self.part, next],
        )?;
        let (start_offset, _) = self.read_bounds(&tx)?;
        tx.commit()?;
        Ok(Ok(AppendResult {
            start_offset,
            base_offset,
            last_offset: next - 1,
            record_count: count,
            appended: true,
        }))
    }
}
