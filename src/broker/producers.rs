use std::{error::Error, fmt, sync::Arc};

use std::sync::atomic::{AtomicI64, Ordering};

use crate::storage::Database;

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct ProducerIdentity {
    pub(crate) producer_id: i64,
    pub(crate) producer_epoch: i16,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum ProducerError {
    Storage,
    IdExhausted,
    UnknownProducerId,
    InvalidProducerEpoch,
}

impl fmt::Display for ProducerError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(match self {
            Self::Storage => "storage unavailable",
            Self::IdExhausted => "producer ID space exhausted",
            Self::UnknownProducerId => "unknown producer ID",
            Self::InvalidProducerEpoch => "invalid producer epoch",
        })
    }
}

impl Error for ProducerError {}

// IDs are contiguous and the only supported epoch is zero.
#[derive(Clone, Debug)]
pub(crate) struct ProducerCoordinator {
    highest: Arc<AtomicI64>,
    db: Option<Database>,
}

impl ProducerCoordinator {
    pub(crate) fn new() -> Self {
        Self {
            highest: Arc::default(),
            db: None,
        }
    }

    pub(crate) async fn restore(&mut self, db: Database) -> anyhow::Result<()> {
        let last = db
            .run(|conn| Ok(conn.query_row("SELECT producer_id FROM meta", [], |row| row.get(0))?))
            .await?;
        self.highest.store(last, Ordering::Release);
        self.db = Some(db);
        Ok(())
    }

    pub(crate) async fn allocate(&self) -> Result<ProducerIdentity, ProducerError> {
        let producer_id = if let Some(db) = &self.db {
            let highest = self.highest.clone();
            db.run(move |conn| {
                let id: i64 = conn.query_row(
                    "UPDATE meta SET producer_id=producer_id+1
                     WHERE producer_id < ?1 RETURNING producer_id",
                    [i64::MAX],
                    |row| row.get(0),
                )?;
                highest.store(id, Ordering::Release);
                Ok(id)
            })
            .await
            .map_err(|_| ProducerError::Storage)?
        } else {
            self.highest
                .try_update(Ordering::AcqRel, Ordering::Acquire, |n| n.checked_add(1))
                .map_err(|_| ProducerError::IdExhausted)?
                + 1
        };
        Ok(ProducerIdentity {
            producer_id,
            producer_epoch: 0,
        })
    }

    pub(crate) async fn validate(
        &self,
        producer_id: i64,
        producer_epoch: i16,
    ) -> Result<(), ProducerError> {
        if producer_id < 1 || producer_id > self.highest.load(Ordering::Acquire) {
            Err(ProducerError::UnknownProducerId)
        } else if producer_epoch != 0 {
            Err(ProducerError::InvalidProducerEpoch)
        } else {
            Ok(())
        }
    }
}

impl Default for ProducerCoordinator {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::{ProducerCoordinator, ProducerError, ProducerIdentity};

    #[tokio::test]
    async fn allocates_positive_ids_and_validates_epoch_zero() {
        let coordinator = ProducerCoordinator::new();
        let first = coordinator.allocate().await.expect("first producer");
        let second = coordinator.allocate().await.expect("second producer");

        assert_eq!(
            first,
            ProducerIdentity {
                producer_id: 1,
                producer_epoch: 0
            }
        );
        assert_eq!(
            second,
            ProducerIdentity {
                producer_id: 2,
                producer_epoch: 0
            }
        );
        assert_eq!(coordinator.validate(1, 0).await, Ok(()));
        assert_eq!(
            coordinator.validate(99, 0).await,
            Err(ProducerError::UnknownProducerId)
        );
        assert_eq!(
            coordinator.validate(1, 1).await,
            Err(ProducerError::InvalidProducerEpoch)
        );
    }
}
