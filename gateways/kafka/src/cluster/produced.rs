//! What came of a Produce request.

use crate::api::{error, sentinel};
use crate::produce::Appended;
use crate::writers::{Admitted, Writers};
use tokio::time::Instant;

/// The admitted batches of one Produce request, each partition's or the
/// Kafka code it was refused with.
#[derive(Debug)]
pub struct Produced<'c, 'a> {
    pub(super) writers: &'c Writers,
    /// Whether the producer wants an answer: not with `acks=0`.
    pub(super) answered: bool,
    pub(super) deadline: Instant,
    pub(super) topics: Vec<(&'a str, Admissions)>,
}

/// Each partition's index and its admitted batch, or the Kafka code it
/// was refused with.
pub(super) type Admissions = Vec<(i32, Result<Admitted, i16>)>;

impl<'a> Produced<'_, 'a> {
    /// Whether a producer that wants no answer had a partition refused.
    pub fn refused_unanswered(&self) -> bool {
        let refused = |(_, admitted): &(i32, Result<Admitted, i16>)| admitted.is_err();
        !self.answered && (self.topics.iter()).any(|(_, partitions)| partitions.iter().any(refused))
    }

    /// Wait for the brokers to confirm every admitted batch, until the
    /// request's timeout. `None` when the producer wants no answer: its
    /// batches still hold their decoded bytes until they are confirmed.
    pub async fn answer(self) -> Option<Vec<(&'a str, Vec<Appended>)>> {
        let answered = self.answered;
        let mut answer = Vec::with_capacity(self.topics.len());
        for (name, partitions) in self.topics {
            let mut appended = Vec::with_capacity(partitions.len());
            for (index, admitted) in partitions {
                let confirmed = match admitted {
                    Ok(admitted) => {
                        Self::confirmed(self.writers, name, &admitted, self.deadline).await
                    }
                    Err(code) => Err(code),
                };
                appended.push(Appended {
                    index,
                    error: confirmed.err().unwrap_or(error::NONE),
                    base_offset: confirmed.unwrap_or(sentinel::NO_OFFSET),
                });
            }
            answer.push((name, appended));
        }
        answered.then_some(answer)
    }

    /// Wait for one partition's confirmation. Gives its first offset.
    async fn confirmed(
        writers: &Writers,
        name: &str,
        admitted: &Admitted,
        deadline: Instant,
    ) -> Result<i64, i16> {
        match tokio::time::timeout_at(deadline, admitted.confirmed()).await {
            Ok(Ok(base)) => Ok(base),
            Ok(Err(failure)) => {
                writers.close(name, admitted, &failure);
                Err(error::REQUEST_TIMED_OUT)
            }
            Err(_) => {
                admitted.leave();
                Err(error::REQUEST_TIMED_OUT)
            }
        }
    }
}
