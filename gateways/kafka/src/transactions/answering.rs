//! Answers to the requests about transactions, as far as their client may use
//! them: a transactional ID needs the right a group of that name does.

use super::Transactions;
use super::request::{self, AddOffsets, AddPartitions, End, InitRequest};
use crate::api::{Api, Header, Refused, error};
use crate::rights::Rights;
use crate::wire::{Reader, Writer};
use ozzy_proto::access::TopicRight;

impl Transactions {
    /// Answer the request `header` begins, whose body `reader` stands at, to a
    /// client with `rights`. It names at most `most` partitions.
    pub async fn answer(
        &self,
        header: &Header<'_>,
        (reader, writer): (&mut Reader<'_>, &mut Writer<'_>),
        rights: &Rights,
        most: usize,
    ) -> Result<(), Refused> {
        let version = header.version;
        match header.api {
            Api::InitProducerId => {
                let asked = InitRequest::read(reader, version)?;
                let id = asked.id.ok_or(Refused::Close)?;
                let producer = match allowed(rights, id) {
                    Ok(()) => self.init(id, asked.timeout_ms, asked.by).await,
                    Err(code) => Err(code),
                };
                request::write_init(writer, version, producer);
            }
            Api::AddPartitionsToTxn => {
                let asked = AddPartitions::read(reader, version, most)?;
                let refused = |topic: &str| {
                    let known = !crate::own(topic);
                    if !known {
                        Some(error::UNKNOWN_TOPIC_OR_PARTITION)
                    } else if rights.allows(TopicRight::Write, topic) {
                        None
                    } else {
                        Some(error::TOPIC_AUTHORIZATION_FAILED)
                    }
                };
                let all = asked
                    .topics
                    .iter()
                    .all(|(topic, _)| refused(topic).is_none());
                let code = match allowed(rights, asked.id) {
                    Err(code) => code,
                    Ok(()) if all => self.open(asked.id, asked.by, None).await,
                    Ok(()) => error::OPERATION_NOT_ATTEMPTED,
                };
                let codes = |topic: &str| match code {
                    error::OPERATION_NOT_ATTEMPTED => refused(topic).unwrap_or(code),
                    _ => code,
                };
                request::write_partitions(writer, version, &asked.topics, codes);
            }
            Api::AddOffsetsToTxn => {
                let asked = AddOffsets::read(reader, version)?;
                let code = match allowed(rights, asked.id) {
                    Err(code) => code,
                    Ok(()) if asked.group.is_empty() => error::INVALID_GROUP_ID,
                    Ok(()) if !rights.uses(asked.group) => error::GROUP_AUTHORIZATION_FAILED,
                    Ok(()) => self.open(asked.id, asked.by, Some(asked.group)).await,
                };
                request::write_code(writer, header.api, version, code);
            }
            Api::EndTxn => {
                let asked = End::read(reader, version)?;
                let code = match allowed(rights, asked.id) {
                    Err(code) => code,
                    Ok(()) => self.end(asked.id, asked.by, asked.commit).await,
                };
                request::write_code(writer, header.api, version, code);
            }
            _ => return Err(Refused::Close),
        }
        Ok(())
    }
}

/// Refuses the transactional ID `id` unless a client with `rights` may use it.
pub fn allowed(rights: &Rights, id: &str) -> Result<(), i16> {
    let allowed = rights.uses(id);
    (allowed.then_some(())).ok_or(error::TRANSACTIONAL_ID_AUTHORIZATION_FAILED)
}
