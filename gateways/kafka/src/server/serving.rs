//! Answering the requests of one connection.

use super::answers::Answered;
use super::signin::{Door, Places};
use super::{Limits, Turn};
use crate::api::{self, Api, Header, Refused, error};
use crate::cluster::Cluster;
use crate::cursors::Cursors;
use crate::groups::asking::Asking;
use crate::rights::Rights;
use crate::sequences::Sequences;
use crate::transactions::{self, producer::By, request, request::InitRequest};
use crate::wire::Reader;
use crate::{altering, configs, fetch, metadata, produce, topics};
use std::{cell::Cell, rc::Rc};
use tokio::sync::{Semaphore, SemaphorePermit};

/// Holds back a connection's next request until it is dropped.
pub(super) struct Admission<'k>(&'k Cell<bool>);

impl<'k> Admission<'k> {
    pub(super) fn new(admitting: &'k Cell<bool>) -> Self {
        admitting.set(true);
        Self(admitting)
    }
}

impl Drop for Admission<'_> {
    fn drop(&mut self) {
        self.0.set(false);
    }
}

/// What every connection of a listener shares.
#[derive(Clone, Copy)]
pub(super) struct Shared<'c> {
    pub(super) cluster: &'c Cluster,
    /// The consumer groups' owner, if the gateway has a groups topic.
    pub(super) groups: Option<&'c Asking>,
    /// Whom the listener lets in.
    pub(super) door: &'c Door,
    /// The clients that are signing in.
    pub(super) places: &'c Places,
    pub(super) limits: Limits,
    pub(super) buffered: &'c Semaphore,
    pub(super) turn: &'c Turn,
}

impl Shared<'_> {
    /// The APIs the gateway tells its clients of.
    pub(super) const fn offered(&self) -> api::Offered {
        api::Offered {
            groups: self.groups.is_some(),
            transactions: self.cluster.transacts(),
            sasl: matches!(self.door, Door::Users(_)),
        }
    }
}

/// Who sends a connection's requests.
#[derive(Debug)]
pub(super) struct Client {
    /// Its address, as Kafka names a member's host.
    pub(super) peer: String,
    pub(super) rights: Rights,
}

/// What a connection's requests are served from.
#[derive(Clone, Copy)]
pub(super) struct Serving<'c, 'k> {
    pub(super) shared: Shared<'c>,
    pub(super) client: &'k Client,
    /// The connection's partition readers, taken by the Fetch that runs.
    pub(super) cursors: &'k Cell<Option<Cursors<'c>>>,
    /// What came of the connection's Produce requests.
    pub(super) sequences: &'k Rc<Sequences>,
}

/// The framed answer to `request`, empty if the client wants none, with
/// the listener's bytes it holds until it is written. `admitted` is
/// dropped once the request's records are admitted, a Fetch's once it is
/// answered, any other's right away.
pub(super) async fn respond<'c, 'k>(
    request: Vec<u8>,
    mut held: SemaphorePermit<'c>,
    serving: Serving<'c, 'k>,
    admitted: Admission<'k>,
) -> Answered<'c> {
    let mut reader = Reader::new(&request);
    let header = match Header::read(&mut reader) {
        Ok(header) => header,
        Err(Refused::Versions { correlation }) => {
            let mut answer = Vec::new();
            let mut writer = api::begin(&mut answer, correlation, false);
            let offered = serving.shared.offered();
            api::write_versions(&mut writer, 0, error::UNSUPPORTED_VERSION, offered);
            api::seal(&mut answer);
            return Ok((answer, held));
        }
        Err(refused) => return Err(refused),
    };
    // Only one with a transactional ID is the owner's business.
    let transactional = match header.api {
        Api::InitProducerId if serving.shared.cluster.transacts() => {
            let asked = InitRequest::read(&mut reader.clone(), header.version)?;
            asked.id.is_some()
        }
        api => api.transactional(),
    };
    if header.api.grouped() || transactional {
        let client = serving.client;
        let groups = serving.shared.groups.ok_or(Refused::Close)?;
        // A group request that waits holds back the next one until it is
        // answered.
        let holds = matches!(
            header.api,
            Api::JoinGroup
                | Api::SyncGroup
                | Api::OffsetCommit
                | Api::TxnOffsetCommit
                | Api::InitProducerId
                | Api::AddPartitionsToTxn
                | Api::AddOffsetsToTxn
                | Api::EndTxn
        );
        let admitted = holds.then_some(admitted);
        let answer = groups.ask(&client.peer, &client.rights, request).await?;
        drop(admitted);
        return Ok((answer, held));
    }
    let mut admitted = Some(admitted);
    // A Produce holds back the next request until its records are
    // admitted; a Fetch until it is answered.
    if !matches!(header.api, Api::Produce | Api::Fetch) {
        admitted = None;
    }
    let answer = serving.answer(&header, &mut reader, &mut held, &mut admitted);
    let Some(mut answer) = answer.await? else {
        return Ok((Vec::new(), held));
    };
    api::seal(&mut answer);
    Ok((answer, held))
}

impl<'c> Serving<'c, '_> {
    /// Admit the records of `asked`, then wait for the brokers: `None` if
    /// the producer wants no answer. A refused partition closes the
    /// connection of a producer that wants no answer, as Kafka does, so it
    /// asks Metadata again rather than send on to a gateway that refuses.
    async fn produce<'a>(
        self,
        asked: &produce::Request<'a>,
        admitted: &mut Option<Admission<'_>>,
    ) -> Result<Option<Vec<(&'a str, Vec<produce::Appended>)>>, Refused> {
        let produced = (self.shared.cluster)
            .produce(asked, &self.client.rights, self.sequences)
            .await;
        drop(admitted.take());
        if produced.refused_unanswered() {
            return Err(Refused::Close);
        }
        Ok(produced.answer().await)
    }

    /// The answer to the request `header` begins, whose body `reader`
    /// stands at, before its size: `None` if the client wants none.
    async fn answer(
        self,
        header: &Header<'_>,
        reader: &mut Reader<'_>,
        held: &mut SemaphorePermit<'c>,
        admitted: &mut Option<Admission<'_>>,
    ) -> Result<Option<Vec<u8>>, Refused> {
        let (cluster, limits) = (self.shared.cluster, self.shared.limits);
        let rights = &self.client.rights;
        let version = header.version;
        let mut answer = Vec::new();
        let mut writer = api::begin(&mut answer, header.correlation, header.tagged_answer());
        match header.api {
            Api::Metadata => {
                let asked = metadata::Request::read(reader, version, limits.request_topics)?;
                let read = cluster.metadata(&asked, rights).await;
                read.write(&mut writer, version);
            }
            Api::Produce => {
                let asked = produce::Request::read(reader, version, limits.request_partitions)?;
                let Some(appended) = self.produce(&asked, admitted).await? else {
                    return Ok(None);
                };
                produce::write(&mut writer, version, &appended);
            }
            Api::Fetch => {
                let asked = fetch::Request::read(reader, version, limits.request_partitions)?;
                let fetched = self.fetch(&asked, held).await;
                drop(admitted.take());
                fetch::write(&mut writer, version, &fetched);
            }
            Api::ListOffsets => {
                let asked = fetch::read_list(reader, version, limits.request_partitions)?;
                let listed = cluster.list_offsets(&asked, rights).await;
                fetch::write_list(&mut writer, version, &listed);
            }
            // The groups owner answers most of these: see `respond`. A client
            // signs in once, before it is served.
            Api::SaslHandshake
            | Api::SaslAuthenticate
            | Api::FindCoordinator
            | Api::JoinGroup
            | Api::Heartbeat
            | Api::LeaveGroup
            | Api::SyncGroup
            | Api::OffsetCommit
            | Api::OffsetFetch
            | Api::DescribeGroups
            | Api::ListGroups
            | Api::DeleteGroups
            | Api::OffsetDelete
            | Api::AddPartitionsToTxn
            | Api::AddOffsetsToTxn
            | Api::EndTxn
            | Api::TxnOffsetCommit => return Err(Refused::Close),
            Api::ApiVersions
            | Api::InitProducerId
            | Api::DescribeConfigs
            | Api::AlterConfigs
            | Api::IncrementalAlterConfigs
            | Api::DescribeCluster
            | Api::CreateTopics
            | Api::CreatePartitions
            | Api::DeleteTopics => self.plain(header, reader, &mut writer).await?,
        }
        Ok(Some(answer))
    }

    /// Answer a request about versions, producers, topics, or the
    /// cluster, whose body `reader` stands at.
    async fn plain(
        self,
        header: &Header<'_>,
        reader: &mut Reader<'_>,
        writer: &mut crate::wire::Writer<'_>,
    ) -> Result<(), Refused> {
        let (cluster, most, version) = (
            self.shared.cluster,
            self.shared.limits.request_topics,
            header.version,
        );
        let rights = &self.client.rights;
        match header.api {
            Api::ApiVersions => {
                api::read_versions(reader, version)?;
                api::write_versions(writer, version, error::NONE, self.shared.offered());
            }
            Api::DescribeConfigs => {
                let asked = configs::read(reader, version, most)?;
                configs::write(writer, version, &cluster.configs(&asked, rights).await);
            }
            api @ (Api::AlterConfigs | Api::IncrementalAlterConfigs) => {
                let asked = altering::Alter::read(reader, api, version, most)?;
                let altered = cluster.alter_configs(&asked, rights).await;
                altering::write(writer, api, version, &altered);
            }
            Api::CreateTopics => {
                let asked = topics::Create::read(reader, version, most)?;
                let created = cluster.create_topics(&asked, rights).await;
                topics::write_create(writer, version, &created);
            }
            Api::DeleteTopics => {
                let asked = topics::Delete::read(reader, version, most)?;
                let deleted = cluster.delete_topics(&asked, rights).await;
                topics::write_delete(writer, version, &deleted);
            }
            Api::CreatePartitions => {
                let asked = topics::Grow::read(reader, version, most)?;
                let grown = cluster.create_partitions(&asked, rights).await;
                topics::write_grow(writer, version, &grown);
            }
            Api::InitProducerId => {
                // The gateway has no transactions, or none are asked for.
                let producer = match InitRequest::read(reader, version)?.id {
                    Some(_) => Err(error::TRANSACTIONAL_ID_AUTHORIZATION_FAILED),
                    None => Ok(By {
                        producer: transactions::producer_id(),
                        epoch: 0,
                    }),
                };
                request::write_init(writer, version, producer);
            }
            Api::DescribeCluster => {
                let asked = metadata::Describe::read(reader, version)?;
                cluster.brokers().nodes().describe(writer, version, asked);
            }
            _ => return Err(Refused::Close),
        }
        Ok(())
    }

    /// A connection's partition readers, none open yet.
    fn cursors(self) -> Cursors<'c> {
        let rights = self.client.rights.clone();
        Cursors::new(self.shared.cluster, rights, self.shared.limits.fetch)
    }

    /// Answer a Fetch from the connection's cursors. Its records' bytes
    /// join `held`.
    async fn fetch<'a>(
        self,
        asked: &fetch::Request<'a>,
        held: &mut SemaphorePermit<'c>,
    ) -> Vec<(&'a str, Vec<fetch::Fetched>)> {
        let open = self.cursors.take();
        let mut open = open.unwrap_or_else(|| self.cursors());
        let fetched = open.fetch(asked, self.shared.buffered, held).await;
        self.cursors.set(Some(open));
        fetched
    }
}
