# Changelog

## [Unreleased]

### Breaking

- `ozzy::admin::Unanswered`, `ozzy_proto::admin::Request`, `ozzy_proto::admin::Reply`,
  and `ozzy_telemetry::Event` have a new variant for the protocol version. Stores and
  messages stay as they are.

### Added

- The protocol version is now a number of its own, apart from the release. Brokers,
  clients, gateways, and consoles of one protocol version work together, so brokers
  can be upgraded one at a time while clients write and read. 0.18.0 and this release
  have protocol version 1. See "Upgrade" in `GETTING_STARTED.md`.
- Programs of different protocol versions say so. A broker logs which version it
  refuses and counts it as `version_refusal`, and `ozzy-tui` and `ozzy-admin status`
  show that as a problem. A client whose brokers all speak another version ends with
  an error that names both, where it waited until a timeout or failed with an
  unrelated error.
- `--version` of `ozzy`, `ozzy-tui`, `ozzy-admin`, and `ozzy-kafka` prints the release
  and the protocol version. `ozzy-tui` and `ozzy-admin status` show the release of
  each broker, and `ozzy::admin::Admin::release` returns it.

### Changed

- Brokers need less CPU time while another broker is down. They try to link up with it
  ten times a second, where it was a hundred times. A new connection still does so at
  once.
- Topics with long delays release their records sooner and with less CPU time. The
  broker reads records that were scheduled together with one read, and up to 8 others
  at the same time, where it read them one after another once they no longer fit in
  memory. Records with many different delays could fall behind by seconds.
- Partitions that get a record every now and then no longer pay a second write and a
  disk sync for each. A partition notes how far its log is safely on disk once it was
  quiet for 500 ms, where it was 20 ms. Confirmations never depended on that note, but
  waited for the disk. With 10 partitions on a slow disk, the median record is
  confirmed in a quarter of the time.
- The leader of a partition asks a follower that does not answer what it lacks after
  50 ms, where it was 10 ms. On a slow disk or a busy broker, followers often take
  longer than that, and each question added to their load.
- Partitions with a retention limit no longer pause once per second to look for old
  records when there can be none. A pause lasts until all writes are on the disk, so it
  made some confirmations several times slower on a slow disk. Topics with delays or
  deduplication still take it.
- Three brokers no longer move leaders only because a disk is busy. A partition that
  confirms nothing keeps its leader for 4 s, where it was 1 s, as long as the leader
  answers and its disk completes work. Many partitions that wrote at once to a slow
  disk lost their leaders together, and the elections kept the disk busy. A leader
  that fell silent is still replaced after 1 s.
- A single broker no longer uses a whole CPU while records wait for the disk.
- Three brokers exchange a fifth fewer messages for a record of a partition that was
  idle before.
- One release of a topic with delays takes records that were scheduled at up to 1024
  different times, where it was 64, and reads at most 16 MiB for that. At high rates of
  records with many different delays, three brokers could not keep up before.

### Fixed

- A partition with a retention limit no longer stops taking records while the broker
  reads one of its old segments. That happened for each segment of a delayed topic
  that held no released record yet, and for the oldest segment after a restart.
- A reader whose checkpoint or filter names partitions that its topic got later no
  longer fails with "invalid topic reader configuration" right after its client
  started, when the first broker it reached does not have them yet. It asks the
  others too, also while it still connects to them.

## [0.18.0] - 2027-01-01

### Breaking

- Topic lookups, routing watches, and `GROUP_JOINED` have new fields. SDKs, brokers,
  consoles, and Kafka gateways must be of one version.
- `ozzy_proto::directory::TopicPage` has a new field `coordinators`, `Snapshot` and
  `Update` have `partitions`, and `ozzy_proto::group::Target` has `added`.
  `ozzy_config::RecordedTopic` has `first_partitions`.
- `ozzy_proto::data::Encoding` and the `encoding` of records in `ozzy_proto`,
  `ozzy_journal`, and `ozzy_journal_segment` are gone. Producers compress only whole
  batches, so no record had another than `Raw`.
- A reader's checkpoint may name fewer partitions than its topic has. It then goes
  on with the others from their first record, where it was refused before.

### Added

- A topic that was created at run time can get more partitions while brokers and
  clients run: with `ozzy-admin set-partitions`, `p` on the Topics screen of
  `ozzy-tui`, `Broker::add_partitions`, or a Kafka client's `CreatePartitions`.
  Open writers, readers, and consumer groups use the new partitions within moments
  and read them from their first record. A topic never has fewer partitions again,
  and keys go to other partitions from then on, so the records of one key from
  before and after are in no order.
- The Kafka gateway has transactions: producers with a `transactional.id`, and
  offsets committed with what was made of the records. They need the topic
  `kafka-transactions` in the deployment, which `ozzy quickstart` declares. Records
  reach their topics when the transaction is committed, so every reader sees only
  committed ones. A `*` pattern in a principal's rights does not cover that topic.
- `SharedTopicWriter::copy_parts` makes a record of several parts like `copy_record`
  one of a single part, in the writer's reused buffers.
- `BrokerLinks::routed_topics` names the topics whose routes take room.

### Changed

- Producers keep up to four APPENDs in flight per partition by default, where it was
  one. That capped a partition at one 64 KiB batch per confirmation, which was about
  180 MB/s on one machine and is less over a network. One Python thread now writes
  twice as many records of 1,000 bytes. Memory use stays the same, but a writer
  reserves more of its links' budget: an `AppendLinkLimits` sized by hand, without
  `link_reservation`, can be too small now.
- Producers take less CPU under load. A record that joins a partial batch no longer
  wakes the SDK thread, which can send that batch only once it is full or an earlier
  one is confirmed.
- Records of several parts are copied once on their way, into reused buffers, and no
  longer twice with an allocation for each part. With both changes, one Kafka gateway
  thread writes a third more records of 100 bytes per second, and a fifth more of
  1,000 bytes. `RecordInput::multipart` copies the parts at once, not at admission.
- Python and Java producers put up to 1,024 records and 2,048 parts into one batch
  by default, where it was 64 and 256. Python writes records of 100 bytes nearly three
  times as fast. Memory use and the latency of single records stay the same.

### Fixed

- Python: a consumer that is closed, or that failed before, raises `ClosedError`
  when it is read, as producers and clients do. It raised `OzzyError`, its base.
- A Kafka gateway no longer stores a batch of an idempotent producer behind one
  that it refused, until the refused one comes again. librdkafka takes a later
  batch that was stored as proof that those before it were, and reported records
  as delivered that were lost.
- A Kafka client that asks for a partition that its topic just got, or that a new
  topic of the same name has, no longer gets `UNKNOWN_TOPIC_OR_PARTITION` once.
- A Kafka gateway with several threads frees the room of every deleted topic for
  new ones. A thread only freed that of topics it had looked up itself, and
  otherwise answered `INVALID_TOPIC_EXCEPTION` for a new topic.
- A record no longer reaches a reader up to two seconds late because another
  reader of the same partition opened or closed in the same client or Kafka
  gateway when it was written.
- Records no longer reach a reader up to two seconds late because the brokers
  published them in a frame with more records or bytes than the reader's client
  takes at a time. The reader dropped such a frame without a word and noticed only
  once nothing more came. It fetches the records at once now. A frame far above the
  client's limits even closed its connection for published records, which delayed
  those of all partitions of that broker.
- A reader that missed published records no longer waits 100 ms before it fetches
  them if it has just gone back to live delivery and the next ones came at once.
- Records that came at the end of a segment no longer take 50 ms longer when the
  broker has just deleted an old segment. It refused them until the next segment
  was ready, and the client sent them again after a pause. They wait for the
  segment now.
- A client that reads many partitions on threads of their own no longer falls
  behind on small batches. It woke a reader for each published batch, and once its
  processor was busy, records queued up in front of it. With 100 topics, 100 Java
  consumers, and 60,000 records per second, the median delivery took 147 ms and
  takes 3 ms now.
- One client can have a consumer and a producer for each of many topics. Above 256
  topics it was refused, because room was asked for every one of them to use
  every topic. The error for client limits now says what they must be.
- A client with hundreds of readers on threads of their own no longer wakes all of
  them each time one of them changes to live delivery. With 500 topics, 500 Java
  consumers, and 30,000 records per second, the median delivery took 3 s and takes
  5 ms now.
- A broker gives the disk space of small segments back once it has packed them into
  one. A reader of the old file could keep up to four of them allocated for each
  partition until later reads replaced them.
- Canceling `BrokerLinks::shutdown` no longer leaves the links of further SDK
  threads open until the last clone is dropped.
- `ozzy::admin::Admin` keeps to 64 waiting requests also while it connects.
- A record with an unknown or unfit encoding is reported as such, and no longer as
  one without parts.

### Removed

- `ozzy_journal::operation::pack_validated_wire_append_payload` and
  `ozzy_replication::wire::PUBLICATION_BYTES`, which nothing used.

## [0.17.1] - 2026-12-31

### Changed

- A broker with many clients takes less memory: with 1,000 of them 560 MB
  instead of 1,190 MB. A connection takes room for what it has queued.
- Receiving no longer slows down with the number of connections that are open
  and send nothing.

## [0.17.0] - 2026-12-31

### Breaking

- With `mode = "three"` every broker needs one more endpoint, `broker_peer`. Only
  the other brokers connect to it, and they no longer use `peer` and `data_peer`.
  `ozzy_config::Endpoints` and `Topology` have new fields for it.
- Brokers do not open data that 0.16.2 or an earlier version wrote. They refuse it
  with `unsupported disk format version 3` and change nothing.
- The re-exported `Context` and `Endpoint` come from the omq-tokio 0.46
  release instead of 0.42.
- `BrokerAddress` has a new `reader_endpoint` field. Set it to `None` to
  keep reading from the endpoint topic metadata names.
- `ValidatedDeployment::partition_for_key` is gone. `TopicMetadata::keyed_partition`
  is the one keyed partition choice.
- `ozzy_config::HostResources` has a new `open_files` field.
- `ozzy_config::Broker` has a new `public_key` field and `Deployment` a new
  `admins` field. Leave them unset for a deployment that trusts its network.
- `BrokerAddress` has a new `public_key` field and `BrokerLinksConfig` a new
  `key` field. Set both to `None` for brokers without keys.
  `client::Config::new` also takes a `client::Target` with a key in place of
  the brokers. `BrokerLinkError::Key` is new.
- The `GROUP_ASSIGN` command has a new field. Consumer groups need an SDK and
  brokers that both have it.
- `CreateError::Invalid` holds a `String`. For a topic it says which value is
  wrong and what is allowed.
- `ozzy_proto::admin::Reply::Error` is `Reply::Refused` and holds a `Refusal`: a
  kind to act on and a message for people. `NOT_ALLOWED` is gone.
- `ozzy_proto::directory::TopicPage` has a new field, `max_delay_millis`. Clients
  and brokers must be of one version.
- `ozzy_proto::admin::PartitionState` has a new value, `CatchingUp`, and none
  converts to a number any more. Consoles and brokers must be of one version.
- Java: a refused argument throws `IllegalArgumentException`, and an operation
  on a closed handle that the native layer finds throws `ClosedException`. Both
  were a plain `OzzyException` before.
- The `lz4-storage` feature is gone, and so are `BodyEncoding` and the segment
  codecs behind it. No broker ever wrote them: producers compress their batches,
  and the journal stores those as they come.
- `ozzy_proto::reader::Source` is a struct, the partition log a reader reads.
  `Subscribe` holds one in place of a `Target`. `Topic`, `Appended`, and the
  opcodes without a message are gone.
- `ozzy_proto::append::encode_append` writes only the metadata of an APPEND and
  takes the encoding of its payload. `validate_append` replaces the other
  decoders.
- `ozzy_broker` no longer exports its front end (`Frontend`, `FrontendPlan`,
  `FrontendContext`, and their parts) or `StartedPartition`. Embed a `Broker`.
- `TopicReaderError::Response` replaces `ReaderError`, whose other variants never
  occurred.
- `ozzy_runtime::topic_metadata::RouteCache` is gone. `BrokerLinkError::Routing`
  holds a `RouteHintError`.
- The brokers of a deployment must all be of one version. Two of the messages
  between them have a new layout.
- `inflight_appends` (`inflightAppends` in Java) is at most 64. Brokers keep the
  results of a producer's last 64 APPENDs to a partition for its retries.
- `ozzy_runtime::replicated::ClientConfig` and `ClientAccess` are gone. No client
  used them.
- The profile counters `compact_receipt` and `full_receipt` are one,
  `replica_receipt`.
- `ozzy_journal_segment`'s index API follows the new rows (below).
  `BatchIndexEntry` has a new field, `message_ids`, and `MessageRow`,
  `max_message_entries`, and the errors about message rows are gone.
  `SeekQuery` holds only bounds: `JournalIndexSnapshot` and
  `PreparedOperationRecords` have `find_id` and `find_time` in place of `seek`
  and `observe_seek`. `ozzy_core::reader::seek::Selection` is the function
  `resolve`.
- `ozzy_config::Device` has a new field, `check`. `ozzy_proto::admin::PartitionLog`
  has `damaged_segments`, and `PartitionStatus` no longer `validation_cycles`.
- `ReplicaActor::with_storage_validation`, `StorageValidation` and what belongs to
  them are gone. No setting ever turned them on. `ReplicaJournal::check_storage`
  replaces them.
- `RECORDS` and `RECORDS_PUB` have a new payload codec, 3, for several batches.
  Readers and brokers must be of one version. `ozzy_proto::reader::Delivery`
  holds a `DeliveryEncoding`.
- `ozzy_proto::directory::BrokerEndpoint` has no `follower_pub` any more, and
  topic pages do not carry it. No client used it.

### Added

- Brokers can read what they stored again from time to time, to find what a
  device damaged while the other brokers can still repair it. Turn it on with
  `[brokers.NAME.devices.DEVICE.check]`. It reads each segment once a week and at
  most 16 MiB a second, unless `interval_secs` and `bytes_per_second` say
  otherwise. The log, `ozzy-tui`, `ozzy-admin status`, and the metric
  `ozzy_partition_damaged_segments` tell which partitions have damaged segments.
- Topics can be created and deleted while the brokers run. Declare the
  room in `[runtime_topics]` (`max_topics`, `max_partitions`, sizes); an
  embedder calls `Broker::create_topic` and `Broker::delete_topic`, and
  the admin endpoint takes the same requests. A created topic lives on
  every broker and serves writers, readers, and consumer groups as a
  configured topic does. The brokers order creation and deletion through
  an internal topic, `__catalog`; a broker that was down applies what it
  missed when it returns. Configured topics stay and cannot be deleted.
- The retention of a created topic can change while the brokers run, with
  `ozzy-admin set-retention`, `e` in `ozzy-tui`, or `Broker::set_retention`.
  Every copy follows within moments, also one that was down.
- `ozzy-tui` has a Topics screen: every topic with its partitions, traffic,
  size, state, and policies. `n` creates a topic from a form, `d` deletes a
  created one. The other screens list the partitions of created topics.
- `ozzy-tui --config FILE` shows every broker of a deployment at once. It
  starts with what is wrong: brokers and links that are down, partitions
  without a leader or far behind, failing disks, clocks that disagree, groups
  that fall behind or lost records. Every table can be filtered with `/` and
  sorted with `s` or a click on a title. `?` lists the keys.
- A broker that gets SIGTERM or Ctrl-C hands its partitions to the other brokers
  before it stops, for up to five seconds. Clients go on within moments, and no
  longer wait seconds for an election. Embedders call `Broker::leave`.
- Leaders spread evenly again by themselves. A minute after a broker is back, the
  others hand it the partitions it led when they were new. After an `expand` the
  new brokers get their share the same way.
- An operator can choose which broker leads a partition. `ozzy-admin
  move-leader` moves one, `drain` moves all off a broker before it is stopped,
  and `balance` spreads them evenly again. `m` and `M` do so in `ozzy-tui`.
  Writes wait only until the new leader has caught up and serves.
- `ozzy replace` makes one of three brokers ready to serve after it lost a disk,
  all disks, or its host. It takes what it lost from the other two, created
  topics too, and votes on nothing before it has it. A lost disk that comes back
  later is refused. `ozzy-tui` and `ozzy-admin status` show how far it is.
  Embedders have `replace_broker` and `Broker::replaced`.
- `ozzy serve` writes what it logs to stderr, with the time, level, and thread:
  failed disks, damaged stores, refused clients, changes an administrator made,
  and new, when the link to another broker comes up or goes down and when the
  broker took over or gave up leading partitions. Until now only
  `ozzy-tui` showed the last 64 messages, while the broker ran. Messages about a
  partition name it, such as `orders/3`. Embedders have
  `ozzy_telemetry::wait_for_log`.
- A broker says whom it refuses: it logs the public key of a client that no
  principal, admin, or broker has, and where it came from. `ozzy-tui` and
  `ozzy-admin status` show it as a problem. The client only times out.
- Brokers count how long disk reads, writes, and syncs take, and how long
  appends take to confirm. `ozzy-tui` and `ozzy-admin status` show the averages.
  Disk operations that take over 100 ms are a problem.
- Event counters tell why copies of partitions suspected their leader:
  `suspected_silent_leader`, `suspected_silent_followers`,
  `suspected_stalled_storage`, `suspected_not_durable`, and
  `suspected_not_committed`.
- `ozzy-admin metrics` prints what every broker says as metrics for Prometheus:
  brokers, links, devices, partitions, consumer groups, event counters, and how
  many problems there are. `--listen ADDRESS` serves them over HTTP.
- `ozzy-tui` and `ozzy-admin devices` show the free space of every broker's
  storage devices. A device that is nearly full is a problem, and so is one with
  less room than the retention of its topics may take.
- `ozzy-tui` has a Clients screen, and `ozzy-admin clients` the same list:
  every connected client with the principal whose key it holds, its address,
  how long it has been connected, and the consumer groups it is in.
- `nack::code::meaning` says what a refusal code means, and so does the
  message of `BrokerLinkError::Rejected`.
- `ozzy-tui` and `ozzy-admin read` show the records of a partition: the newest,
  or those from an offset or a time on. Enter opens them from the Partitions
  screen, and from a group's cursor the record the group has to do next.
- A consumer group without members can go on from somewhere else: the earliest
  records, the end, an offset, or a time. Use `ozzy-admin reset-group`, `e` on
  the Groups screen of `ozzy-tui`, or `BrokerLinks::reset_group`.
- Brokers take a second set of client endpoints,
  `[brokers.NAME.endpoints.local]` (`peer`, `data_peer`, `reader_pub`), for
  clients on the broker's host. They use `ipc://` and share the sockets of
  the main endpoints. `BrokerAddress::reader_endpoint` names the reader
  endpoint such a client uses instead of the one topic metadata advertises.
- `ozzy` feature `deployment`: `deployment::Deployment` reads the
  deployment TOML and the shared identity file into broker addresses, with
  the local endpoints of the broker a client runs beside.
  `deployment::broker_address` does it for one broker without the identity
  file.
- `ozzy::client::Config` sizes a client's link reservations from a few
  bounds. It moved from `ozzy_bindings`, which re-exports it.
- `ozzy::nack` names the codes and retry classes of
  `BrokerLinkError::Rejected`.
- `ozzy::admin::Admin` is a client of a broker's admin endpoint. Requests
  from any number of tasks share its socket, each with its own deadline.
  `ozzy-ui` and the Kafka gateway use it.
- `ozzy::admin` can list, set, and remove principals: a client's public
  keys and its rights per topic. `Admin::connect` takes an
  `Address`, which holds the secret key of an admin in a deployment with keys.
  A reset removes them all, also what a damaged catalog holds of them.
- Brokers and clients authenticate with keys, and encrypt all traffic. Give
  every broker a `public_key` in the deployment and start it with `serve
  --key FILE` in place of `--trusted-transport`. A client sets
  `BrokerLinksConfig::key` and gets the rights of its key. The `admin`
  endpoint of such a broker may use `tcp://`.
- `ozzy-tui` and `ozzy-kafka` take `--key FILE` for brokers with keys. In Java,
  use `ClientConfig.withKeyFile` and the `publicKey` of `BrokerAddress`; in
  Python, `ClientConfig(key_file=...)` and `BrokerAddress(public_key=...)`.
- `ozzy-admin` (crate `ozzy-ui`) lists and changes topics, consumer groups, and
  principals from the command line. `status` says what is wrong and exits with
  1 for warnings and 2 when something is critical. `--json` prints JSON.
- `ozzy-tui` has a Principals screen, on which an admin gives clients keys and
  rights.
- A principal can have a password in place of keys, and patterns of the
  consumer groups it may use, for the users of a Kafka gateway. A gateway's own
  principal may be allowed to list the principals. `ozzy::admin::Password`
  derives what brokers keep of a password, with the feature `passwords`.
- `ozzy-kafka` signs Kafka clients in over TLS with SASL (SCRAM-SHA-256,
  SCRAM-SHA-512, PLAIN) and gives each user its own rights on topics and
  consumer groups. Start it with `--tls-cert FILE --tls-key FILE` in place of
  `--trusted-transport`.
- Kafka clients can change the retention of topics created at run time, with
  `AlterConfigs` and `IncrementalAlterConfigs`.
- `ozzy::deployment::Deployment::target` gives the brokers of a deployment
  with the client's key, and `deployment::admin_address` a broker's admin
  endpoint.
- `ozzy keygen --out FILE` creates a secret key in a file that only its
  owner may read, and prints the public key. `ozzy::SecretKey` reads such a
  file.
- `TopicReader::subscribed` waits until the brokers accepted each
  partition's subscription. `TopicReader::position` then gives the offset
  the reader started at and the confirmed end it knows of. Records that
  arrive meanwhile stay for `next`.
- Deployment keys `kafka` and `kafka_advertised` in
  `[brokers.NAME.endpoints]` for the Kafka gateway beside each broker.
- `ozzy expand` turns a stopped single broker into the first of three. It
  keeps the broker's stores, offsets, message IDs, deduplication, consumer
  groups, and delayed records. Name the broker in `cluster.expanded_from`
  of the three-broker configuration; the two new brokers format nonvoting
  copies that take its history when they serve. Writes wait until one new
  broker holds it, then confirm by disk quorum. Principals and
  topics created at run time stay.
- `BrokerLinks::forget_topic` drops a deleted topic's cached routes on
  the links and every writer lane and gives back its room in
  `maximum_partitions` and `routing_bytes`. Without it a long-running
  client that routes topics created and deleted at run time runs out of
  route room.
- `ozzy::admin::Admin` has calls with typed results: `topics`, `create_topic`,
  `delete_topic`, `delete_current_topic`, and `principals`.
- `ozzy quickstart DIR --three` runs three brokers on loopback, each in a
  process of its own. One that is killed starts again after 15 s.
- `ozzy quickstart` gives its brokers a Kafka address and the topic
  `kafka-groups`, and prints the command that serves Kafka clients there.

### Changed

- A leader change takes as long with full segments as with empty ones. Each
  broker read its current segment again, up to three times, before the partition
  went on: 0.75 s with 200 MiB in it, now 0.06 s.
- A broker that crashed is replaced sooner. The others notice that its
  connections closed and wait 0.25 s for it to come back, not 1 s. A host that
  loses its power or its network still takes 1 s to notice.
- Many partitions elect their leaders in about half the time: 4.5 s instead of
  8.2 s when three brokers start with 1,000 partitions, and 0.5 s instead of 1 s
  when one of them crashes. `progress_jobs` is 256 unless set, not 8, so that
  partitions write their metadata side by side. A client's writer looks at the
  leader of its own partition only, no longer at each change of the topic.
- A partition writes its metadata with 5 file operations, not about 20, and once less
  when it gets a leader and nothing was left to confirm. On a disk that takes 9 ms
  for a sync, three brokers have a new topic with 40 partitions ready in 17 s
  instead of 21 s, and start again with it in 6 s instead of 8.5 s.
- A consumer group starts to read after about 0.1 s, not 1 s. Partitions that move
  to a member that joins stand still for about 0.2 s, not up to 1 s. A member that
  waits for its partitions asks again soon and not with its next heartbeat.
- Clients wait less after a leader change. A broker that led a partition for the
  first time since it started refused its clients for a moment, after it had
  told them that it leads. Readers then lost 100 ms and writers 50 ms.
- Each of three brokers has a thread more, which serves the other brokers. One
  thread did that and served all clients, and was the first to have no time left
  when hundreds of clients were connected. `topology.broker_dispatcher` pins the
  new one to a CPU.
- Small compressed batches stay compressed when several share a message to a
  reader. The broker unpacked them before. Readers that catch up need 28% to
  45% less traffic with batches of a few records.
- Readers keep up when many producers each send small batches to many partitions.
  They fell behind for good from about 100,000 records per second: a broker had
  two live messages of a shard on their way at a time, sent each small batch by
  itself, and read what readers had missed one batch at a time. It needs up to
  half the CPU for such traffic.
- Segment indexes hold the lowest and highest message ID of each batch, no longer
  a row for each record. A broker writes 20 bytes less per record and needs less
  CPU: about a fifth less for small records on a single broker. Batches of IDs
  that do not ascend, such as random UUIDs, get a filter of 1.5 bytes per record.
- `ReaderStart::RecordId` reads the few batches that may hold the ID. Writes and
  other readers go on meanwhile. The search goes on when the client's request
  times out, and ends when the reader closes.
- A broker holds many more partitions. An idle one takes about 100 KB of memory
  instead of 1.7 MB, so one broker serves 10,000 of them with 1 GB. Buffers for
  requests and readers come with their first use.
- A thousand clients on three brokers no longer cost partitions their leaders. When
  all of them connected at once, votes waited behind the clients, and a broker
  could lose all it led. With 1,000 clients that wrote and read 40,000 records per
  second, 99 of 100 confirmations took up to 15 ms, and up to 260 ms before.
- A broker takes 1,024 clients unless `limits.max_clients` says otherwise. It was
  128.
- A broker needs less CPU for partitions with many producers. It copied all it knew
  of them for each group of appends.
- A broker with thousands of busy partitions needs far less for them. With 10,000
  partitions that got one record per second each, it took 23 GB of memory and
  eight cores, and now 3 GB and three cores. Each batch in an active segment adds
  about 300 bytes. Records reached readers within 8 ms in 99 of 100 cases, and
  before within 260 ms.
- A reader that catches up on small batches needs less than half the disk reads. A
  broker loaded up to 1,024 records for a reply that carried a few.
- A broker with hundreds of clients that each send few records at a time answers
  sooner. It spent 40% of its time on looking up which clients are connected.
- An empty partition of a configured topic takes one segment on disk instead of
  two. The next one is allocated once the first is a quarter full, as created
  topics already did.
- Only `q` quits `ozzy-tui`. Esc closes what is open, and no longer the console
  when it is pressed once too often.
- A partition with many delayed records holds up writes less when it rolls a
  segment.
- `GroupReader::close` no longer waits up to `GroupReaderConfig::drain` for
  records that were delivered but not acknowledged. Its partitions move to
  other members at once, as soon as submitted acknowledgments confirm.
- `BrokerLinkError` says which records there are when a group is to start
  outside of them. `Offset` implements `Display`, and SDK errors print plain
  numbers.
- A broker refuses a reader ACK for an unknown or replaced subscription
  with NACK code 15, as `doc/PROTOCOL.md` names it, instead of 12. An ACK
  past the records the subscription delivered gets code 7 instead of 15.
- Partitions elect a new leader about 100 ms sooner. A broker held a vote back
  until its next retransmission when the log it names was not pinned yet.
- A restarted broker takes part in its partitions at once. Each replicated copy
  used to ask both others first whether it had fallen behind what they retired,
  and waited up to 500 ms for the answers. It learns that from the leader now.
- A copy that falls behind the retained history catches up without giving up its
  vote. It takes the checkpoint and the log of its leader, and keeps its own log
  until it has all of them. It used to give up its vote and recover from both
  other brokers. With one of those down, the partition stopped until that one was
  back. When the disk has no room for the second log, or the broker no memory for
  the checkpoint, the copy says so once in the log and tries again. The disk needs
  room for the partition's largest log, two segments, 72 MiB, and 96 bytes for
  each deduplication entry. The copy frees nothing by itself.
  `GETTING_STARTED.md` says what to do if no space can be added. A copy that
  was elected to lead hands over to the one whose history it needs, and then
  does the same. `ozzy-tui` shows a copy that catches up. One that has to
  wait is a problem, there and in `ozzy-admin status`.
- A broker with long logs starts in less than half the time. It built the index of
  each finished segment again, unpacked every batch to restore its state, and
  read ahead less than a fast disk needs.
- A client uses far less memory and CPU time for each partition it reads: 100
  readers of 64 partitions each took 0.34 GB instead of 3.0 GB, and less than
  half the CPU time.
- Readers of partitions with rare records take them from the published stream
  alone if they come at most 2 s apart. Before, each record more than 0.1 s
  after the last one went to every reader twice. With 990 readers of 64
  partitions and 300 records/s, brokers use a quarter of the CPU time and
  confirm in 12 ms instead of 72 ms. A lost last record shows after 2 s of
  silence, or at once if the reader itself had no room for it.
- Confirmations no longer wait until a record is on its way to every reader.
  With 500 readers the median falls from 1.2 to 0.7 ms, and from 4.2 to 1.6 ms
  if records are rare.
- Many consumers that read old records of the same partitions get them faster and
  more evenly. A broker looked at every waiting consumer whenever it could send
  to one. With 100 consumers of 64 partitions it now sends 1.7 times as
  many records, and with 300 twice as many. The slowest of the 100 had got a few
  thousand records after 8 s, and now gets over 40,000.
- A record no longer makes a reader look at each of its partitions. 500 readers
  of 64 partitions take a third less CPU time.

### Fixed

- A consumer that lost its connection no longer misses the last record of a quiet
  partition until the next one arrives. The record could go down with the
  connection, and neither side noticed.
- A client that connects again with smaller message limits no longer stops the
  broker. A reply for its old connection that was larger than that counted as a
  fault of the broker.
- `ozzy check` refuses a deployment of three brokers without `follower_pub`. Only
  the start of a broker did.
- Consumers no longer miss the live records of a broker while it gives many
  partitions to another one. The broker took topics that moved away a moment ago
  for topics that the client refused to cancel, and closed the connection. With
  1,000 partitions, the longest delay from send to delivery falls from 1.3 s to
  0.3 s.
- Consumers that catch up over a busy connection read about twice as fast, with
  half the broker's CPU time. A partition whose records took longer than 100 ms
  counted as silent. The consumer then subscribed again, and the broker read the
  same records from storage a second time.
- A broker that stops normally no longer reports `producer shard queue
  unavailable` when another broker still published to it.
- Clients that stop taking replies no longer hold up the others. Once about
  16 consumers that read older records were stopped or cut off, a shard sent
  nothing to any client: with 20 of them, producers waited 27 s for a
  confirmation. Now 100 of them make no difference, and the median stays at 0.9 ms.
- A consumer that stops taking records no longer delays the other live consumers.
  With one of them stopped, the 99th percentile of delivery to 20 others was
  1.9 s. Now it is 3 ms, as without it.
- Clients and brokers notice within about 20 s that the other end is gone without
  closing its connections, as after a power loss or a network cut. Such clients
  kept their places in `max_clients`. Consumers of a broker that came back after
  a power loss did not get the new records of some partitions.
- Many readers that start together get every record, and in time. When a
  partition had no room for a request, nothing told the broker to look at it
  again, and all later requests to that shard waited too. With 300 readers of
  64 partitions, confirmations took up to 10 s, and in most runs no reader got the
  last record of some partitions. Now the longest confirmation takes 0.1 s.
- A reader of many partitions no longer leaves a record it has received waiting
  until something else happens. With 100 readers of 64 partitions and 300 records/s,
  the median time from send to delivery falls from 3.8 ms to 1.8 ms. With
  20 records/s, the longest falls from 260 ms to 27 ms.
- When more than 32 APPENDs wait in one partition, as when many producers send at
  the same moment, none is confirmed late any more. A confirmation could wait
  for up to 100 ms for the partition's next event.
- A partition no longer stops to read its whole active segment after about
  2,000 producers opened. With 1,000 clients that came and went, all partitions
  did so at once. On a single broker at 10,000 records/s, the 99th percentile
  of confirmations was then 320 ms, now 1.3 ms. With three brokers,
  confirmations had waited for several seconds.
- Readers of a partition no longer stop until its next record comes. All of them
  could, when one of them caught up while the partition's journal was busy. It was
  seen with 50 readers of the same partitions.
- A client that reads many partitions slower than a broker sends no longer keeps
  the broker's shards at 100% CPU.
- Opening readers of thousands of partitions no longer fails with `SDK broker
  request timed out` because the application does not read another reader at the
  time.
- A broker starts with every `max_clients` that the configuration allows. With
  more than about 440 it said `invalid native partition intake configuration`.
- A broker with eight or more shards on one storage controller starts with the
  default `workers` settings. It said `APPEND framing and backend staging exceed the
  device or segment budget`, or that the controller must reserve jobs for every
  shard. `queued_jobs`, `queued_bytes`, and `progress_jobs` grow with the shards.
- A client can use as many partitions as its limits say. The SDK and the Kafka
  gateway stopped at about 2,040 with `invalid SDK broker link configuration`. A
  topic beyond the limit is refused with both numbers. A client that uses few
  partitions of large topics can say so with
  `client::Config::with_partitions_of_topics`.
- A client that reads thousands of partitions no longer asks the brokers without
  pause who leads them. It asked for each partition every 100 ms, and could fall
  behind for good when a broker had much to do.
- The warning `index staging stopped` names the reason when records arrive faster
  than their index rows are written. It said one operation was too large.
- A Kafka client cannot create the topic `kafka-groups`, in which the gateways
  keep consumer groups.
- `Reclaimed` in the TUI and `reclaimed_bytes` in a partition's status show the
  file bytes that cleanup removed since the partition opened. They were always 0.
- A broker with more than 4,096 configured partitions on one storage controller
  did not start and said `operation would block`. The lock file that each
  partition keeps open no longer counts against `open_handles`. The start check
  of the process's open file limit counts them.
- A group reader no longer stops, or stops reading some partitions, when brokers
  answer slowly. A request that ran out of time before it was sent looked like a
  closed connection, which is not retried.
- A group reader that takes a partition back while its old subscription still
  closes waits for that. It failed with `Configuration`.
- A consumer that accepts too little metadata for a group plan of its topic no
  longer stops the broker. A plan takes 45 bytes per partition, and the broker
  refuses to let such a consumer join. The `ozzy` SDK accepts enough for every
  topic.
- A broker that stops because of a failed partition says so. With thousands of
  partitions it said `producer shard queue unavailable: Closed`.
- A topic with too many partitions for consumer groups is refused, with the most
  it may have: 1,024, or fewer with small appends. Before, `format` made such a
  topic and `serve` did not start. One created on running brokers was
  never served, and kept the brokers from starting again.
- Writers take memory for the batches they send. Each took up to 16 MiB for a
  partition with its first batch, however small. A Kafka gateway that served 200
  partitions held 2.9 GB, and now 650 MB.
- A broker that leads many busy partitions no longer stops confirming records. It
  keeps the latest batches of each partition in memory for a copy that lacks
  some. With small records and more than about 20 busy partitions on a shard,
  these took every buffer, and no partition of the shard took records for 30 s
  or longer. That happened with a topic of 200 busy partitions, or when one broker
  led all partitions after the two others had been restarted.
- A Kafka consumer closes about 500 ms sooner. The Fetch it sends then names no
  partition, and the gateway waited for records all the same.
- A Kafka gateway writes to new topics for as long as it runs. It kept the writer
  of a topic that was deleted through another gateway. Once the writers of such
  topics had used up its room, producers of every new topic timed out, until
  the gateway was started again.
- A reader that nobody reads no longer holds up the other readers of the same
  client. Once its queue was full, no reader got records from that broker, for
  up to a minute. Kafka consumer groups met this when their coordinator moved:
  consumers got nothing, and `commitSync` timed out.
- A broker that is told to stop while it still opens its created topics now
  stops. It could hang until it was killed.
- Creating a topic no longer hangs on a broker with more than four shards on one
  storage controller. With the default `progress_jobs` they had one job each,
  and need two.
- Many consumer groups no longer hold up the writes of a partition. Every
  acknowledgement and every assignment waited until the disk had finished all
  earlier writes. With 50 groups starting at once on an old topic, records took up
  to 25 s to confirm; now they take under 0.4 s.
- Consumer groups catch up faster on topics with small records. The broker read
  every record on its own from the disk, and the header of its file with it. After
  a restart 60 groups caused 10,000 reads per second and fell behind; now a
  read takes up to 64 KiB of neighbouring records.
- A broker no longer stops with `native proposal result does not match its request`
  when many consumer groups acknowledge records while its buffer memory is used
  up, for example when 40 groups start to read an old topic at once.
- A broker that has `limits.max_clients` clients says so again: in its log, in
  `ozzy-tui` and `ozzy-admin status`, and in the metrics. It turned more clients
  away without a word, and they only saw that nobody answered.
- A broker with many partitions no longer stops because it has too many files
  open. Services and shells start with a limit of 1024, which about 180 partitions
  use up; one client more then stopped the whole broker. It raises the limit as
  far as the system allows, and does not start if that is not enough for its
  `open_handles` and `max_clients`. `ozzy-kafka` raises its limit too: it took no
  more than about 1000 connections.
- `ozzy-admin set-principal --public-key` takes keys that start with `-`, as one
  in 85 does.
- `cargo run -p ozzy-ui`, as `ozzy quickstart` prints it, starts the console.
- `ozzy-tui` no longer shows the last rates of a broker that is gone as if they
  went on.
- A broker with several devices no longer looks for created topics and embedder
  logs on the wrong device after its shards changed. The topics then never
  served again. Every device needs a shard now.
- A broker with more created topics or embedder logs than its configuration has
  room for says so when it refuses to start. Without `[runtime_topics]` or
  `[logs]` it started, and they were gone for clients.
- Partitions no longer stand still while three brokers restart one after the
  other with other shards or a larger `max_append_bytes`. A restarted broker could
  not catch up with one that still had the old configuration.
- A broker that starts with a lower `max_append_bytes` or `append_slots` than
  before no longer drops the last confirmed records of a partition when they are
  above the new limit. It refuses to start and names the limit.
- A small `max_append_bytes`, on any topic, no longer leaves room only for tiny
  records: with 64 KiB, records of 1 KiB were refused, and those from before could
  not be read. At least half of an append is for payload now.
- A broker with a lower `segment_bytes` than its log was written with says so when
  it refuses to start, and no longer suggests that files are damaged.
- One record with a due time the topic does not allow no longer ends the
  partition's writer, and with it every later record of the producer. Its send
  fails with `WriterError::DueTime` and the writer goes on. The same holds for a
  record larger than the brokers take, when a link was down as the writer opened.
- A copy that was away from a partition near its segment limit no longer stops
  its shard when the leader changes. It still has what the others retired and
  adds what it missed, which together can take more than 256 segments. A copy
  may now have up to 512 until it caught up. Leaders still stop at 256.
- A follower that takes records faster than it retires old segments no longer
  fills all of them. It could then neither write nor vote until a restart, and
  without its leader the partition stood still. It now retires old segments
  before it takes more.
- `ozzy recover --quarantine` on a nearly full disk no longer stops the broker
  for good. If the disk has no room for a second log beside the old one, the
  command says how much it needs and changes nothing. If the room runs out
  later, the copy waits for it, `ozzy-tui` and `ozzy-admin status` say so, and
  the broker serves everything else and also starts again. That holds for every
  copy that recovers.
- A broker starts again after a crash with its disk completely full, and brokers
  whose disks are all full still elect leaders, so that topics can be deleted.
  Each shard keeps a reserve file on its device for this, by default 8 MiB. It
  makes the file only while there is plenty of room.
- A copy that catches up on a nearly full disk no longer stops the broker when
  the last space goes to the indexes of its new log. It waits for room.
- A full disk no longer stops a broker's shard when a leader changes. The copy
  without room waits and tries again, the other two brokers go on, and it takes
  part again once there is room. If it should lead, it hands over to one that
  has the log. `ozzy-tui` and `ozzy-admin status` say that it waits for room.
- A full disk no longer stops a broker's shard when a partition frees old
  records or starts a new segment. It waits, says so in the log, and goes on once
  there is room. If a partition still has its spare segment, it uses that space
  to free old records.
- A broker that had no room for its copy of a new topic makes it once there is
  room. Until now that took a restart. `Broker::create_log` can be repeated after
  such a failure too.
- A topic can be deleted on a full disk, and a broker stops there without an
  error.
- `ozzy-admin` sends a change to a broker that answers. Before, one that hung but
  was still connected could take every command.
- A broker starts on a full disk if its partitions still have their spare
  segments.
- A leader that has no memory for a due release of delayed records keeps its
  partition. It took the wait for a stalled disk and gave the partition up. It
  can also stop cleanly meanwhile, where it hung before.
- A broker that lost its disks but kept its local identity could be provisioned
  again like a new one, and then voted without the records it had confirmed.
  `ozzy init-volumes` now makes new volume IDs each time for one of three
  brokers, so the others refuse to link such a broker until it is replaced with
  `ozzy replace`.
- A copy that comes back after a leader change always takes part again. If the
  leader had confirmed and removed more records meanwhile than its view started
  with, the copy waited for them until the next leader change. The partition ran
  on two copies, and nothing said so.
- A broker starts again after it was killed while it made a new copy of a
  replicated runtime log whose store was gone. It refused to start until
  somebody removed the half-made store.
- A broker no longer stops with `invalid frontend routing watch setup` when
  the other two elect a leader while one of its copies finishes a recovery.
  This could happen to a broker that joined through `ozzy expand`, and to any
  other that recovered a copy.
- A broker that stopped while one of its copies recovered starts again with
  `ozzy serve`, which goes on with the recovery. It refused to start until
  somebody ran `ozzy recover --resume`, also when nobody had ordered a recovery:
  a copy that fell behind the retained history began one by itself.
- A partition no longer stays with a leader that the other two brokers cannot
  reach. When such a leader had no unconfirmed records, it kept telling the
  others that it lives, and the partition served nobody until the network
  healed. It now gives way after two seconds, and one of the other two leads.
- A broker that does not start because a device is not mounted, or because the
  store of a partition is missing or damaged, says what to do about it.
- A write or read right after the creation of a topic no longer waits a whole
  request timeout. That happened when the client asked the partition's leader
  before the leader had created it. A broker now refuses a command for a
  partition it does not have, and the client asks again.
- `TopicReader::try_next` returns a record as soon as the reader has
  received it. It could return `None` with a received frame waiting, until
  the next `next` call.
- A coordinator partition now tracks at most 65,536 consumer groups at
  once. Joins under ever new group names grew its memory until their
  members timed out; such a join now waits (`CAPACITY`, retry after
  backoff).
- Brokers remove segments that retention retired from a delay topic's
  partition. Once the partition had released held records from segments
  whose place it did not keep, as after a restart, it kept every segment
  of that time on disk until its next view.
- When the SDK owner's control link failed, writers and readers waited
  for a route forever instead of failing. A malformed NACK now fails only
  its request rather than the whole owner.
- Producers over the writer inbox byte bound woke each other in a loop
  until capacity returned, spinning a CPU.
- With `pending_bytes` set, a send that raced a partition writer's exit
  returned its budget twice, and a failed partition writer kept the
  budget of its queued records. Either could stall sends to the other
  partitions of the handle.
- A partition writer that drained its record limit in one turn could
  sleep with records still queued until the next send woke it.
- A dropped clone of a topic writer kept its queue ring on each partition
  it sent nothing to. A writer cloned per task on keyed or
  `send_to_partition` traffic grew in memory without bound.
- Storage cleanup counts each removed segment file against its budget. A
  segment with several generations, as after a pack or a replaced
  history, made a full pass look complete, so old files stayed on disk.
- A failed segment index build removes its staging files instead of
  leaving them until the broker restarts.
- A partition that got a new leader while a copy wrote a checkpoint kept that
  file on the copy's disk until it retired records again.
- A partition no longer stops when the disk is so full that the removal of old
  files cannot be synchronized. Those files are what makes room again.
- Two brokers with intact stores elect a leader again after one of them was
  away for long. If the returning one had led before, it usually holds records
  that nobody confirmed, and the others may have removed the older records it
  shares with them. The partition then stayed without a leader, until the third
  broker came back or for good.
- A copy that restarts or comes back takes part again in these cases, where it
  stored and confirmed nothing until the next leader change and the partition
  ran on two copies: its leader stopped cleanly and leads again after a
  restart, before the copy had finished joining it; or its leader announced an
  older state than the copy still keeps.
- A request of another broker that a leader cannot answer no longer stops every
  partition of that shard. This happened when a peer asked for history of the
  leader from before its restart, also when the leader removed that history just
  then, or for more than one transfer may hold, when a damaged copy asked for
  records that never became part of the history, and when producers had filled
  the shard's memory while a copy recovered.
- A copy that recovers no longer fills the disk while one of the other two
  brokers is down. It created another whole segment file every ten seconds, and
  one more at each start of the broker, and kept them until it had recovered.
- A copy whose own disk is slow finishes its recovery. Any step that took the
  disk more than ten seconds made it start over, without end.
- A copy that recovers while producers have filled its shard's memory waits
  until there is room for the leader's checkpoint. It stopped every partition of
  that shard.
- A recovering copy no longer stops its shard when the leader restarts cleanly
  while the copy waits for the other broker.
- A copy that recovers a nearly full partition no longer fails when it packs
  what it received to stay below the segment limit.
- A copy can take the log of a leader that is nearly full. It used to write a log
  of many small records less densely, could need more segments than a partition
  may have, and then stopped every partition of its shard. When the log does not
  fit all the same, as with lower limits than those of its leader, the copy now
  says so in the log and tries again later.
- A copy that crashed while it took over a new leader's log could later find
  records of that attempt at the end of its log, and offer them in an election.
  Files of such an attempt are no longer reused.
- A follower of an idle partition that misses its leader's beats waits the whole
  timeout before it asks for a new leader. It could ask up to a second early.
- Idle partitions rest on brokers with more than 256 shards too. Such a broker
  sent no beats at all, so every partition kept its own heartbeats.
- A copy that takes over a long log no longer leaves files behind that stop it,
  again after every restart. That happened when it was killed while it received
  the log, and when the log was written in many small pieces.
- A leader that restarts repairs its followers again. When it had removed old
  records before, it could not check where the followers had begun to receive,
  and sent them nothing that they missed. One lost message then cost the
  partition its leader, or left a copy behind until the next leader change.
- A broker stops although a copy still waits for space on its disk. It used to
  wait for that space without end, on a full disk or for as long as a partition
  had no room for another segment.
- A partition elects a new leader although producers have filled a broker's
  memory. A broker that was reading old records for another one waited for memory
  first. Until it had some it took no part in an election, and did not stop.
- A leader without memory to read what a follower missed keeps its partition. It
  took the wait for a failing disk and gave the partition up.
- A leader removes old records later when producers have filled its shard's memory.
  It used to stop the shard with all of its partitions.
- A checkpoint that finds no room on a full disk leaves no files behind. They
  could stay until the broker's next start.
- A reader delivers a record it already received behind a duplicate. The record
  waited until the next one came, or for up to several seconds.

## [0.16.2] - 2026-12-13

### Fixed

- Java: after the thread that loaded the native library exited, the next
  new thread to call into it crashed the JVM (SIGSEGV in mimalloc 3.3.2,
  microsoft/mimalloc#1287). The library and the broker now allocate with
  mimalloc 2. In a local OMB run of 100 producers at maximum rate, this
  costs about 5% of throughput.

## [0.16.1] - 2026-12-13

### Changed

- The Python SDK copies a single `bytes` payload into the producer's reused
  64 KiB buffers, as the Java SDK does, instead of an allocation per record.

### Fixed

- A message from a peer whose routing identity is not a node ID stopped the
  broker's dispatcher. The broker now drops it.
- Java `PendingRecord.confirmedAsync`: a continuation that blocked kept
  later records of its partition from confirming until it returned, and
  could run on another thread that called `confirmedAsync`. The partition's
  next wait now starts first, and continuations run on the SDK's completion
  pool.
- Java: a failure while recording an admitted record could release it twice.
- The Linux AIO writer failed a segment write when `io_submit` lacked kernel
  resources (`EAGAIN`). It now holds the write until a completion returns
  some. Pool direct writes retry `EINTR`.
- A storage job could wait for another to finish although the direct writer
  had freed several execution slots at once; each freed slot now wakes a
  worker while jobs are queued.

## [0.16.0] - 2026-12-13

### Breaking

- `SharedTopicWriterConfig` has a new `pending_bytes` field, and
  `ozzy_bindings::Batching` a new `pending_bytes` field.
- Java `ClientConfig.Batching` has a new `pendingBytes` component. The
  two-argument constructor remains and bounds each partition only.

### Added

- `SharedTopicWriterConfig::pending_bytes` and Java
  `ClientConfig.Batching.pendingBytes` bound each producer's admitted,
  unconfirmed bytes across all its partitions. `send` waits beyond the bound.
  Without it, a saturated SDK owner queued records per partition, so latency
  grew with the partition count.
- `SharedTopicWriter::copy_record` copies a record into one of the producer
  handle's reused 64 KiB buffers instead of an allocation of its own. A
  handle keeps at most its pending bytes of buffers, 4 MiB without a bound.

### Changed

- Topic and group readers return up to 64 records in a row from one
  partition before they visit the next, instead of one record per partition
  in turn. Per-partition order is unchanged. Consumer CPU per record fell
  about 40% at 288 partitions.
- After one batch target of keyless bytes, a producer moves to a random
  other partition instead of the next one. Producers that moved in step kept
  fixed offsets, so the same producers loaded one leader together for the
  whole run. At 1M records/s, publish p99 fell from 23-37 ms, depending on
  the run, to 15 ms at 100 partitions, and from 39 to 15 ms at 288.
- The Java SDK's `send` copies records with `copy_record`. A record then
  costs no allocation on the sending thread, and the SDK owner that drops it
  after confirmation frees nothing. In a local OMB run at 100 partitions with
  1 KiB records, SDK owner CPU per record fell 10%.

## [0.15.0] - 2026-12-11

### Breaking

- `ozzy_io::Operation` has a new `Extend` variant: grow a file's length over
  reserved space, as `fallocate` without `FALLOC_FL_KEEP_SIZE` does.
- `ozzy_config::Omq::io_threads` and `BrokerPlan::omq_io_threads` are
  `Option<usize>`. `BrokerPlan::owned_omq_io_threads` gives the count for a
  broker that creates its own OMQ context.
- `ozzy_runtime::ActorConfig` has a new `commit_wait` field: how long a
  disk-quorum leader lets a follower trail before it sends a COMMIT alone or
  probes it.
- `ozzy_telemetry::Event` has a new `DispatcherReceived` variant, which
  shifts the discriminants of the variants after it.

### Added

- Broker telemetry counts `dispatcher_received`: network messages the
  dispatcher took in over PEER or PUB.

### Changed

- The broker keeps each active segment's file length 32 MiB ahead of its
  appends. Segment space is reserved without growing the length, so every
  append used to extend the file, and ext4 runs such a direct write
  synchronously, one at a time per device. Appends now run concurrently
  there.
- SDK group readers start progress commits 50 ms apart per partition
  instead of 10 ms (`GroupReaderConfig::commit_interval`), but start one
  at once when a quarter of the window (1,024 records by default) waits
  for it. Each commit is a replicated broker journal write: in an OMB run
  with 100 partitions, commits were 38% of broker operations. A failed
  member may now redeliver what the last 50 ms acknowledged.
- A disk-quorum leader no longer sends both followers a COMMIT each time its
  commit advances. Every PREPARE already carries the commit, so a COMMIT
  goes alone only to a follower that heard no commit for 10 ms. That saves
  two messages per operation on the leader, which adds up with many
  partitions, where operations are small and frequent.
- The broker dispatcher visits only sessions with replies or handshakes to
  send. It used to scan every connected session several times per message,
  so its cost grew with the number of clients.
- Disk-quorum followers no longer send a receipt for each published
  operation; the PREPARE_OK that follows already proves receipt. The
  leader probes a follower only after it trailed for 10 ms without durable
  progress, where it used to probe each follower of each partition every
  10 ms while writes were in flight. Together that halves the leader's
  network messages per operation.
- Brokers run two OMQ I/O threads by default instead of one. In an OMB run
  with 288 partitions at 1 GB/s, the single I/O thread was 83-91% busy;
  two threads split that load. Publish latency stayed within run-to-run
  spread there and with 12 partitions. `omq.io_threads` is now optional:
  unset, an embedded broker uses the thread count of the OMQ context it is
  given. A set count must still match that context.

### Fixed

- A leader repairing a follower from disk reads only the missed operations.
  It used to load and decode the whole segment holding them, often hundreds
  of MiB for a few operations. When many partitions' followers fell behind
  at once, as after dropped live publications, brokers read 76 GB in 30 s
  and stopped serving for about 30 s.

## [0.14.1] - 2026-12-10

### Fixed

- Keyless sends start at the partition the producer ID routes to as a key,
  not at partition 0. Producers opened together used to move through the
  partitions in step, so one consumer group member at a time took the whole
  load. In OMB on one broker (48 partitions, 12 producers, a 12-member group,
  1000 B records at 25k/s), end-to-end p99 drops from 836 ms to 10 ms.
- Reads of older history no longer load a sealed segment read index again
  for every bounded read when that index exceeds the broker index cache.
  The cache keeps a window of it from where the read started instead. In OMB
  on AWS (disk quorum, 48 partitions), consumers resuming a 214 GB backlog
  read 1.1-1.5k records/s with every broker shard at 100% CPU.

## [0.14.0] - 2026-12-09

### Breaking

- The re-exported `Context` and `Endpoint` come from the omq-tokio 0.42
  release instead of 0.40.
- `ozzy_runtime::frontend::Service::data_space_changed_after` is now
  `room_changed_after`, which takes a `Room`: a producer lane or a peer's
  control reply queue. `ReceiveError` has a new `ReplyFull` variant, and
  `Port::poll_progress` takes a `waiting` flag.

### Added

- SDK owner threads: `WriterRuntime::with_owners` and
  `with_context_and_owners` start several. Writing `BrokerLinks` open a writer
  lane (its own PEER sockets and link sessions) on each further owner, and a
  topic writer places its partition writers on the owners in turn, so the
  batching, compression, and confirmations of one client spread over several
  cores. Reads, groups, and metadata stay on the first owner. Java sets it with
  `ClientConfig.withOwnerThreads`, Python with `ClientConfig(owner_threads=)`;
  both default to one. In OMB max rate (12 producers sharing one Java client,
  1000 B records, disk quorum on 5x `i4i.4xlarge`), four owners raise the
  rate from 1.29M to 2.26M records/s and cut publish p50 from 18.4 to 9.6 ms.
- Java `ClientConfig.Compression.ZSTD` and Python `compression="zstd"`
  select producer Zstd (`WriterRuntime::with_zstd`). In OMB max rate on 5x
  `i4i.4xlarge`, it sends 18% fewer bytes per record than LZ4 at a 3% lower
  rate.
- `ozzy_journal_segment::JournalWritePipeline::begin` and `finish_boxed`
  keep a journal in its box across write pipelines.

### Changed

- SDK keyless records stay on one partition until one batch target
  (`batch_target_bytes`) of keyless bytes went there, then rotate. Before,
  they rotated at every formed APPEND, so with many partitions and nothing
  in flight each APPEND carried one record and the brokers saturated on
  operation count. In an OMB run of 4 producers over 100 partitions at
  200k records/s on three brokers, publish p50/p99 fell from 32/68 ms to
  1.5/2.7 ms. Explicit and keyed sends no longer move keyless placement.
- Java confirmation observers of one partition wait in a FIFO queue instead
  of a priority queue, since records are observed in sequence order. With
  2000 waiters per partition, queueing and completing one costs 7.5 ns
  instead of 100 ns.
- Generated record, node, and other UUIDv7 IDs use a per-thread counter
  context instead of the `uuid` crate's process-wide mutex. Twelve producer
  threads no longer serialize on it: on four cores, one ID costs 156 ns of
  thread time instead of 711 ns.
- A topic reader reads the clock at most once per poll, and a quiet partition
  without a timer reads none. Before, each partition visited between two
  records read it. In a local OMB run with 100 partitions and 4 group
  consumers, consumer threads used 9% less CPU per record.
- A group reader skips its per-partition progress pass on `next` while no
  confirmation, failure, or source change arrived since the last one. In
  the same run, consumer threads used another 5% less CPU per record.
- A topic reader partition reuses its route while neither route views nor
  link sessions changed, instead of reading both for every received frame.
  In the same run, consumer threads used another 3% less CPU per record.
- Java consumers copy each record into its arrays with `MemorySegment.copy`
  instead of `toArray`, which looked up a class name per call, and read the
  clock for a `next` timeout only once the read has to wait. Taking a 1 KiB
  record costs 100 ns instead of 177 ns in a microbenchmark.
- SDK group readers start progress commits at least 10 ms apart per
  partition (`GroupReaderConfig::commit_interval`). One commit carries
  every acknowledgment of the interval. In an OMB run at 5k records/s over
  12 partitions, consumers sent a quarter of the commits and broker
  journal writes fell by a third. A revoked or closing partition commits
  at once. A failed member may redeliver what the last 10 ms acknowledged.
- SDK readers that share a client wake only for input of their own
  partitions, and an empty inbox lane costs no receive. Before, each record
  woke every reader of the client and its connection driver. In an OMB run
  with 12 group consumers at 5k records/s, the client used 1.13 cores
  instead of 1.42.
- A topic reader keeps its deadline timer across `next` calls and resets
  it only when the deadline moves, instead of registering a timer with the
  SDK owner for each wait.
- The broker binary and the Java native library allocate with mimalloc.
  Record payloads and network buffers are allocated on one thread and freed
  on another, which took the owning glibc arena's lock for each free. In an
  OMB run of 12 producers and consumers at maximum rate, throughput rose
  from about 450k to 528k records/s.
- Java SDK: a blocking `next()` on a platform thread waits on the calling
  thread, woken by the SDK directly, instead of through the binding
  executor and a `CompletableFuture`. Virtual threads keep the executor. In
  the same OMB run, the client used 1.00 cores instead of 1.13.
- A segment roll no longer queues behind spare segment allocation. Spares
  allocate on the storage data workers, so when every partition rolls at
  once, the rolls' metadata publications run without waiting for them. In
  an OMB run at 5k records/s with 256 MiB segments, publish p99.9 fell
  from 230-390 ms to 16 ms.
- A store's first segment ends early, between half and all of its
  capacity at a point its group ID picks. Partitions under even load no
  longer roll and retire in the same moment, which queued their roll
  publications. In an OMB run at 5k records/s with 64 MiB segments,
  publish p99.9 fell from 29 ms to 13 ms.
- A partition's index staging buffer spills to a run once it holds between
  three quarters and all of its bytes, at a point its group ID picks, and
  runs start writeback every 256 KiB like complete index files. Before,
  partitions under even load spilled and merged runs in the same moment,
  and the kernel flushed the buffered runs in one burst that held append
  syncs behind it. In an OMB run of 100 partitions at 200k records/s on
  three brokers, the worst 10 s publish p99 fell from 69 ms to 9.3 ms and
  publish p99.9 from 51 ms to 13.5 ms.

### Fixed

- Java futures complete on the SDK's own `ozzy-callback-N` pool instead of
  the common pool. JDK common-pool workers erase thread locals after each
  task, so callbacks lost their per-thread state on every completion, and
  libraries that also register it elsewhere leaked it. The OMB worker's
  latency stats leaked one entry per completion: at 100k records/s its heap
  grew to 1.2 GB in five minutes, with Full GC pauses of 0.5 s. Now the live
  heap stays at 0.3 GB, GC pauses total 0.27 s instead of 4.2 s, and the
  publish max falls from 741 ms to 87 ms.
- A burst of topic lookups from one client could lose answers. The
  dispatcher dropped a lookup reply when that client's control reply queue
  (8 entries) was full, and the SDK waited out the whole request deadline,
  failing with "SDK broker request timed out". The dispatcher now pauses the
  client's control connection until a reply leaves the queue.

## [0.13.0] - 2026-12-06

### Breaking

- A shard reserves its read window, `budget.read_bytes`, beside
  `resident_bytes` instead of taking a third of it. With an unchanged
  config, a broker's memory bound grows by that window: by default a 128th
  of host memory, at least 64 MiB per shard. `ozzy_config::QueueBudget`
  and `ShardPlan` have a new `read_bytes` field, and `HostResources` a new
  `memory_bytes` field.
- `ozzy_io::Operation` has a new `WriteBehind` variant.
- `ozzy_journal_segment::GroupJournal::prepare_index_job` takes the
  `IndexStages` of the segments its owner wrote.

### Added

- Java SDK: `Client.groupConsumer` joins a consumer group. A `GroupConsumer`
  delivers records of the partitions brokers assign to it, and
  `acknowledge(Record)` submits a processed record; brokers store the
  group progress. `GroupOptions` sets the member identity and the start
  of a new group.
- Java SDK: `ClientConfig.withBatching` sets the producer batch target and
  the APPENDs in flight per partition. Defaults stay one 64 KiB APPEND.
  Full batches go out while earlier ones await confirmation.
- Rust SDK: `AppendLinkLimits::MAX_REQUESTS` and `MAX_RECORDS` name the
  largest accepted APPEND windows.
- Broker config: `shards[].budget.read_bytes` reserves memory for written
  operations kept for readers, beside `resident_bytes`. The default
  `"auto"` splits a 128th of host memory (bounded by cgroup limits)
  across the broker's shards, at least 64 MiB each. Each partition's
  window no longer depends on `append_slots`.

### Changed

- Brokers reserve segment space with `FALLOC_FL_WRITE_ZEROES` where Linux,
  the filesystem, and the device support it. Appends then land on written
  blocks past the first 128 MiB too, without the extent conversion that
  doubled synchronized write latency. Elsewhere allocation is unchanged.
- Java and Python clients cap their APPEND request and record windows at
  the SDK maximums. Many partitions and producers with large batches now
  share the window instead of failing to connect.
- Java SDK: `PendingRecord.confirmedAsync` observers of one producer
  partition share one native wait. Observing every record no longer
  starts a native task per record, which saturated the binding executor
  and delayed receives near 100k records/s.
- Readers behind the broker's memory window receive stored batches from
  segment files as written, LZ4 blocks included, like recent records.
  The broker no longer decodes and copies them per record, which cost a
  third of shard CPU once consumers fell behind.
- Sealed segment index builds take record identities from descriptors and
  leave LZ4 payloads encoded, cutting a quarter of their CPU after a roll.
- Writers pack LZ4 APPENDs with the `Fast` profile of lz4rip again.
  Payloads that are partly random compress 1.2-2x faster at the same size,
  which matters most when a client's SDK thread is saturated. JSON APPENDs
  come out 2-3% larger.
- Brokers stage a segment's index rows while writing it. The index build
  after a roll merges the staged runs instead of reading the sealed segment
  again, which held broker CPU for tens of seconds when partitions rolled
  together.
- Brokers no longer sync sealed segment index files, and their reads and
  writes leave the workers that run rolls. A crash can tear an index file;
  the next build of that index validates its segment and replaces it
  instead of refusing it. Index writes reach the disk while the build runs,
  in bounded ranges, so neither rolls nor later appends wait behind a burst
  of index writeback.
- Sealed index builds on a shard share one small allowance per scheduler
  turn. When many partitions roll together, their builds no longer slow the
  rolls still running, which held those partitions' writes longer.
- SDK group readers keep 4,096 delivered but unconfirmed records per
  partition by default (`GroupReaderConfig::window`) instead of 1,024. A
  durable progress commit takes long enough under load that 1,024 stalled
  consumers: in an OMB run with 100 partitions they read 169k of 200k
  records/s, now all of them. A failed member may redeliver more.

### Fixed

- Broker startup recovers each active segment and checks each sealed one
  through a window of one transfer chunk instead of reading the whole file
  into memory. Each opening partition could hold a whole segment, plus its
  decoded bodies; reused segments are full length.

## [0.12.0] - 2026-12-03

### Breaking

- Only the leader's APPEND admission decodes a compressed payload. Journal
  validation on followers, recovery, reads and restores checks descriptors
  and lengths only. `ozzy_journal::operation` loses the
  `_with_validated_payload` variants of `validate_operation_body`,
  `decode_append_batches`, `decode_append_summary_and_batches` and
  `decode_resolved_append`; `PreparedOperationRecords` loses
  `new_append_with_validated_payload` and `JournalGroupEncoding` loses
  `with_validated_payloads`.
- `ozzy_journal_segment::GroupJournal::zero_spare` is gone. `format`
  zeroes a replicated store's active segment instead.

- `ozzy_replication::driver::CleanStop` has a new `committed` field, and
  `ViewChange::resume_primary` takes that commit. The evidence files in
  `logs/stops` changed format: a broker that stopped under an older
  version elects its runtime log leaders again once.
- `ozzy_proto::handshake::Handshake` has a new `replacement` field,
  sent as the optional `store-replacement` property.
- `ozzy_broker::LogSpec` has a new `segment_bytes` field.
- `ozzy_proto::handshake::Handshake` has a new `origin` field, sent as
  the optional `store-origin` property, and
  `ozzy_runtime::frontend::ReceiveError` a new `Origin` variant. A broker
  with peers names the origin of its stores in HELLO and WELCOME and
  refuses a broker peer that names none, so every broker of a cluster
  must run this release.
- `ozzy_core::state::StateError` has a new `OwnerAppendDisabled` variant,
  and `ozzy_runtime::replica_journal::JournalError` a new `OwnerAppend`
  variant.
- `ozzy_core::retention::Kept` has a new `trimmed` field, and
  `ozzy_runtime::replica_journal::PartitionFacts` a new `operation_floor`
  field.

- `ozzy_config::Deployment` has a new `logs` field, and
  `ozzy_broker::FollowerRoutes` new `shards` and `runtime` fields.
- The re-exported `Context` and `Endpoint` come from the omq-tokio 0.40
  release instead of 0.34.
- `ozzy_runtime::replica_journal::OwnedConfig` has a new `lazy_spare`
  field.
- The `[logs]` class defaults `segment_bytes` to 2 MiB instead of 4 MiB.
- `ozzy_proto::Opcode` has new `Rest`, `RestOk`, and `Beat` variants, and
  `ozzy_replication::wire::Control` new `Rest` and `RestOk` variants. A
  broker of an older release rejects these commands, so every broker of a
  cluster must run this release.
- A store opened through an `ozzy_io::Local` made by `guarded_by` takes
  the lane's lock for its own and has no `group.lock`. Runtime log stores
  are opened this way under one `logs/volume.lock` per device, so a second
  process on the same device's logs fails at start, not per log.
- The pool and AIO backends no longer fail an open with `WouldBlock`
  while idle handles hold descriptors: they park those first.
- `ozzy_io::Operation` has a new `ReadDirectoryPage` variant.
- `ozzy_io::Local::execute` admits the waiting jobs of a class in the
  order they came, and a capacity change wakes only the front of that
  order. A waiting job must be polled when woken, or dropped: left alone,
  it keeps the jobs behind it asleep.
- A broker beat names sixteen sources per shard instead of one, so every
  broker of a cluster must run this release for groups to rest.
  `Beats::source` and `Beats::withdraw` take the part of the shard, and
  `ozzy_proto::beat::MAX_SHARDS` is 4096.
- START_VIEW is valid in view zero, and a follower takes a START_VIEW of
  its view under another writer generation as contact instead of a
  conflict: a leader that resumed its view after a clean stop sends both.
  A broker of an older release rejects them, so every broker of a cluster
  must run this release.
- `ozzy_proto::reader::Subscribed` has a new `confirmed_end` field, sent in
  SUBSCRIBED, UNSUBSCRIBE and UNSUBSCRIBED, so SDKs and brokers must run
  this release together.
- `ozzy_core::live::LiveCursor::tick` also returns true for a replay that
  `LiveCursor::accepted` recorded and that stays silent short of the
  records it owes. The adapter drops that replay subscription and
  subscribes again.
- `ozzy_proto::nack::RetryClass` loses `AfterReconnect`, which no broker
  sent. A NACK with retry class 3 no longer decodes.
- `ozzy_runtime::replica_journal::JournalError` has a new `WouldBlock`
  variant. A full memory pool, a busy owner and a deferred validation
  report it instead of `Io` with `ErrorKind::WouldBlock`.
- `ozzy_journal_segment::DirectoryError` has new `RepairMismatch`,
  `NoDurableEvidence`, `EvidenceMismatch`, `SyncCompletionMismatch` and
  `GroupAuthorityMismatch` variants for failures that reported
  `CurrentMismatch`.
- `ozzy_journal_segment` error enums lose variants nothing returned:
  `CheckpointError::NotRegularFile` and `NotDirectory`,
  `IndexBuildError::NotRegularFile` and `NotDirectory`,
  `IndexedReadError::NotRegularFile`, `IndexCatalogError::NotDirectory`
  and `WriterError::NonemptyTarget`.

### Added

- `ozzy_proto::nack::code` names the NACK codes. `code::carries_hint`
  says which codes carry an `AuthorityHint`.
- Writers can pack APPENDs with dictionary-free Zstd instead of LZ4.
  `WriterRuntime::with_zstd()` uses level -4 (`ZSTD_LEVEL`), and
  `with_zstd_level(level)` any level from -7 through 4. Zstd tries APPENDs
  of at least 384 bytes. Brokers journal them as sent; readers decode them.
- A runtime log may name its own segment size. `LogSpec::segment_bytes`
  overrides the `[logs]` class's `segment_bytes` for that log, under the
  same rules (`LogClass::segment_fits`). An idle log holds one segment on
  disk and a log at most 256 segments, so one deployment can hold many
  small logs beside a few busy or large ones. Creating a known log with
  another size answers `Exists`.
- `ozzy_log_bench` in `ozzy-bench` measures one log through the in-process
  log API: records per second and confirmation latency for one writer, on
  one or three brokers.
- A broker that lost its local identity and stores comes back through
  `ozzy_broker::provision_replacement`. It formats no replicated store:
  every replicated partition, and every runtime log it is told to create,
  starts as a nonvoting copy that votes once it holds the log of the
  other two. It says in HELLO and WELCOME that it is a replacement, and
  its peers keep its new store origin in place of the lost one. A marker
  on its first device keeps this up across restarts until
  `Broker::end_replacement`; `Broker::replacing` tells. A broker on
  supplied storage is told with `ServingContext::replacing`.
  `Service::announce_replacement`, `LinkSessions::set_replacement` and
  `ozzy_journal_segment::recovery_unfinished` carry it.
- A replicated runtime log whose store is gone when its broker starts,
  or was left in the middle of a recovery, comes back as a nonvoting copy
  and takes the log of the other two. Either stopped the shard before.
- Peers refuse a broker that comes back on new stores. Each broker
  records the store origin of its peers in `OZZY_PEERS` on its first
  device, before the first link, and gives no link to a peer under
  another origin. A broker whose local identity and stores were emptied
  can therefore not vote or acknowledge with empty logs.
  `BrokerIdentity::origin`, `ozzy_config::PeerRecord` and
  `Service::install_origins` carry it.
- `ozzy_broker::provision` makes an embedded broker ready to serve in one
  call: it derives the shared identity, creates and binds the device
  roots, formats the configured topics and publishes the local identity
  last. An interrupted call is finished by the next one; a broker that
  has its local identity is only checked.
- `ValidatedDeployment::derive_identity` computes the shared identity from
  `cluster.id`, the broker names and the topics, so brokers agree on it
  without copying a file.
- `ozzy_config::Topic` implements `Default`, and `Device::new` builds a
  device with the default workers, for deployments built in code.
- `Broker::log(topic, partition)` returns a `Log` handle for an embedder
  that is a partition's only writer. `Log::append` adds a batch at the
  offset the writer expects, in the view it leads. A batch at any other
  offset fails with the partition's next offset, so the writer's later
  batches in flight fail too. `Log::read` reads committed records by offset,
  each with its append time. `Log::status` reports this broker's role and
  view, the committed end, the end a new lead starts from, and the end at
  the commit point its view was installed with. These batches name no producer and need a
  partition without delay or deduplication.
- A leader that hears no follower for the primary timeout reports the
  `Doubt` role on its `Log` and refuses appends with `NotLeader`, since
  nothing it admits could commit. Its term goes on when a follower of the
  view answers. `ReplicaDriver::primary_doubt` reports the condition.
- `Log::step_down(view, target)` hands a log to another broker. The
  leader stops taking appends, waits up to a second for accepted records
  to commit, then starts a view change to the next view the target
  leads. At most one starts per second and log.
  `ReplicaDriver::step_down` is the protocol step.
- `Log::trim(view, expected_floor, floor)` moves a log's floor forward.
  Records below it are gone for every reader. On a partition without a
  retention policy, each copy then retires its sealed segments that hold
  no record at or above the floor. Before, such a partition never freed
  a segment.

- `Broker::create_log(spec)` and `Broker::delete_log(id)` create and
  delete a log while the broker runs; `Broker::logs` lists them and
  `Broker::runtime_log(id)` returns the `Log` handle. A spec names the
  log's ID, incarnation, and one or three member brokers: one member makes
  a single durable log on that broker, also in a three-broker deployment.
  The embedder gives every member the same spec. Each broker records its
  logs beside their stores, opens them again at start, and keeps a deleted
  log's record so its ID is never formatted twice. The new `[logs]` table
  sets the class: `max_logs`, `segment_bytes`, `max_append_bytes`.
- `PartitionActors::insert` and `remove` add and take a partition actor on
  a running shard. `RoutingTable::with_runtime` routes broker traffic to
  the logs a shared `RuntimeRoutes` names.
- A `Log` handle reports `Stopped` once its log service is gone.
- An idle replicated partition rests: it sends no heartbeats and no
  votes. Each broker pair instead exchanges one `BEAT` every 100 ms,
  which names the sender's live shards and their epochs. A leader's
  heartbeat offers the rest with `REST` and a follower accepts with
  `REST_OK`; any other message between them, or a beat that no longer
  covers the agreement, ends it. A resting partition fails over as fast
  as before. `ReplicaDriver::cover`, `uncover`, `rest`, and `settled`
  are the protocol steps, `ozzy_runtime::frontend::Beats` the shared
  beat state, and `PartitionActors::with_beats` turns it on for a shard.
  Telemetry counts `replica_rest`, `replica_rest_end`, and
  `shard_epoch_change`.
- `ozzy_proto::beat::ShardEpoch` has `to_bytes` and `from_bytes`, and
  `ozzy_replication::BeatSource` is that type under its old name.
  `ozzy_journal_segment::is_recovery_marker` tells the marker of an
  unfinished recovery from a group configuration.
- `ozzy_config::LOG_DIRECTORY` and `ozzy_config::log_label` name where a
  runtime log lives on a device, and `LogRecord::with_state` copies a
  record into another state.

### Changed

- Writers pack LZ4 APPENDs with the `Standard` profile of lz4rip 0.12.14
  instead of `Fast`. JSON APPENDs come out 2-3% smaller. APPENDs under
  64 KiB also compress 5-10% faster, larger ones at the same speed.
  `lz4+tcp://` endpoints compress with `Standard` too, through OMQ.
- A group reader that stops on a broker error reports it as its own
  `BrokerLinkError` variant, such as `Rejected` or `Configuration`, instead
  of `Failed` with the message. Errors that carry other error types still
  become `Failed`.
- Opening a topic writer checks the authority hint of a refusal like other
  SDK requests do. A hint for another group or a broker outside the
  membership fails the open with `Response` instead of retrying.
- File handles hold descriptors on demand. When a shard's share of
  `open_handles` is spent, the backend closes the descriptors of the
  handles used longest ago and opens their paths again at the next use.
  It follows the renames and removals it performs; a file without a name
  and a locked file keep their descriptors. With one lock per device for
  runtime logs, the descriptors a broker holds no longer grow with its
  idle logs. Dropped handles are reclaimed without a scan of all handles.
- `ozzy_io::Local::guarded_by` and `guard` share one held lock among the
  stores of a lane.
- A shard turn finds its marked partitions and due timers without looking
  at every partition, and a leader keeps no timer for a vote it never
  sends. The safety sweep of `PartitionActors::with_safety_sweep` visits
  at most `turn_actors` partitions per interval instead of all of them,
  so a shard with more partitions sees each once per several intervals.
  With these, the CPU time of idle replicated logs no longer grows with
  their count.
- A runtime log reserves its pipeline at first use, not at start. The
  broker shrinks each log actor it installs (`ReplicaActor::shrink`,
  `ScheduledReplica::shrink`, `PartitionActor::shrink`,
  `ProposalBuffer::shrink`, `AppendBuffer::shrink`, and `shrink` on the
  `ozzy_replication` driver, normal replica, flow transmitter and
  receiver): queues, ledgers and arena
  descriptors sized for a full pipeline are given back and grow again
  with use, so the first writes to a log allocate. Topics still reserve
  at start. A log reserves its read descriptors at its first read.
- A replica allocates its history payload scratch when it first sends
  history, as large as its largest batch. A fresh `DURABLE` file is
  written from its image without a copy. A segment writer that a view
  change installed no longer keeps the encode buffer reserved for the
  staged copy. With these and the trim, an idle replicated log copy holds
  about 150 KiB resident memory instead of about 365 KiB.
- A follower that restarts with its disk intact rejoins the view it last
  installed instead of requesting the next one, so restarting a follower
  no longer moves leadership. A restarted leader requests the next view
  unless it stopped cleanly. `ReplicaDriver::begin_rejoin_install` and `rejoin_pending` are the
  protocol steps; `InstallTicket::rejoins` marks such an installation.
- Each partition takes a fourth proposal lane and five more arenas from its
  journal pool for its log. Arenas allocate only when used.
- A shard splits the epoch its resting groups stand on into sixteen parts
  by group ID. A voter that leaves its view withdraws its part only, and
  only the groups whose agreement broke are visited. A view change of one
  log used to end the rest of every group on its shard, so creating many
  logs cost CPU time that grew with the square of their number.
- Jobs that wait for a full device lane take it in the order they came,
  and a capacity change wakes only the front of that order instead of
  every waiting job. A broker that starts on many logs, or many groups
  that change view at once, no longer spin their shards: three brokers
  restarting on 512 idle replicated logs took 57 s and 164 s of CPU time,
  and now take about 42 s and 73 s.
- A shard opens its runtime logs at start a window at a time: 16 logs
  may open or look for their leader at once. All copies electing at once
  queued on the disk for longer than an election waits, so elections
  repeated. A log without a leader after 8 s gives up its place and
  doubles the window, so a broker that starts alone still opens all its
  logs. Three brokers restarting on 512 idle replicated logs took 41 to
  58 s with two to five view changes per log, and now take 31 to 42 s
  with one, at less than half the CPU time.
- A leader of a runtime log that stops cleanly leads the same view again
  after a restart, without an election. A shard that stops writes which of
  its logs it led with everything durable to `logs/stops/<shard>` on the
  device, and the next start takes that evidence off the disk before it
  opens a log. `ReplicaDriver::clean_stop` and `ViewChange::resume_primary`
  are the protocol steps; `PartitionActors::stop`,
  `JournalStartup::clean_stop` and `OpenedPartition::stopped_cleanly`
  carry the evidence. A resumed leader replays to a follower from where
  its receipt stands (`NormalReplica::replay_floor`), and a follower may
  install operations of the view itself from it
  (`InstallTicket::admits_view_tail`). Three brokers that stop one after
  the other and restart on 512 idle replicated logs keep the view of
  every log that still had its leader, and make about 29k disk
  synchronizations instead of 35.7k.
- A check of a journal's selected metadata synchronizes the unchanged
  `CONFIGURATION` file once per journal owner, not at every check. A
  reopened replicated log made nine such checks, each with two disk
  synchronizations.
- A view change whose selected log ends at the copy's own durable end
  keeps the copy's segments also when part of that log is not yet
  confirmed, as the one operation of an idle log is. Three brokers that
  restarted on idle replicated logs made about 51 disk synchronizations
  per copy, and now make about 21.
- A view change that keeps a copy's whole log and adds nothing to it no
  longer copies that log into a new segment. The copy publishes the new
  view in its manifest and continues its active segment under the new
  writer generation, through `GroupJournal::keeps_suffix` and
  `keep_suffix`. Three brokers that restarted on idle replicated logs
  held about 3.7 MiB per log copy and now hold about 2.8 MiB.

### Fixed

- `format` zeroes the first 128 MiB of a replicated store's active
  segment instead of a spare. A replicated log now keeps that segment
  through its first view change, so its first appends had gone back to
  converting unwritten extents. Disk quorum fixed-load ack p50 for 1 KiB
  records returns from 3.9 to 2.8 ms at 100 records/s, 5.2 to 2.5 ms at
  1k/s, and 9.8 to 7.3 ms at 10k/s.
- A reader whose replay lost its final RECORDS frame no longer waits for
  the next write to the partition. A broker drops RECORDS for a client
  whose data connection is still reconnecting, as after a broker restart.
  SUBSCRIBED now reports the confirmed end, and a replay that stays quiet
  short of it subscribes again after `TopicReaderConfig::refresh`,
  doubling the wait up to 64 times while nothing arrives.
- A leader that resumed its view after a clean stop keeps its broker up
  when its only follower lacks the end of its log. The acknowledgment
  fell inside the log the leader holds on disk only, and the broker
  stopped on "operation metadata is outside the retained pipeline". Such
  an acknowledgment now counts for nothing.
- A leader that resumed its view serves a follower that lacks the end of
  its log. It came back with the commit its journal had recorded, which
  trails the real one, and then waited for a follower to acknowledge the
  whole log. No such follower meant an election, about six seconds
  later. The clean stop evidence now names the commit. A leader whose
  whole log was committed resumes once one follower answers in the view,
  and replays from disk what that follower lacks.
- A leader that resumed its view with operations no follower confirmed
  no longer needs a follower that already holds them. It sends nothing
  before one does, so a follower that lacked them never got them and the
  view ended in an election. The follower now sees in START_VIEW that it
  lacks the end of an uncommitted log and fetches it from the leader with
  FETCH_OPS (`NormalReplica::missing_tail`, `OpsBatch::as_prepare`).
- `Broker::create_log` right after a start no longer fails now and then.
  Every shard listed and cleaned the `logs` directory of its device, and
  one could remove the staged record another was writing. The records of
  a device are read once.
- A broker starts on any number of runtime log records. It listed the
  `logs` directory in one job sized by the log class, which a class of
  about 8,000 logs or a directory of many deleted logs pushed past what a
  device lane admits, and the shard stopped. It now reads the directory a
  page at a time.
- A partition without a retention limit cleans up after a view change.
  Cleanup ran only in a retention turn that had a plan, so such a
  partition kept every segment and manifest a view change replaced, for
  good. It now takes a turn at start and after each view change it
  activates. Three brokers that restarted on idle replicated logs held
  about 6.5 MiB per log copy and now hold about 3.7 MiB.
- An idle runtime log no longer keeps a segment that a view change
  replaced as its spare. `ozzy_journal_segment::GroupJournal::discard_retired`
  makes cleanup unlink every unselected segment.
- A replica's timeouts start at its actor's first turn, through the new
  `ozzy_replication::driver::ReplicaDriver::begin_timing`. The driver was
  built at time zero of the shard clock, so on an actor that first ran
  more than an election timeout later, every timeout had already
  expired. A new runtime log then changed view once right after its
  creation, and a restarted follower gave up rejoining its view before
  it began. Creating 512 idle replicated logs on three brokers made
  about 59,500 disk synchronizations, and now makes about 30,800.

## [0.11.1] - 2026-11-12

### Fixed

- Consumer close now releases its subscription after an earlier replay
  cancellation timed out. The old timeout could abort close before the full
  unsubscribe was attempted, even after the broker was reachable again.
- A disk-quorum group with one broker down no longer keeps replacing the
  new leader while its follower catches up. A follower that timed out
  before the new view started kept asking to leave it through its own
  catch-up, and the leader's own progress timeout then supplied the second
  vote. After a power loss, when catch-up refetches long history, two
  brokers could lose half a minute this way. A follower now drops that
  request when its catch-up starts and at each step of it.

## [0.11.0] - 2026-11-06

### Breaking

- Journals and checkpoints from earlier builds no longer open: `Trim`
  operations carry an operation floor, and checkpoint state is snapshot
  version 7. Format stores again. `ozzy_journal::operation::Trim` has the
  two floor fields, and `find_operation` on segment index views and
  builders takes the last operation to search.
- `ozzy_runtime::replica_journal::ClockReading` has a new `monotonic` field.
  The leader's deduplication time advances by it instead of by tokio's
  clock, so a broker on simulated time measures dedup windows on that time.

### Fixed

- A partition on a delay topic no longer busy-loops its shard thread while a
  due release waits for room. With the pipeline full and records queued behind
  the release, the partition asked for another turn at once, again and again,
  until the pipeline drained.
- A leader no longer busy-loops its shard thread when a follower needs
  history the leader already retired. It read that history again on every
  turn and sent `HISTORY_RETIRED` each time; it now tells the follower once
  per retransmission interval.
- A deduplicating partition opens much faster on a long history, at restart
  and when a copy activates a new view. Opening replays the operations since
  the last dedup checkpoint, or all of them on a topic without retention, and
  read each one with about three disk jobs. On a slow disk that kept the copy
  out of the view for minutes. It now reads them in runs from each segment.
- A follower no longer faults when a client retries a control request, such
  as a producer open or a group assignment, after retention removed the
  original from the leader but not yet from the follower. The leader took
  the retry as new, and the follower refused it as a duplicate. Every copy
  now forgets an operation ID at the same operation, the operation floor a
  `Trim` raises, and no copy retires history past it.
- A disk-quorum follower no longer fails a deduplicating partition with
  "deduplication original operation N is not confirmed" when it receives an
  append that reuses an expired message ID before it learns that the
  original committed, as when both arrive in one received suffix. It now
  admits the original first and validates the reuse once it learns of that
  commit.
- A disk-quorum partition no longer leaves work it deferred during a
  segment roll waiting for the 100 ms safety sweep when the roll ends.
- A disk-quorum partition with retention keeps admitting and writing while
  a retention cleanup job removes old files. Every copy used to stop new
  writes until the job finished, which on a slow disk stalled the partition
  for most of a second after each retirement. Only installation and history
  pins still wait for the job.
- A disk-quorum follower that falls behind the leader's commit, as behind a
  slow uplink, no longer suspects a leader it still hears. COMMIT messages
  past the operations it held did not count as contact, so after a second
  it asked to leave the view, and any short stall of the leader then
  replaced a healthy leader.

## [0.10.0] - 2026-11-05

### Breaking

- The re-exported `Context` and `Endpoint` come from the omq-tokio 0.34
  release instead of 0.32.

## [0.9.0] - 2026-11-02

### Breaking

- Brokers before 0.9.0 send no clock samples. In a cluster that mixes
  versions, a 0.9.0 broker stays paused until another broker runs 0.9.0.
  Partitions it leads hold delayed records, skip age retention and producer
  idle expiry, and refuse new scheduled records with NACK 10, which SDKs
  retry. Upgrade the second broker right after the first.
- `ozzy_proto::admin::Connections` has new `clock_paused` and `clock_offsets`
  fields, and its reply carries them.
- `ozzy_core::retention::Plan::select` takes `Option<u64>` for its time. `None`
  turns off the age target.

### Added

- Brokers now compare clocks. A broker more than
  `cluster.max_clock_offset_millis` (default 1000) from the other brokers pauses
  delayed release, age retention, and producer idle expiry, and warns on stderr.
  New scheduled records retry until it agrees again.
  Before, a fast leader released and expired records early. Writes, reads, byte
  retention, and deduplication continue. A paused leader holds due records until
  its clock is fixed or leadership moves. `ozzy-tui` and admin Connections show
  the pause and the offsets.

### Fixed

- A broker that missed a leader change and cannot reach the new leader now
  joins the new view through the other broker. Before, it kept waiting in the
  old view, so if the new leader then failed, the two remaining brokers could
  not elect, and the partition stopped for good. Brokers that started at
  different times and lost a link early could hit this.
- A leader that missed a newer view now joins it when that view's leader is
  lost. Before, an idle old leader ignored the remaining follower's request
  to leave the newer view and never suspected its own, so the two could not
  elect. The partition stopped until the old leader had work it could not
  commit, such as an age retention turn, or for good without one. A leader
  that came back from a short network partition could hit this.
- Byte retention of a delay partition no longer stalls after a broker that
  caught up by installing history becomes leader. Installation left its
  active segment holding more held records than a write rolls at, so it saw
  nothing to carry or retire, and the other copies stayed over their byte
  target until the next write. A retention turn now rolls that segment.

## [0.8.0] - 2026-11-01

### Breaking

- Segment index files have a new format, and a broker refuses to open a store
  with old ones (`unsupported segment index version 4`). To keep the data, stop
  the broker and remove the `.idx` files in each journal's `indexes/` directory;
  it rebuilds them from segments. Formatting again also works, but drops the data.
- `ozzy-journal-segment`'s index API follows the new rows: `max_offset_entries`
  and `offset_count` became `max_batch_entries` and `batch_count`, and
  `Journal::finish_index_job` is gone, as a job now records its own result.
  `ozzy-runtime`'s `RecoveryOpen` gained `Withdraw`.

### Changed

- Segment indexes keep one 32-byte row per batch and one 20-byte row per record,
  in place of 176 bytes per record. Indexes of segments with many small records
  shrink to about a tenth, which shortens index builds and failover and lowers
  broker memory use.

### Fixed

- A broker that keeps falling behind no longer fills its disk. Each recovery
  left the old copy's segment files in place until the partition settled, which
  a copy recovering again and again never did. A copy that fell behind now
  removes them when its recovery starts. `--quarantine` still keeps them.
- Producers and consumers no longer stop for minutes while one broker's copy of
  a partition recovers. That copy could report a newer view with no leader, and
  clients then refused the healthy leader until recovery finished.
- A stalled follower or consumer, one that keeps its connection open but stops
  reading, no longer stops writes on the other brokers. Publications refused
  for over a second now drop and repair over PEER, and small control frames
  (votes, commits, replies) no longer hold shard budget while queued for a
  stalled peer.
- Sealing a segment of many small records no longer fails its index build.
  The failure was silent until a later index lookup stopped the partition, and
  each failed build left its files in `staging/` until the next restart.
- Failed background index builds now log a warning with their cause.
- Index builds for segments of many small records write fewer staging files and
  finish sooner, which shortens failover on those partitions.
- Resent appends on a deduplicated topic no longer reload every sealed index.
  After a leader change, those reloads could outlast the SDK response timeout,
  so writers resent forever and writes stopped on every partition of that
  broker.
- A follower that falls behind on a long-lived partition no longer stops writes
  on its leader. Once retention had removed the start of the replication
  channel, the leader repeated a history check ahead of proposals and repair,
  so every partition it led stayed stuck.
- A leader no longer exits when a recovering follower fetches history while
  another follower is being repaired from disk.
- Failover no longer waits on duplicate index work. A new leader waits for a
  running index build instead of repeating it, and opens each sealed index once.
  On partitions of many small records, a three-host soak's write stall at failover
  dropped from about 30 s to about 2 s.

## [0.7.0] - 2026-10-29

### Breaking

- Journal operations, checkpoints, and segment index files carry delay
  state. Brokers refuse stores written by 0.6 (`truncated operation body`);
  format stores again. Remove an old quickstart directory.
- `ozzy_proto::append::Append`, `DecodedAppend`, and `ValidatedAppend` have
  a `due_millis` field.

### Added

- Delayed delivery: a topic with `[topics.NAME.delay]` holds records with a
  due time (`RecordInput::with_due_millis`, absolute Unix milliseconds)
  until then. Their receipts carry a schedule sequence with disposition
  `Scheduled`; the leader releases them at the next offsets in due order,
  and readers see them from then on. `max_secs` is fixed at initialization;
  `max_entries` (default 100000, at most 4294967296) bounds held records per
  partition. Held records stay on disk until released. `max_secs` may
  exceed `retention.max_age_secs`: before retention retires a segment, the
  leader copies its held records forward, about once per retention age.
- APPEND tag 2 carries one due time per record. Brokers refuse it on a
  topic without delay or with an LZ4 payload (NACK 2), with a due time past
  the maximum delay (NACK 21), with more records than the held-record limit
  (NACK 1), and back off while the partition is full (NACK 10). Brokers
  advertise at most the held-record limit as records per APPEND, so SDK
  batches fit it.
- Python SDK: `Producer.send(..., due_millis=)` schedules a record, in the
  blocking and asyncio APIs. Its receipt has disposition `"scheduled"`, and
  its `offset` is the schedule sequence.
- Java SDK: `SendOptions.withDueMillis(long)` schedules a record. Its receipt
  has disposition `Receipt.Disposition.SCHEDULED`, and its `offset()` is the
  schedule sequence.
- `ozzy quickstart` also serves topic `delayed`, which takes due times up to
  an hour ahead.

### Changed

- At the limit of 1,048,576 retry ranges per journal, a producer's new range
  drops its own oldest one and raises its retry floor, instead of refusing
  the request. A producer without a range of its own is still refused.

### Fixed

- Checkpoints fit every retry range the limit allows. A partition with many
  ranges no longer faults its journal when retention writes a checkpoint.
- A record within the SDK's limits but over the broker's fails its own
  `send` with `RecordLimits`. Before, it failed the whole partition writer
  with `Configuration`. Delay topics leave less room per record.
- Java SDK: `PendingRecord.confirmedAsync` returns a failed future for a
  failure it already knows, instead of throwing `OzzyException`.

## [0.6.0] - 2026-10-26

### Breaking

- UNSUBSCRIBE and UNSUBSCRIBED carry what they cancel: the whole
  subscription, or only the replay stream of a reader that went live. The
  broker keeps a live reader's node in the topic's grant until it cancels the
  subscription, its link session ends, or a view change fences it. Live
  readers count toward the partition's subscription bound. SDKs and brokers
  must both have this change.

### Changed

- Brokers allocate each partition's spare segment ahead, beside writes, and
  a roll waits for it. Cleanup replaces a preallocated spare with a retired
  segment, whose written blocks the next roll reuses.

### Fixed

- A device without room for another segment no longer stops the broker. The
  partition refuses new records with NACK 10 before its active segment's last
  sixteenth, holds writes that reach its end, and resumes once allocation
  succeeds. Allocation retries a second after the failure, or at once after
  cleanup.
- SDK topic readers stay on live PUB delivery. Since 0.5.0 a reader that went
  live dropped its live topic, and the broker revoked its grant, so most
  records arrived by PEER replay after the quiet refresh, about ten times
  later. A reader now renews its live SUBSCRIBE only after a reset or a quiet
  refresh, not with every replay.

## [0.5.0] - 2026-10-26

### Breaking

- A broker's reader PUB admits a live topic only to a SUB whose routing
  identity is a client node holding a subscription to that partition, and
  only for the exact group and incarnation topic. Bare group and empty
  prefixes are refused, so a SUB that reads the live stream without a
  SUBSCRIBE receives nothing. SDK readers send their node ID and join the
  live topic after SUBSCRIBED. The node ID is a claim, not authentication.
- A broker's reader PUB closes a connection that still holds a live topic
  one to two seconds after its node's subscription ended. The SUB
  reconnects, and admission checks its replayed SUBSCRIBEs. SDK readers
  cancel the topic when they unsubscribe.
- A broker's follower PUB admits only configured peer brokers, which now
  send their node ID.
- The re-exported `Context` and `Endpoint` come from the omq-tokio 0.32
  release instead of 0.31.

### Added

- Telemetry counts SUBSCRIBEs the reader and follower PUBs refused
  (`reader_subscription_rejected`, `follower_subscription_rejected`), reader
  PUB connections closed for keeping a revoked topic
  (`reader_subscription_revoked`), and lost reader PUB monitor events
  (`reader_subscription_lag`), after which the broker reloads every
  connection's subscriptions from the socket.

### Changed

- Brokers and SDK links follow connections through the socket's connection
  generation instead of monitor events, which can drop. A broker admits
  input only from a peer's current connection; input from a connection it
  has not tracked yet waits for the next connection snapshot instead of
  being dropped.

### Fixed

- A follower no longer exits with "replica flow history mismatch" after a
  leader change. A PREPARE that arrived right after its new view activated
  was staged in the old view's receipt; the leader now repairs it instead.

## [0.4.0] - 2026-10-22

### Breaking

- A topic's `retention.max_bytes` may cover at most 224 segments, seven
  eighths of the 256-segment partition limit. A larger target filled the
  partition before retention started.
- The re-exported `Context` and `Endpoint` come from the omq-tokio 0.31
  release instead of a 0.29 Git revision.

### Changed

- A partition manifest publication reads only the headers of segments it adds
  or changes, not every selected segment. Segment rolls, packing, retention,
  and view changes no longer cost four file operations per selected segment;
  a view change over many segments on slow disks finishes in time.
- Journal scans read up to one I/O chunk (at most 64 KiB) at a time, not one
  write group. A view-change promise, restart replay, index build, or
  retention scan over 4 KiB groups takes 16 times fewer reads.
- A disk-quorum election whose next leader withdraws into checkpoint recovery
  ends when that broker's recovery requests arrive, not at the doubled
  election deadline. A complete cluster restart with an expired copy serves
  about 4 s sooner.
- Improve small-record producer admission and compressed APPEND validation.
  Release binaries use ThinLTO.
- Rust SDK `confirmed()` waits wake only for their own record, so many
  concurrent observers no longer wake each other on every confirmation.
- Python SDK asyncio wakeups never take the GIL on SDK or transport threads;
  one notifier per event loop resumes woken tasks, so concurrent confirmation
  waits scale linearly.
- Python SDK records copy payloads on delivery; retained records no longer hold
  Rust receive frames. Bytearray and memoryview inputs are copied once.
- Python SDK blocking calls lease their handle while waiting, so an overlapping
  call from another thread raises `BusyError`. Per-call fork checks no longer
  issue a system call.
- Python `flush` and Java `flushAsync` no longer hold the producer while
  waiting; sends may continue.
- Python and Java clients open producers and consumers concurrently from
  several threads or tasks instead of rejecting overlapping opens.
- Java multipart sends use the FFM fast path, and results ready during the
  call complete without a common-pool handoff. Blocking waits complete their
  own futures, and pending handles release in one native call per group.
- Java pending records share bounded native cleanup groups, reducing per-record
  allocation and reference-processing costs while preserving independent observers.
- Python SDK ready operations avoid GIL handoffs and per-call waker allocation.
  Single-buffer sends avoid intermediate payload buffers; confirmation IDs are
  formatted only when requested.
- Python SDK receive record/part limits are independent of producer batching,
  defaulting to 2,048 each so larger raw publications avoid unnecessary replay.

### Added

- Python SDK blocking `send`, `flush`, `confirmed`, and `next` accept a
  `timeout` in seconds and raise `TimeoutError`; nothing is admitted or
  consumed by a timeout.
- Java 22+ producer and consumer SDK over the shared Rust SDK, with blocking
  and cancellable CompletableFuture APIs, explicit routing, multipart buffers,
  confirmations, identity resume/takeover, checkpoints, reader statistics, and
  raw/LZ4 payloads and LZ4 transport.
- Python consumer statistics for live deliveries, replayed records, and gaps.
- Python 3.12+ SDK with blocking and asyncio producers and consumers over the
  Rust SDK, including explicit partitions, confirmations, producer resume,
  multipart records, and consumer checkpoints.
- Python SDK raw or adaptive LZ4 payload compression and OMQ `lz4+tcp://`
  transport support.
- Configurable Python SDK reader queue window, defaulting to 32 messages
  to absorb bursts without unnecessary stream repair.
- Optional per-broker ingress and egress byte limits under `topology.omq`.
  Rates and bursts are shared across broker sockets and OMQ I/O threads;
  exhaustion backpressures network traffic. IPC and inproc are exempt.
- `SharedTopicWriter::send_to_partition` writes to an exact numeric partition
  through the existing admission, batching, retry, and confirmation path.
  Unknown numbers return `TopicWriterError::UnknownPartition` before admission.

### Fixed

- A partition whose journal reaches its 256-segment limit no longer stops.
  Near the limit it refuses new records with NACK 10 (retry after backoff),
  then producer opens and consumer progress. Trims and retention policy
  changes still pass. A replica that fills anyway holds its writes until a
  pack or a retirement frees a segment.
- A follower that writes smaller groups than its leader no longer fills its
  journal first and stalls the partition. A replica low on segments packs a
  run of sparse sealed segments into one in the background, reading and
  writing at most 8 MiB at a time.
- A disk-quorum replica that missed a long history while cut off no longer
  keeps the other two from electing a leader when the old one fails. Its
  catch-up in the view change outlasted every election timeout and restarted
  in each new view; history transfer and installation progress now extend
  the view. One history scan now checks both the copy's commit and its
  accepted prefix, so the catch-up moves the missed history at most twice,
  not three times.
- A view change no longer faults a replica's journal worker with "selected
  manifest segments limit exceeded" when the installed history needs more
  segments than are left. Installation packs sparse sealed segments at the
  limit instead.
- A restarted disk-quorum broker that leads the next view no longer fetches
  every operation since the previous view change again. Its last published
  commit can be that old after a power loss; installation now keeps the
  accepted history the election verified, up to the selected commit.
- After a whole-cluster power loss, disk-quorum followers no longer fetch
  every operation since the last view change again. Each segment roll now
  also publishes the applied commit, so a restart fetches only the history
  since its last roll. A restarted replica's installation replays only after
  the state its reopen rebuilt, not from its checkpoint. A simulated power
  loss serves again after 1.7 s instead of 6.3 s.
- A disk-quorum leader whose disk stalls now hands over to the two healthy
  brokers after about 2 s. A stalled sync or maintenance step held new
  writes back, so no admitted write was outstanding and nothing timed out;
  the partition stopped until the disk recovered. Only a device that
  completes no job stalls; a long command on a slow disk does not. A broker
  still waiting on its own promise also no longer votes to leave a view at
  its election deadline; with one peer's timeout, that ended views the
  healthy pair was installing. A promise that outlasts the election timeout
  no longer ends the view as soon as it lands.
- A disk-quorum broker that returns after a partition no longer ends the
  view the other two lead. They kept each other's requests to leave it from
  before the view was ready, so the returning broker's request completed a
  quorum. A peer's request now lapses one primary timeout after it last
  arrives.
- A disk-quorum backup that installs a new view no longer fetches its missed
  history twice. It first looked up its own commit in the new leader's
  history, which moved the same operations; the installation transfer now
  checks that commit itself.
- Disk-quorum view changes after a long history finish within the election
  timeouts instead of retrying elections forever. A backup checks the new
  leader's history from its own commit point, not from the first operation;
  installation replays only after the replica's committed state, and the
  promise reads only the segments holding its positions.
- Sealed segment indexes are built in the background after each roll. View
  changes, identity refreshes, and retry lookups no longer build them, twice
  scanning each segment, while the partition admits nothing.
- Identity lookups across more than four sealed segments no longer reread an
  index file for every replayed operation.
- A history fetch from a predecessor the source does not hold no longer stops
  the serving partition; it answers `HISTORY_RETIRED` with its boundary.
- A disk-quorum leader whose retention turn came due while a proposal waited
  to start no longer leaves it waiting for the 100 ms safety sweep, and no
  longer spends an empty round on every visit while the proposal cannot
  start. Both counted as `partition_sweep_progress`.
- A disk-quorum follower that refuses a proposal left from its time as leader
  no longer leaves a due retention turn waiting for the safety sweep. Neither
  does a leader that drops a canceled or stale waiting proposal.
- Brokers retire producer sessions with no open or append for the topic's
  `producer_idle_secs` (default 7 days). Each new writer adds a session to
  every partition it writes, so the table used to fill at about one million
  and then refuse new writers. A retired session's retry results go with it;
  resuming its identity starts a new session with fresh sequences.
- A consumer-group partition that moves again before its new owner activates
  it now waits for the member that still owns it, up to the drain deadline.
  The next owner could start while the original owner was still draining,
  which redelivered records that member had not yet acknowledged.
- A broker no longer stops serving when its connection monitor drops events,
  for example during a burst of short client connections. It rebuilds its
  connection state from the socket instead.
- SDK broker links no longer fail with "SDK transport monitor lost events"
  after a stall during broker reconnects. They rebuild each link's connection
  from the socket instead.
- A Python SDK timeout too large for the system clock waits without a deadline
  instead of raising `PanicException`.
- A disk-quorum leader whose retention turn came due while an operation waited
  for a lagging follower no longer stalls the partition. The turn also held
  history replay and donor work, so once the other follower failed the
  operation never committed and the failed broker never recovered.
- A disk-quorum replica that changed views while a received suffix waited for
  memory or deduplication capacity no longer loses that suffix's arena. The
  loss could stall the partition's next view installation or history replay.
- A disk-quorum follower no longer fails a deduplicating partition with
  "deduplication identity capacity exhausted" when one received suffix holds
  both the commit that frees identity capacity and the appends that reuse it.
  It now validates the suffix's first operation alone and the rest after that
  operation applies.
- Python SDK handle destruction releases the GIL while joining native threads,
  preventing a shutdown deadlock with asyncio wakeups.
- Java SDK futures complete exceptionally instead of waiting forever when a
  native result cannot be delivered.
- Java `orTimeout` and `completeOnTimeout` no longer block the JVM-wide timer
  thread while a canceled native operation returns its lease. Client close no
  longer joins threads on the shared binding executor.

## [0.3.0] - 2026-10-17

### Breaking

- `ozzy_proto::reader::decode_owned_records` and `decode_owned_publication`
  take no decode buffer. LZ4 records of one delivery share one fresh
  allocation of decoded bytes.

### Changed

- An idle broker no longer wakes its dispatcher every 10 ms. The broker
  handshake retry timer runs only while a handshake is unfinished.

## [0.2.0] - 2026-10-16

### Breaking

- `BrokerLinks::routes` is async. The SDK owner thread registers the topic,
  so routing state needs no lock shared with application threads.
- The re-exported `Context` and `Endpoint` come from omq-tokio 0.29 instead
  of 0.25.
- Segment group seals record a durable mark: the highest group already durable
  when the group was prepared. Segments written by earlier builds no longer
  validate; format stores again.
- `TransportLimits` has a `publication_messages` field that bounds PUB and
  SUB queues; `send_messages` and `receive_messages` bound PEER only.
- `TransportLimits` has a `peers` field: the most connections one PEER socket
  admits. Brokers set twice their clients, brokers, and repair aliases.
- Telemetry event `replica_publication_send_drop` is now
  `replica_publication_send_wait`: a full follower PUB socket keeps the frame
  and sends it once it has space.
- Replicated-persisting mode is removed; three-broker clusters confirm by
  disk quorum. `MEMORY_VOTING` files, `QuorumPolicy`, and
  `ConfigurationRecord::with_policy` are gone.
- Topics no longer take `confirmation`: `cluster.mode` fixes it (`single`
  confirms local durable, `three` by disk quorum). `ozzy_config::Confirmation`
  and `TopicIdentity::confirmation` are removed, so provision identities
  again. `DeploymentMode::policy` gives a mode's wire policy.
- Policy IDs are 1 (local durable) and 2 (disk quorum). `PREPARE_OK` has no
  evidence byte, and the replicated `CONFIGURATION` record has no policy
  byte; format stores again.
- `TopicRecord::payload` is a `RecordPayload` instead of a `SmallVec`. It
  holds one part directly and more parts in one boxed slice, 32 bytes instead
  of 72, and derefs to `[Bytes]`.

### Added

- Optional per-topic first-wins deduplication with bounded identity windows.
- Durable consumer-group progress with individual acknowledgments and cumulative
  broker confirmations.
- `GroupReader` for automatic consumer groups: membership, sticky partition
  assignment, cooperative handoff, and resume from persisted cursors.
- `TopicReader::try_next` returns a record that is ready without waiting, so
  an application drains buffered records without an await per record.
- Optional shard and disk-worker telemetry with thread-owned OMQ PUB sockets,
  a shared IPC SUB collector, and bounded diagnostic logs.
- `Broker::ready` resolves once every local partition has recovered and either
  bootstrapped as leader or observed a remote leader.
- Telemetry counts leader proposals deferred behind unconfirmed originals or
  capacity, and journal work held for its owner, payload memory, or settled writes.
- Telemetry counts dispatcher commands, sends, refused destinations, and paused
  or dropped input, and SDK writers retrying unanswered APPENDs.
- Telemetry counts follower receive refusals by cause: full receive ledger,
  full pipeline window, or full queued arena.
- Telemetry logs the error that fences a replica journal worker, so a worker
  that reports only "faulted" still names its cause.
- `limits.max_clients` sets how many SDK link owners a broker admits, 128 by
  default instead of a fixed 32. Telemetry counts and logs each HELLO dropped
  at the limit.
- `BrokerLinks::inspect_group` and `BrokerLinks::delete_group`. Deletion fences
  the group's members on every partition and frees its name; readers of a
  deleted group stop with `GroupReaderError::Deleted`.
- Brokers and `BrokerLinks` accept `lz4+tcp://` endpoints with the
  `lz4-transport` feature. A deployment uses it for every endpoint or none.
- Brokers and `BrokerLinks` accept `zstd+tcp://` endpoints with the
  `zstd-transport` feature, under the same all-or-none rule.
- Telemetry counts retention progress: deferred turns, turns waiting for an
  earlier retirement, proposed floors, started and installed retirements, and
  removed unselected storage objects.
- Telemetry times the storage cleanup pass of a retention turn
  (`retention_cleanup`).
- Optional broker `admin` endpoint (`ipc://` or `inproc://`) for an admin
  console. It answers broker facts, event counters per thread, broker links
  and connected clients, and each local partition's replication status and
  committed state: record offsets, retention policy and revision, segments,
  dedup fill, consumer groups, and their cursors, plus the process's recent
  diagnostics. It deletes consumer groups on request. It has no
  authentication yet.
- `ozzy_telemetry::threads()` returns each live thread's event values by
  thread name.
- `ozzy_telemetry::recent_logs()` returns the process's last 64 diagnostics,
  kept whether or not telemetry publishes.
- Telemetry counts existence probes that find a path absent or present
  (`io_probe_missed`) apart from storage errors (`io_failed`).
- `ozzy-tui` (crate `ozzy-ui`), a terminal console of one broker's admin
  endpoint: broker, cluster, and link facts; partitions with record offsets,
  commit and record rates, segments, dedup fill, and retention; replication
  progress and follower lag (three-broker clusters only); consumer groups
  with members and cursor lag; event counters per thread with rates; recent
  broker logs. Keys and mouse clicks pick screens, panes, and rows. `d`
  deletes the selected consumer group after a `y`.
- Telemetry counts reader publications that waited for space in the
  broker's full PUB socket (`reader_publication_send_wait`), as it does for
  followers.
- `TopicReaderStats::live_gaps` counts live publications that arrived past a
  gap and moved the reader to replay.
- `ozzy_broker::check_partition_limits` derives each local partition's
  journal bounds as startup does. `validate`, `check`, and every provisioning
  command run it.
- `ozzy quickstart DIR` provisions one single-mode broker on loopback in a
  new directory and serves it. Later runs on the same directory serve its
  stores again and never format them. `--config` is optional for it only.

### Changed

- A new segment, from a roll or from the log a new view installs, takes the
  partition's spare (`segments/spare.log`) when there is one. Cleanup keeps
  one unselected segment file as the spare instead of unlinking it. Appends
  then overwrite written blocks instead of converting unwritten extents,
  which costs a metadata commit per `O_DSYNC` write on XFS. A byte-limited
  partition can use one segment more than `max_bytes` on disk.
- `format` writes zeros once where a store's first appends land: segment 1
  of a local store, or a spare in a replicated store, whose first election
  installs its log into a new segment. That is up to 128 MiB per partition.
  Fixed-load p50 for 128 B records: disk quorum 4.6 to 3.3-3.5 ms at 100
  records/s, 9-10 to 5.1-5.5 ms at 1k/s, and 12.6 to 10.5 ms at 10k/s;
  single durable 2.9 to 2.1 ms, 2.1 to 1.2 ms, and 5.4 to 2.9 ms.
- Recovery ends an active segment's log at its first invalid group and
  accepts any bytes after it, such as groups from an earlier use of the
  file. It overwrites the seals of later groups of this use instead of
  zeroing the rest of the file. Sealed segments are read only up to their
  sealed length, and opening reads the whole active segment file, up to
  `segment_bytes`.
- Partitions publish `DURABLE` after 20 ms with no write in flight or after
  half a window of writes, instead of after every write, where it competed with
  writes for the disk. Fixed-load p50 for 128 B records: disk quorum 16 to
  9-10 ms at 1k records/s and 15.7 to 12.6 ms at 10k/s; single durable 2.6 to
  2.1 ms and 6.6 to 5.4 ms.
- Disk-quorum votes and single-durable confirmations leave when the `O_DSYNC`
  write completes instead of after the separate `DURABLE` publication, which
  now follows off that path. Fixed-load p50 for 128 B records: single durable
  3.7 to 2.7 ms at 100 records/s and 8.0 to 6.6 ms at 10k/s; disk quorum 5.6
  to 4.7 ms and 17.6 to 15.7 ms.
- Recovery refuses a damaged active-segment group that a later valid group
  marks durable, since that write had completed. A damaged group no later
  group marks still ends the log, as an unfinished write.
- Broker threads have slash names: `ozzy/dispatch`, `ozzy/shard/N`,
  `ozzy/disk/N`, `ozzy/disk/pN`, `ozzy/disk/aio`, `ozzy/admin`, `ozzy/drain`,
  and OMQ's `ozzy/omq/IO/N`, matching the SDK's `ozzy/sdk` and `ozzy/omq`.
- Retention removes unselected segments, indexes, checkpoints, and manifests in
  a job beside later writes. The partition stops only to capture its selection,
  instead of holding its journal for each pass, about 80-110 ms on average and
  up to 0.5 s at p99 on disk, which also delayed follower progress. A pass after
  a metadata-only publication removes old manifests alone.
- Deduplication keeps accepted-only and per-batch identity rows in a small
  table and moves them into the full reservation only while they outgrow it.
  Both tables had the full worst-case size, so every probe of a few hundred
  rows missed cache. Index work per unique record fell by about half, and
  inproc 160k attempts/s acknowledgment p50 from 23.6 to 22.3 ms.
- A partition confirms consumer-group progress updates that arrive while one
  is in flight together in its next proposal, up to 16 group cursors. With 20
  groups at 800 records/s, producer acknowledgment p50 fell from about 99 to
  57 ms on disk quorum, and each update still gets its own reply.
- Retirement encodes, writes, and reads back its checkpoint and scans the
  retired prefix in a job beside later writes. The partition stops only to
  capture state and identity rows in a settled turn and for one manifest
  publication between writes, instead of about a second per retired segment
  under load.
- Retirement checks a segment the broker rolled against the record floors from
  the record ends its read index held at roll, instead of reading and hashing
  the whole segment. Only segments sealed before the broker started are still
  scanned.
- Retention planning takes a sealed segment's record end and newest append time
  from its read index at roll, instead of scanning the whole segment while the
  partition admits nothing. Age retention of sealed segments ignores batches
  that stored no records, as it already did for the active segment.
- Retirement narrows control-identity coverage to the retained history instead
  of rebuilding it. The rebuild indexed every surviving sealed segment while
  the partition admitted nothing, for seconds per retirement under load.
- Retention turns repeat storage cleanup only after a manifest publication,
  while unselected objects remain, or once a pinned one is released, instead
  of on every settled turn. Each pass lists directories behind data writes
  while the partition admits nothing.
- Durable consumer progress no longer claims a control identity; a retry
  resolves by its cumulative cursor and assignment fence. Progress validation
  no longer waits for the partition's earlier writes to settle, and progress
  no longer fills the identity overlay, so many consumer groups slow
  producers far less.
- Writers accept an APPENDED range that spans consecutive in-flight requests
  when its request ID names one of them, as the protocol allows.
- Other producers keep appending while a redundant producer's duplicate waits
  for its unconfirmed original. Only that producer's later appends queue behind
  it, instead of every append to the partition.
- Deduplicating partitions commit their whole identity-index reservation when
  the index is created, so admission takes no first-touch page faults.
- Replicas decode APPEND bodies once during admission instead of also decoding
  them to look for control identities they cannot carry.
- Telemetry reads the clock once per 64 recorded operations instead of on every
  counter update, so quiet threads publish less often than every 20 ms.
- `ShardContext::shutdown` and `FrontendContext::shutdown` are
  `ozzy_io::signal::CloseSignal` (`close`, `closed`, `is_closed`). The broker's
  own `Shutdown` type is gone.
- Input that reaches a partition at the end of a shard turn wakes the shard
  instead of waiting for its 2 ms timer sweep, and proposals queue on the
  partition's thread instead of through a cross-thread channel. Inproc
  acknowledgment p50 fell from 21.4 to 20.7 ms at 160k attempts/s and from 14.1
  to 13.4 ms at 2000 attempts/s.
- Broker shards sleep until the earliest partition timer instead of waking every
  2 ms. Each turn visits only the partitions that were woken or whose timer is
  due, plus a sweep of every partition each 100 ms as a safety net. Telemetry
  counts `partition_sweep_progress` when only the sweep found work.
- Telemetry events are thread-owned atomics. `ozzy_telemetry::totals()`
  combines every thread's values, including exited threads, by each event's
  `Kind`: count, peak, or gauge. Events always count on every thread; stage
  timing and PUB snapshots stay opt-in. Journal read, write, delivery,
  progress, and dedup counters are telemetry events; the `storage-metrics`
  feature and its process-wide counters are gone.
- A partition takes no new appends while its framed reader publication waits
  for the broker's publication slot, so intake cannot run ahead of live
  delivery on a busy core. Single-broker saturation delivery p99 for 128 B to
  8 KiB records fell from 68-99 ms to 48-63 ms.
- SDK readers keep raw payloads as slices of the received frame and give a
  decompressed delivery one shared owner, instead of allocating an owner per
  record. At disk-quorum saturation, reader allocations fell from about 211k
  to 5k per second.
- Broker PEER sockets queue up to 1024 messages per connection instead of 64,
  capped by OMQ at 16 MiB or one maximum message, whichever is larger. Reader
  and follower PUB/SUB queues stay at 64 messages, since SUB has no byte limit.
- Leaders send fewer replication packets per append. Followers report PUB
  receipt unasked, so new work no longer triggers an immediate probe, and a
  COMMIT or vote that repeats the last one sent waits for the heartbeat or
  retransmit timer. At disk quorum and 1k records/s, replication packets per
  append fell from 15.6 to 8.7, broker allocations by 22%, and broker CPU by
  about 7%.
- Broker shards take fewer turns per append. A turn takes queued input before
  it visits partitions, a partition visit repeats up to four rounds while it
  progresses or wakes itself, and freed reply slots or returned port capacity
  wake the shard only after a refused send. At disk quorum and 1k records/s,
  shard turns per append fell from about 36 to 20 and broker CPU from
  0.81-0.90 to 0.74-0.78 cores.
- A full reader or follower PUB socket on the broker keeps the frame it
  refused and sends it once OMQ reports space, instead of dropping it for
  PEER repair. That socket takes no other frame meanwhile, so the shards
  behind it hold intake.
- SDK PEER sockets accept up to 16 MiB per connection or one maximum message
  plus the reader reservation, whichever is larger. OMQ charges received
  frames to their connection until the reader drops them, so a large record
  no longer stalls the link.
- `TopicReader` spends less CPU per record. A buffered delivery reads no
  clock, raw records skip the decoder, the partition round-robin needs no
  division, and the per-record accessors and disabled stage diagnostics
  inline across crates.

### Fixed

- Let a deduplicating follower wait to validate replacement identities until it
  applies the commit that freed their capacity on the leader. A follower whose
  disk barriers or commit announcements lagged failed its partition with
  "deduplication identity capacity exhausted".
- Run record retention in every settled retention turn of a deduplicating
  topic. Under steady load identity expiry always had more work, took each
  settled turn, and never let retention retire history.
- Serve every reader subscription of a partition before its owner sleeps.
  Each poll visited 16 slots, empty ones included, and woke again only after
  progress, so with mostly empty slots a lone replay waited for unrelated
  traffic and could stall.
- Stop a writer's driver as soon as the writer fails or closes. A dropped
  writer whose input was gone kept finding its own failure as new work and
  starved every other writer on the same SDK thread, so their `close` hung.
- Reply to deduplication capacity errors with NACK 10 (retry after backoff)
  and to invalid deduplication batches with NACK 1, instead of an unknown
  outcome.
- Size a follower's pending canonical transitions and pending dedup identities
  at the two live windows it retains. A follower whose disk barriers lagged
  could accept more than it could hold unapplied and stop its partition.
- Reserve control-identity capacity only for operations that claim one. Record
  batches on deduplicating topics counted against it, so a follower with a
  small identity overlay could stop validating its staged suffix.
- Apply a follower's accepted operations when the leader announces a commit
  past them. A follower that fell behind the leader's commit with a full live
  window waited for an announcement it could accept, never released the
  window, and pinned the leader's history until the storage budget ran out.
- Let a follower retain two live windows of accepted operations beyond its
  released prefix, admitting what the leader keeps in flight beyond the commit
  it announced. A follower still persisting one window when all three brokers
  stalled together refused the leader's next window and repaired it.
- Run identity expiry in bounded steps between foreground turns instead of
  draining the partition's pipeline for a settled retention turn each time more
  identities expire. Under load the repeated drains burst the leader's live
  window and made followers refuse and repair packets.
- Size a follower's receive ledger at two live windows, so a leader that keeps
  its window full is no longer refused and repaired once the follower's
  released prefix trails the leader's applied prefix.
- Send a shard's replies to one destination in the order it produced them. The
  shard's outbound queue could hand a later reply to the dispatcher first, and a
  reply refused for capacity could be overtaken, so the SDK saw confirmations
  out of order and backed off to replay its window.
- Confirm repeated and older deduplicated IDs from the same producer with their
  original offsets and an explicit stored/duplicate receipt disposition.
- Keep deduplicated ingestion progressing through identity expiry and temporary
  payload-memory pressure, without refusing small appends based on maximum batch
  capacity.
- Bound telemetry log publication rates and background I/O threads.
- Keep consumer progress advancing after producers stop by releasing older
  cached replication packets that retain bounded control arenas.
- Retry consumer-group activation without waiting for the next heartbeat.
- Release revoked consumer-group sources within the local drain bound even when
  the application stops polling the reader.
- Rejoin fenced consumer-group readers automatically from confirmed progress,
  fencing tokens from the previous membership instance.
- Wait for prior ownership evidence or the drain deadline after a consumer-group
  coordinator failover.
- Keep replicas and recovery deterministic when consumer progress covers
  records accepted in the same unconfirmed suffix.
- Stop rewriting the whole deduplication preparation table for every proposal.
- Defer background control-identity refresh until its overlay is half full. Each
  refresh stopped its partition for time proportional to the active segment.
- Shorten partition stalls from identity refresh and retention snapshots: built
  snapshots index only active-segment groups appended since the previous one,
  and index sorts yield per turn of work instead of every 64 steps.
- Keep brokers progressing under overload: the dispatcher sends a queued reply
  before admitting more shard work, and waits for send progress instead of
  retrying full destinations on every turn.
- Stop broker dispatchers from spinning on a congested peer when OMQ reports
  send progress that a retry still cannot use; such retries back off briefly.
- Start no retention or identity-expiry turn while an earlier turn's proposal
  still waits to validate. Under sustained deduplicated load the second
  proposal found the slot taken and stopped the broker shard with a panic.
- Free a retired segment's space as soon as cleanup removes it. Cached read
  handles kept up to four removed segments per partition allocated, beyond
  the byte retention limit.
- Let a restarted retained-topic copy with no stored operations ask its peers
  whether its history expired, as other restarted copies do. It used to start
  an election it could not win, which stalled the other two copies' writes
  for an election timeout before it recovered. The first election of a newly
  formatted retained partition now waits for that probe, up to 500 ms.
- Release a closed store's group lock even while a child process that the
  application is starting still holds inherited descriptors. Reopening the store
  in the same process failed as locked until the child ran exec.
- Follower shards hand the leader's `PREPARE_PUB` copies to the data path.
  The control path dropped them for lacking a link session, so every append
  reached followers only through a probe, a state reply, and a catch-up
  `PREPARE_FLOW`.
- Deduplication limits too small for a partition's identity index fail
  `validate` and provisioning with the bytes needed. `format` used to reject
  them after the identities existed.

## [0.1.1] - 2026-10-09

### Breaking

- Rename the broker executable from `ozy_broker` to `ozzy`.

### Fixed

- Keep retention running after broker restart and repeated segment retirement.
- Recover replicas safely when retention has removed different history prefixes.
- Prevent incomplete or stale donor state from being used during recovery.
- Report the first broker failure through shutdown instead of losing its cause.

## 0.1.0 - 2026-10-07

Initial release of the Ozzy broker and native Rust producer and consumer SDKs.

- Single-broker durable, disk-quorum, and replicated-persisting modes.
- Producer identity resume and explicit takeover, with broker-owned retry identity.
- Live consumption, checkpoint replay, and bounded retained history.
- OMQ transport and a shared inproc simulator with workload churn and faults.
