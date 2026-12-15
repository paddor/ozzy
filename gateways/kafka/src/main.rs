//! The Kafka gateway beside one broker.

use clap::{Parser, ValueEnum};
use ozzy::{
    BrokerLinks, RetryPolicy, WriterRuntime,
    client::{Batching, Compression, Config},
    deployment::Deployment,
};
use ozzy_kafka::{Settings, cluster::Cluster, server, writers::Producing};
use std::{path::PathBuf, process::ExitCode, time::Duration};

#[derive(Debug, Parser)]
#[command(
    name = "ozzy-kafka",
    about = "Kafka protocol gateway beside one Ozzy broker"
)]
struct Args {
    /// Deployment config.
    #[arg(long)]
    config: PathBuf,
    /// Shared identity file.
    #[arg(long)]
    identity: PathBuf,
    /// Name of the broker this gateway runs beside.
    #[arg(long)]
    broker: String,
    /// Accept that Kafka clients and brokers are reached without
    /// encryption or authentication. Required: the gateway has neither.
    #[arg(long)]
    trusted_transport: bool,
    /// How the gateway's APPENDs are stored. Kafka producers may compress
    /// their batches either way; the gateway decodes them.
    #[arg(long, value_enum, default_value_t = Stored::Lz4)]
    compression: Stored,
}

/// APPEND payload codecs.
#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
enum Stored {
    /// Uncompressed.
    Raw,
    /// LZ4 when that is smaller.
    Lz4,
    /// Zstd when that is smaller.
    Zstd,
}

/// Largest APPEND packet and record the gateway's links carry.
const PACKET_BYTES: usize = 1024 * 1024;

/// Records one APPEND or one delivery carries.
const RECORDS: usize = 1024;

/// Parts one APPEND or one delivery carries: a Kafka record is kept as
/// three, so fewer would cut every packet short.
const PARTS: usize = 3 * RECORDS;

/// Unconfirmed bytes one topic's writer holds before its producers wait.
const PENDING_BYTES: usize = 64 * 1024 * 1024;

/// Most bytes one Kafka batch takes decoded.
const BATCH_BYTES: usize = 8 * 1024 * 1024;

/// Most records in one Kafka batch.
const BATCH_RECORDS: usize = 32 * 1024;

/// Partition readers the gateway keeps open at once, over every
/// connection. Fetch and `ListOffsets` take them.
const READERS: usize = 1024;

/// Messages each reader queues per broker. A reader holds at most twice
/// as many frames, plus five.
const READER_QUEUE: usize = 4;

/// Decoded batch bytes the gateway holds until their records are
/// confirmed.
const DECODED_BYTES: usize = 64 * 1024 * 1024;

fn main() -> ExitCode {
    let args = Args::parse();
    match run(&args) {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("ozzy-kafka: {error}");
            ExitCode::FAILURE
        }
    }
}

fn run(args: &Args) -> Result<(), Box<dyn std::error::Error>> {
    if !args.trusted_transport {
        return Err("plaintext Kafka and broker links need --trusted-transport".into());
    }
    let deployment = Deployment::load(&args.config, &args.identity)?;
    let settings = Settings::new(&deployment, &args.broker)?;
    let batching = Batching {
        compression: match args.compression {
            Stored::Raw => Compression::Raw,
            Stored::Lz4 => Compression::Lz4,
            Stored::Zstd => Compression::Zstd,
        },
        target_bytes: None,
        inflight_appends: Some(4),
        pending_bytes: Some(PENDING_BYTES),
    };
    // Subscriptions are partitions times consumers. Twice the readers
    // leaves room for those still closing.
    let partitions = settings.partitions.max(1);
    let consumers = (2 * READERS).div_ceil(partitions);
    let config = Config::new(
        settings.brokers.clone(),
        [PACKET_BYTES, PACKET_BYTES, RECORDS, PARTS, RECORDS, PARTS],
        [partitions, 1, consumers, READER_QUEUE],
        Duration::from_secs(5),
        batching,
    )?;
    let runtime = config.codec(WriterRuntime::new()?);
    let worker = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    worker.block_on(async {
        let listener = tokio::net::TcpListener::bind(&settings.listen).await?;
        let links = BrokerLinks::connect(&runtime, config.links).await?;
        let producing = Producing {
            writer: config.writer,
            retry: RetryPolicy::default(),
            topics: 1024,
            wait: Duration::from_secs(30),
            batch_bytes: BATCH_BYTES,
            batch_records: BATCH_RECORDS,
            decoded_bytes: DECODED_BYTES,
        };
        let cluster = Cluster::new(links, settings.view(), producing, READERS)?;
        eprintln!("ozzy-kafka: serving Kafka clients on {}", settings.listen);
        let stopped = server::serve(listener, &cluster, server::Limits::default()).await;
        Err(stopped.map(|never| match never {})?)
    })
}
