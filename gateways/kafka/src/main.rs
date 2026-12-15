//! The Kafka gateway beside one broker.

use clap::Parser;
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
        compression: Compression::Raw,
        target_bytes: None,
        inflight_appends: Some(4),
        pending_bytes: Some(PENDING_BYTES),
    };
    let config = Config::new(
        settings.brokers.clone(),
        [PACKET_BYTES, PACKET_BYTES, RECORDS, PARTS, RECORDS, PARTS],
        [settings.partitions.max(1), 1, 1, 64],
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
        };
        let cluster = Cluster::new(links, settings.view(), producing)?;
        eprintln!("ozzy-kafka: serving Kafka clients on {}", settings.listen);
        let stopped = server::serve(listener, &cluster, server::Limits::default()).await;
        Err(stopped.map(|never| match never {})?)
    })
}
