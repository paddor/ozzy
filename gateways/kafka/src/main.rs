//! The Kafka gateway beside one broker.

use clap::{Parser, ValueEnum};
use ozzy::{client::Compression, deployment::Deployment};
use ozzy_kafka::{Settings, gateway::Gateway};
use std::{path::PathBuf, process::ExitCode};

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
    let compression = match args.compression {
        Stored::Raw => Compression::Raw,
        Stored::Lz4 => Compression::Lz4,
        Stored::Zstd => Compression::Zstd,
    };
    let worker = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    worker.block_on(async {
        let listener = tokio::net::TcpListener::bind(&settings.listen).await?;
        let gateway = Gateway::connect(&settings, compression).await?;
        eprintln!("ozzy-kafka: serving Kafka clients on {}", settings.listen);
        let stopped = gateway.serve(listener).await;
        Err(stopped.map(|never| match never {})?)
    })
}
