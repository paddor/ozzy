//! The Kafka gateway beside one broker.

use clap::Parser;
use ozzy::deployment::Deployment;
use ozzy_kafka::Settings;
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
}

fn main() -> ExitCode {
    let args = Args::parse();
    let settings = Deployment::load(&args.config, &args.identity)
        .map_err(Into::into)
        .and_then(|deployment| Settings::new(&deployment, &args.broker));
    match settings {
        Ok(settings) => {
            println!("listen {}", settings.listen);
            for (node, address) in &settings.gateways {
                println!("gateway {node} {address}");
            }
            for broker in &settings.brokers {
                println!("broker {} {}", broker.node, broker.endpoint);
            }
            eprintln!("ozzy-kafka: settings are valid; this build serves no Kafka requests");
            ExitCode::from(2)
        }
        Err(error) => {
            eprintln!("ozzy-kafka: {error}");
            ExitCode::FAILURE
        }
    }
}
