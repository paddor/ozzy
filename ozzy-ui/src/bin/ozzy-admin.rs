//! Administration of a running deployment from the command line.

use clap::Parser;
use ozzy_ui::{
    Severity,
    commands::{Answer, Brokers, Command},
    connect::{Connect, Endpoints},
};
use std::process::ExitCode;

#[derive(Debug, Parser)]
#[command(
    name = "ozzy-admin",
    version = ozzy_proto::version_text(),
    about = "Check a running deployment, and list and change its topics, consumer groups, and principals"
)]
struct Args {
    #[command(flatten)]
    connect: Connect,
    /// Print JSON.
    #[arg(long, global = true)]
    json: bool,
    #[command(subcommand)]
    command: Command,
}

async fn run(connect: Connect, command: Command) -> Result<Answer, String> {
    let Endpoints { brokers, reader } = connect.endpoints()?;
    let brokers = Brokers::connect(&ozzy::Context::current(), brokers).await?;
    let brokers = brokers.reading(reader);
    let answer = command.run(&brokers).await;
    brokers.close().await;
    answer
}

fn main() -> ExitCode {
    let args = Args::parse();
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build();
    let answer = match runtime {
        Ok(runtime) => runtime.block_on(run(args.connect, args.command)),
        Err(error) => Err(error.to_string()),
    };
    match answer {
        Ok(answer) => {
            print!("{}", answer.show(args.json));
            match answer.worst {
                None => ExitCode::SUCCESS,
                Some(Severity::Warning) => ExitCode::from(1),
                Some(Severity::Critical) => ExitCode::from(2),
            }
        }
        Err(error) => {
            eprintln!("ozzy-admin: {error}");
            ExitCode::FAILURE
        }
    }
}
