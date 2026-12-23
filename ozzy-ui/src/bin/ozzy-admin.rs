//! Administration of a running deployment from the command line.

use clap::Parser;
use ozzy::admin::Admin;
use ozzy_ui::{commands::Command, connect::Connect};
use std::process::ExitCode;

#[derive(Debug, Parser)]
#[command(
    name = "ozzy-admin",
    about = "List and change topics, consumer groups, and principals of a running deployment"
)]
struct Args {
    #[command(flatten)]
    connect: Connect,
    #[command(subcommand)]
    command: Command,
}

async fn run(args: Args) -> Result<String, String> {
    let address = args.connect.address()?;
    let endpoint = address.endpoint.clone();
    let admin = Admin::connect(&ozzy::Context::current(), address).await;
    let admin = admin.map_err(|error| format!("{endpoint}: {error}"))?;
    let answer = args.command.run(&admin).await;
    admin.close().await;
    answer
}

fn main() -> ExitCode {
    let args = Args::parse();
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build();
    let answer = match runtime {
        Ok(runtime) => runtime.block_on(run(args)),
        Err(error) => Err(error.to_string()),
    };
    match answer {
        Ok(text) => {
            print!("{text}");
            ExitCode::SUCCESS
        }
        Err(error) => {
            eprintln!("ozzy-admin: {error}");
            ExitCode::FAILURE
        }
    }
}
