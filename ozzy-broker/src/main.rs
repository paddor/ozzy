//! Broker serving, configuration, and explicit storage initialization.
#![cfg_attr(
    test,
    allow(
        clippy::unwrap_used,
        clippy::expect_used,
        clippy::panic,
        clippy::unreachable,
        clippy::too_many_lines,
        clippy::too_many_arguments,
        reason = "product code is linted without cfg(test)"
    )
)]

mod log_output;
mod quickstart;

/// Shards free buffers that OMQ I/O threads and the dispatcher allocated.
/// glibc frees across threads under the owning arena's lock; mimalloc
/// returns them to the owning thread without one.
#[global_allocator]
static ALLOCATOR: mimalloc::MiMalloc = mimalloc::MiMalloc;
mod recovery;
mod serve;

use std::{
    io::Write,
    path::{Path, PathBuf},
};

use clap::{CommandFactory, Parser, Subcommand, error::ErrorKind};
use ozzy_broker::{
    CheckedConfig, StartupError, check_config, check_mounted, check_partition_limits,
    format_partition_journals, host_resources, initialize_broker_identity, initialize_identity,
    initialize_new_volumes, load_broker_identity, load_deployment, replace_broker,
};
use ozzy_config::{BrokerIdentity, ValidatedDeployment};
use ozzy_runtime::SecretKey;

#[derive(Debug, Parser)]
#[command(
    name = "ozzy",
    version = ozzy_proto::version_text(),
    about = "Ozzy broker serving and explicit deployment provisioning"
)]
struct Args {
    /// Deployment config. Every command but `quickstart` and `keygen` needs it.
    #[arg(long)]
    config: Option<PathBuf>,
    #[command(subcommand)]
    command: Command,
}

#[derive(Debug, Subcommand)]
enum Command {
    /// Provision one loopback broker in DIRECTORY once, then serve it. Later runs
    /// serve the same stores. For trying Ozzy; writes its own config.
    Quickstart {
        directory: PathBuf,
        /// Three brokers, each in a process of its own.
        #[arg(long)]
        three: bool,
    },
    /// Create a secret key in a new file that its owner alone may read, and
    /// print the public key.
    Keygen {
        #[arg(long)]
        out: PathBuf,
    },
    #[command(flatten)]
    Deployment(DeploymentCommand),
}

// Commands on an explicit `--config`.
#[derive(Debug, Subcommand)]
enum DeploymentCommand {
    /// Serve established segment journals. Never creates missing identity or history.
    Serve(ServingArgs),
    /// Serve with explicitly selected nonvoting partition recovery.
    Recover {
        #[command(flatten)]
        serving: ServingArgs,
        #[command(flatten)]
        recovery: recovery::RecoveryArgs,
    },
    /// Check deployment and this broker's effective host restrictions. No writes.
    Validate {
        #[arg(long)]
        broker: String,
    },
    /// Create shared deployment identity once. Does not initialize segment stores.
    Init {
        #[arg(long)]
        identity: PathBuf,
    },
    /// Create local volume/store bindings once, before explicit segment formatting.
    InitBroker(BrokerArgs),
    /// Bind existing device directories to this broker's persistent volumes.
    InitVolumes(BrokerArgs),
    /// Initialize absent segment journals on this broker's configured shards.
    /// A newcomer of an expansion formats them as nonvoting copies.
    Format(BrokerArgs),
    /// Turn the stopped single broker that `cluster.expanded_from` names into
    /// the first of three. Converts its stores, then replaces `--identity`.
    Expand(BrokerArgs),
    /// Make one of three brokers ready to serve after its stores were lost, on
    /// some devices or on all. It takes the records of these devices from the
    /// other two brokers, and does not vote on any before it has them.
    Replace {
        #[command(flatten)]
        broker: BrokerArgs,
        /// A device of the broker that lost its stores. Its root is an empty
        /// directory now. Repeat this for each.
        #[arg(long, value_name = "NAME")]
        device: Vec<String>,
    },
    /// Check existing identity and local topology. Missing state is never created.
    Check {
        #[arg(long)]
        broker: String,
        #[arg(long)]
        identity: PathBuf,
        #[arg(long)]
        local_identity: Option<PathBuf>,
    },
}

// One broker, the shared deployment identity, and its local store bindings.
#[derive(Debug, clap::Args)]
struct BrokerArgs {
    #[arg(long)]
    broker: String,
    #[arg(long)]
    identity: PathBuf,
    #[arg(long)]
    local_identity: PathBuf,
}

impl BrokerArgs {
    fn checked(&self, deployment: ValidatedDeployment) -> Result<CheckedConfig, StartupError> {
        check_config(deployment, &self.identity, &self.broker, &host_resources()?)
    }

    fn load(
        &self,
        deployment: ValidatedDeployment,
    ) -> Result<(CheckedConfig, BrokerIdentity), StartupError> {
        let checked = self.checked(deployment)?;
        let local = load_broker_identity(&checked, &self.local_identity)?;
        check_mounted(&checked, &local, &self.local_identity)?;
        Ok((checked, local))
    }
}

#[derive(Debug, clap::Args)]
struct ServingArgs {
    #[command(flatten)]
    broker: BrokerArgs,
    #[command(flatten)]
    trust: Trust,
}

// Why this broker may believe its peers. The deployment decides which.
#[derive(Debug, clap::Args)]
#[group(required = true, multiple = false)]
struct Trust {
    /// Secret key file of this broker, in a deployment with public keys.
    #[arg(long)]
    key: Option<PathBuf>,
    /// Native client IDs are admission identities. Transport must already be trusted.
    #[arg(long)]
    trusted_transport: bool,
}

impl ServingArgs {
    fn run(
        self,
        deployment: ValidatedDeployment,
        selections: &[ozzy_broker::RecoverySelection],
    ) -> Result<(), StartupError> {
        let key = self.trust.key.as_deref().map(SecretKey::load);
        let key = key.transpose().map_err(runtime_error)?;
        let (checked, local) = self.broker.load(deployment)?;
        runtime()?.block_on(serve::run(checked, local, key, selections))
    }
}

fn run(args: Args) -> Result<(), StartupError> {
    match (args.command, args.config) {
        (Command::Quickstart { directory, three }, None) => quickstart::run(&directory, three),
        (Command::Quickstart { .. }, Some(_)) => Args::command()
            .error(
                ErrorKind::ArgumentConflict,
                "quickstart writes its own config; omit --config",
            )
            .exit(),
        (Command::Keygen { out }, None) => keygen(&out),
        (Command::Keygen { .. }, Some(_)) => Args::command()
            .error(
                ErrorKind::ArgumentConflict,
                "a key belongs to no config; omit --config",
            )
            .exit(),
        (Command::Deployment(command), Some(config)) => run_deployment(command, &config),
        (Command::Deployment(_), None) => Args::command()
            .error(
                ErrorKind::MissingRequiredArgument,
                "--config FILE is required",
            )
            .exit(),
    }
}

fn runtime_error(error: impl std::fmt::Display) -> StartupError {
    StartupError::Runtime(error.to_string())
}

fn keygen(out: &Path) -> Result<(), StartupError> {
    let key = SecretKey::generate();
    key.create(out).map_err(runtime_error)?;
    println!("{}", key.public());
    Ok(())
}

fn run_deployment(command: DeploymentCommand, config: &Path) -> Result<(), StartupError> {
    let deployment = load_deployment(config)?;
    match command {
        DeploymentCommand::Serve(serving) => serving.run(deployment, &[]),
        DeploymentCommand::Recover { serving, recovery } => {
            serving.run(deployment, &recovery.into_selections())
        }
        DeploymentCommand::Validate { broker } => validate(&deployment, &broker),
        DeploymentCommand::Init { identity } => init(&deployment, &identity),
        DeploymentCommand::InitBroker(broker) => init_broker(deployment, &broker),
        DeploymentCommand::InitVolumes(broker) => init_volumes(deployment, &broker),
        DeploymentCommand::Format(broker) => format_journals(deployment, &broker),
        DeploymentCommand::Expand(broker) => expand(deployment, &broker),
        DeploymentCommand::Replace { broker, device } => replace(deployment, &broker, &device),
        DeploymentCommand::Check {
            broker,
            identity,
            local_identity,
        } => check_broker(deployment, &broker, &identity, local_identity.as_deref()),
    }
}

fn validate(deployment: &ValidatedDeployment, broker: &str) -> Result<(), StartupError> {
    let plan = deployment.broker_plan(broker, &host_resources()?)?;
    check_partition_limits(deployment, &plan)?;
    println!(
        "Valid: {} partitions, {} shards, {} OMQ I/O workers; broker {}",
        plan.partitions.len(),
        plan.shards.len(),
        plan.owned_omq_io_threads(),
        broker
    );
    Ok(())
}

fn init(deployment: &ValidatedDeployment, identity: &Path) -> Result<(), StartupError> {
    let initialized = initialize_identity(deployment, identity, uuid::Uuid::now_v7)?;
    println!(
        "Created shared identity {} at {}. Segment stores unchanged.",
        initialized.cluster,
        identity.display()
    );
    Ok(())
}

fn init_broker(deployment: ValidatedDeployment, args: &BrokerArgs) -> Result<(), StartupError> {
    let checked = args.checked(deployment)?;
    initialize_broker_identity(&checked, &args.local_identity, uuid::Uuid::now_v7)?;
    println!(
        "Created broker storage bindings at {}. Segment stores unchanged.",
        args.local_identity.display()
    );
    Ok(())
}

fn init_volumes(deployment: ValidatedDeployment, args: &BrokerArgs) -> Result<(), StartupError> {
    let checked = args.checked(deployment)?;
    initialize_new_volumes(&checked, &args.local_identity)?;
    println!("Initialized volume bindings for broker {}.", args.broker);
    Ok(())
}

fn format_journals(deployment: ValidatedDeployment, args: &BrokerArgs) -> Result<(), StartupError> {
    let (checked, local) = args.load(deployment)?;
    runtime()?.block_on(format_partition_journals(&checked, &local))?;
    if checked.identity.expanded_from.is_some() {
        println!(
            "Broker {} joins the expansion. Its partitions take their history from the source when it serves.",
            args.broker
        );
    } else {
        println!(
            "Initialized {} segment journals for broker {}.",
            checked.plan.partitions.len(),
            args.broker
        );
    }
    Ok(())
}

fn expand(deployment: ValidatedDeployment, args: &BrokerArgs) -> Result<(), StartupError> {
    let stores = runtime()?.block_on(ozzy_broker::expand(
        deployment,
        &args.broker,
        &args.identity,
        &args.local_identity,
        &host_resources()?,
    ))?;
    println!(
        "Expanded broker {} with {stores} configured partitions. Copy {} to the new brokers.",
        args.broker,
        args.identity.display()
    );
    Ok(())
}

fn replace(
    deployment: ValidatedDeployment,
    args: &BrokerArgs,
    lost: &[String],
) -> Result<(), StartupError> {
    let checked = args.checked(deployment)?;
    let bound = runtime()?.block_on(replace_broker(checked, &args.local_identity, lost))?;
    for device in lost.iter().filter(|device| !bound.contains(device)) {
        println!(
            "Device {device} has its volume already, and keeps the stores on it. If it is \
             lost as well, empty it and run this again."
        );
    }
    println!(
        "Broker {} is ready. Serve it, and it takes what it lost from the other two.",
        args.broker
    );
    Ok(())
}

fn check_broker(
    deployment: ValidatedDeployment,
    broker: &str,
    identity: &Path,
    local_identity: Option<&Path>,
) -> Result<(), StartupError> {
    let checked = check_config(deployment, identity, broker, &host_resources()?)?;
    if let Some(local_identity) = local_identity {
        load_broker_identity(&checked, local_identity)?;
    }
    println!(
        "Identity and placement valid: broker {}, cluster {}. Segment stores not opened.",
        broker, checked.identity.cluster
    );
    Ok(())
}

fn runtime() -> Result<tokio::runtime::Runtime, StartupError> {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(runtime_error)
}

fn main() -> std::process::ExitCode {
    match run(Args::parse()) {
        Ok(()) => std::process::ExitCode::SUCCESS,
        Err(error) => {
            let message = error.to_string();
            log_output::last(move || {
                // Without a reader of stderr there is nobody to tell.
                let _ = writeln!(std::io::stderr(), "{message}");
            });
            std::process::ExitCode::FAILURE
        }
    }
}
