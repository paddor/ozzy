//! The Kafka gateway beside one broker.

use clap::{Parser, ValueEnum};
use ozzy::{SecretKey, client::Compression, deployment::Deployment};
use ozzy_kafka::{Settings, gateway::Gateway, tls::Files};
use std::{error::Error, num::NonZeroUsize, path::PathBuf, pin::pin, process::ExitCode};

/// Frees buffers that SDK owner and OMQ I/O threads allocated, as in the
/// broker: glibc frees across threads under the owning arena's lock.
#[global_allocator]
static ALLOCATOR: mimalloc::MiMalloc = mimalloc::MiMalloc;

#[derive(Debug, Parser)]
#[command(
    name = "ozzy-kafka",
    version = ozzy_proto::version_text(),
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
    /// Secret key file of this gateway, in a deployment with public keys.
    /// On a trusted network, Kafka clients act with the rights of this key.
    #[arg(long)]
    key: Option<PathBuf>,
    /// Certificate file (PEM) for TLS, with those that lead to its root. Kafka
    /// clients then sign in as users: principals with a password.
    #[arg(
        long,
        requires = "tls_key",
        required_unless_present = "trusted_transport"
    )]
    tls_cert: Option<PathBuf>,
    /// Private key file (PEM) of the certificate.
    #[arg(long, requires = "tls_cert")]
    tls_key: Option<PathBuf>,
    /// Accept Kafka clients without encryption or authentication, and without
    /// `--key` the brokers too.
    #[arg(long, conflicts_with = "tls_cert")]
    trusted_transport: bool,
    /// How the gateway's APPENDs are stored. Kafka producers may compress
    /// their batches either way; the gateway decodes them.
    #[arg(long, value_enum, default_value_t = Stored::Lz4)]
    compression: Stored,
    /// Threads that serve Kafka connections. Each connection stays with
    /// one; consumer groups keep a thread of their own.
    #[arg(long, default_value_t = NonZeroUsize::MIN)]
    workers: NonZeroUsize,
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

/// Let this process open as many files as the system allows it. Services and
/// shells start with 1024, and each worker takes that many connections.
#[cfg(target_os = "linux")]
fn raise_open_files() -> std::io::Result<()> {
    use rustix::process::{Resource, Rlimit, getrlimit, setrlimit};
    let limit = getrlimit(Resource::Nofile);
    if limit.current != limit.maximum {
        let raised = Rlimit {
            current: limit.maximum,
            ..limit
        };
        setrlimit(Resource::Nofile, raised)?;
    }
    Ok(())
}

fn run(args: &Args) -> Result<(), Box<dyn Error>> {
    #[cfg(target_os = "linux")]
    raise_open_files()?;
    let deployment = Deployment::load(&args.config, &args.identity)?;
    let key = args.key.as_deref().map(SecretKey::load).transpose()?;
    let mut settings = Settings::new(&deployment, &args.broker, key)?;
    if let (Some(cert), Some(key)) = (args.tls_cert.clone(), args.tls_key.clone()) {
        settings = settings.with_users(Files { cert, key })?;
    }
    let compression = match args.compression {
        Stored::Raw => Compression::Raw,
        Stored::Lz4 => Compression::Lz4,
        Stored::Zstd => Compression::Zstd,
    };
    let serving = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    serving.block_on(serve(&settings, compression, args.workers))
}

/// Serve Kafka clients until SIGINT or SIGTERM, then close the broker links.
async fn serve(
    settings: &Settings,
    compression: Compression,
    workers: NonZeroUsize,
) -> Result<(), Box<dyn Error>> {
    // Register first, so a stop during startup is seen.
    let mut stop = pin!(stop_signal()?);
    let listener = tokio::net::TcpListener::bind(&settings.listen).await?;
    let gateway = tokio::select! {
        gateway = Gateway::connect(settings, compression, workers) => gateway?,
        stopped = &mut stop => return Ok(stopped?),
    };
    if !gateway.grouped() {
        eprintln!(
            "ozzy-kafka: the deployment has no topic {}: consumer groups are off",
            ozzy_kafka::groups::NAME
        );
    }
    if settings.transactions.is_none() {
        eprintln!(
            "ozzy-kafka: the deployment has no topic {}: transactions are off",
            ozzy_kafka::transactions::NAME
        );
    }
    let class = settings.class;
    if settings.admin.is_some() && class.segment_bytes != 0 && class.policy.dedup_window_millis == 0
    {
        eprintln!(
            "ozzy-kafka: [runtime_topics] sets no deduplication: on topics Kafka clients \
             create, a retried idempotent producer can store a batch twice"
        );
    }
    eprintln!("ozzy-kafka: serving Kafka clients on {}", settings.listen);
    tokio::select! {
        served = gateway.serve(listener) => {
            let Err(error) = served;
            return Err(error.into());
        }
        stopped = &mut stop => stopped?,
    }
    gateway.shutdown().await?;
    Ok(())
}

/// The first SIGINT or SIGTERM, as a terminal or a container runtime sends
/// them. Without handlers, a gateway that runs as a container's first
/// process ignores both.
#[cfg(unix)]
fn stop_signal() -> std::io::Result<impl Future<Output = std::io::Result<()>>> {
    use tokio::signal::unix::{SignalKind, signal};
    let mut interrupt = signal(SignalKind::interrupt())?;
    let mut terminate = signal(SignalKind::terminate())?;
    Ok(async move {
        let observed = tokio::select! {
            observed = interrupt.recv() => observed,
            observed = terminate.recv() => observed,
        };
        observed.ok_or_else(|| std::io::Error::other("stop signal stream ended"))
    })
}

#[cfg(not(unix))]
fn stop_signal() -> std::io::Result<impl Future<Output = std::io::Result<()>>> {
    Ok(tokio::signal::ctrl_c())
}
