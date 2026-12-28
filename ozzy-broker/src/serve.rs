//! Process shutdown observes the same production drain used by embedded brokers.

use super::log_output;
use ozzy_broker::{Broker, CheckedConfig, RecoverySelection, StartupError};
use ozzy_config::BrokerIdentity;
use ozzy_runtime::{
    SecretKey,
    profiling::{Level, log},
};
use std::time::Duration;

/// How long the other brokers have to take over before this one stops. What
/// stops a broker may kill it after ten seconds.
const LEAVE: Duration = Duration::from_secs(5);

/// Serve until a signal or a failure, and write to stderr what is logged.
pub(super) async fn run(
    checked: CheckedConfig,
    local: BrokerIdentity,
    key: Option<SecretKey>,
    selections: &[RecoverySelection],
) -> Result<(), StartupError> {
    log_output::start().map_err(failure)?;
    let served = serve(checked, local, key, selections).await;
    log_output::last(log_output::flush);
    served
}

async fn serve(
    checked: CheckedConfig,
    local: BrokerIdentity,
    key: Option<SecretKey>,
    selections: &[RecoverySelection],
) -> Result<(), StartupError> {
    // Register before startup so a signal arriving while journals open remains
    // observable. Shutdown still waits for established I/O ownership to settle.
    let stopping = stop_signal().map_err(failure)?;
    let name = checked.plan.name.clone();
    let broker = match key {
        Some(key) => Broker::start_with_key(checked, local, key, selections).await?,
        None => Broker::start_recovering_trusted(checked, local, selections).await?,
    };
    println!("Serving broker {name}.");
    let replacing = async {
        if broker.replacing() {
            replace(&broker, &name).await;
        }
        std::future::pending::<()>().await;
    };
    let stopped = tokio::select! {
        result = broker.closed() => return result,
        result = stopping => result.map_err(failure),
        () = replacing => Ok(()),
    };
    log(Level::Info, &format!("broker {name} stops"));
    leave(&broker, &name).await;
    let drained = broker.shutdown().await;
    stopped.and(drained)
}

/// Give the other brokers what this one leads, so that clients go on without
/// an election.
async fn leave(broker: &Broker, name: &str) {
    let kept = match tokio::time::timeout(LEAVE, broker.leave()).await {
        Ok(0) => return,
        Ok(1) => "1 partition".to_owned(),
        Ok(kept) => format!("{kept} partitions"),
        Err(_) => "some partitions".to_owned(),
    };
    let message = format!("broker {name} stops as the leader of {kept}: no other could take over");
    log(Level::Warn, &message);
}

/// See the replacement of lost stores through to its end. One that does not
/// end goes on at the next start.
async fn replace(broker: &Broker, name: &str) {
    let started = format!("broker {name} takes what it lost from the other two brokers");
    log(Level::Info, &started);
    let ended = match broker.replaced().await {
        Ok(()) => broker.end_replacement(),
        failed => failed,
    };
    let (level, message) = match ended {
        Ok(()) => (
            Level::Info,
            format!("broker {name} holds everything it lost again"),
        ),
        Err(error) => (
            Level::Error,
            format!("broker {name} still lacks some of what it lost: {error}"),
        ),
    };
    log(level, &message);
}

#[cfg(unix)]
pub(super) fn stop_signal() -> std::io::Result<impl Future<Output = std::io::Result<()>>> {
    use tokio::signal::unix::{SignalKind, signal};
    let mut interrupt = signal(SignalKind::interrupt())?;
    let mut terminate = signal(SignalKind::terminate())?;
    Ok(async move {
        let observed = tokio::select! {
            observed = interrupt.recv() => observed,
            observed = terminate.recv() => observed,
        };
        observed.ok_or_else(|| std::io::Error::other("shutdown signal stream ended"))
    })
}

#[cfg(not(unix))]
pub(super) fn stop_signal() -> std::io::Result<impl Future<Output = std::io::Result<()>>> {
    Ok(tokio::signal::ctrl_c())
}

fn failure(error: impl std::fmt::Display) -> StartupError {
    StartupError::Runtime(error.to_string())
}
