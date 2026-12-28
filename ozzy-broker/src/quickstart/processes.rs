//! Three brokers as processes of their own, so that one can be killed and the
//! other two seen to go on.

use super::{Paths, THREE};
use crate::serve::stop_signal;
use ozzy_broker::StartupError;
use std::{io, time::Duration};
use tokio::process::{Child, Command};

/// Long enough to see the other two go on without a broker that ended.
const DOWN: Duration = Duration::from_secs(15);

/// Run the three brokers until a signal, and start one that ends again.
pub(super) async fn run(paths: &Paths) -> Result<(), StartupError> {
    let stopping = stop_signal().map_err(failed)?;
    println!("Kill a broker to see the other two go on: ozzy-tui shows its PID.");
    let (stop, stopped) = tokio::sync::watch::channel(false);
    let brokers = THREE.map(|broker| keep(paths, broker, stopped.clone()));
    let mut brokers = std::pin::pin!(futures::future::try_join_all(brokers));
    tokio::select! {
        ended = &mut brokers => return ended.map(drop).map_err(failed),
        signal = stopping => signal.map_err(failed)?,
    }
    stop.send_replace(true);
    brokers.await.map(drop).map_err(failed)
}

/// Keep `broker` running until all `stop`.
async fn keep(
    paths: &Paths,
    broker: &str,
    mut stop: tokio::sync::watch::Receiver<bool>,
) -> io::Result<()> {
    while !*stop.borrow() {
        let mut child = start(paths, broker)?;
        tokio::select! {
            status = child.wait() => println!(
                "{broker} ended ({}). It starts again in {} s.",
                status?,
                DOWN.as_secs()
            ),
            _ = stop.wait_for(|stop| *stop) => return end(child).await,
        }
        // Not reached once all stop: a wait for that ends at once.
        let _ = tokio::time::timeout(DOWN, stop.wait_for(|stop| *stop)).await;
    }
    Ok(())
}

fn start(paths: &Paths, broker: &str) -> io::Result<Child> {
    let mut command = Command::new(std::env::current_exe()?);
    command.arg("--config").arg(&paths.config);
    command.args(["serve", "--trusted-transport", "--broker", broker]);
    command.arg("--identity").arg(&paths.shared);
    command.arg("--local-identity").arg(paths.local(broker));
    // None outlives this process if it fails.
    command.kill_on_drop(true).spawn()
}

/// Have a broker stop and wait for it. Ctrl-C reached it already.
async fn end(mut child: Child) -> io::Result<()> {
    #[cfg(unix)]
    if let Some(pid) = child.id().and_then(|id| i32::try_from(id).ok())
        && let Some(pid) = rustix::process::Pid::from_raw(pid)
    {
        rustix::process::kill_process(pid, rustix::process::Signal::TERM)?;
    }
    #[cfg(not(unix))]
    child.start_kill()?;
    child.wait().await.map(drop)
}

fn failed(error: impl std::fmt::Display) -> StartupError {
    StartupError::Runtime(format!("the three brokers: {error}"))
}
