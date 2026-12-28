//! Store work on every shard of a stopped broker: format and expansion.

use super::{ApplicationShards, ShardContext};
use crate::{CheckedConfig, DevicePools, StartupError};
use std::future::Future;

/// Run `job` once on every application shard of `checked`, on the device
/// workers a serving broker would use, and wait until all of them ended.
///
/// Once one shard failed, the shutdown of the others is closed: a job
/// watches it, and returns early where its store may be left as it is.
///
/// # Errors
///
/// Returns the first error of a job, or what kept the workers from starting.
pub(crate) async fn run_offline<F, Fut>(checked: &CheckedConfig, job: F) -> Result<(), StartupError>
where
    F: Fn(ShardContext) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = Result<ShardContext, StartupError>> + 'static,
{
    let (devices, lanes) = DevicePools::start(&checked.plan)?;
    let application = ApplicationShards::start(&checked.plan, lanes, move |context| {
        let done = job(context);
        async move {
            let mut context = done.await?;
            if context.shutdown.is_closed() {
                return Ok(());
            }
            context.ready()?;
            context.shutdown.closed().await;
            Ok(())
        }
    })
    .await;
    let result = match application {
        Ok(application) => application.shutdown().await,
        Err(error) => Err(error),
    };
    devices.shutdown().await;
    result
}
