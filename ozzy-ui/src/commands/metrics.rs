//! The brokers' metrics, once or for a Prometheus server that asks for them.

use super::{Answer, Brokers, Said};
use crate::{cluster::Cluster, metrics};
use std::{io, net::SocketAddr, time::Duration};
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt},
    net::TcpListener,
};

#[cfg(test)]
mod tests;

/// Longest head of a request.
const HEAD: usize = 8 * 1024;
/// How long a client may take to ask, or to take the answer.
const CLIENT: Duration = Duration::from_secs(5);
/// Rest after a connection could not be accepted, as without free files.
const REST: Duration = Duration::from_millis(100);

/// Where the metrics go.
#[derive(Clone, Copy, Debug, clap::Args)]
pub struct Metrics {
    /// Serve them at `http://ADDRESS/metrics` until stopped. Whoever reaches
    /// the address can read the names of topics, groups, and brokers.
    #[arg(long, value_name = "ADDRESS")]
    listen: Option<SocketAddr>,
}

impl Metrics {
    pub(super) async fn run(self, brokers: &Brokers) -> Result<Answer, String> {
        let mut cluster = brokers.cluster();
        let Some(address) = self.listen else {
            brokers.ask_all(&mut cluster, &[]).await;
            return Ok(Said::Page(metrics::page(&cluster)).into());
        };
        let listener = TcpListener::bind(address).await;
        let listener = listener.map_err(|error| format!("{address}: {error}"))?;
        loop {
            match listener.accept().await {
                // One after another: a Prometheus server asks a few times a
                // minute.
                Ok((client, _)) => drop(serve(client, brokers, &mut cluster).await),
                Err(_) => tokio::time::sleep(REST).await,
            }
        }
    }
}

/// Answer the one request of `client`.
async fn serve(
    mut client: impl AsyncRead + AsyncWrite + Unpin,
    brokers: &Brokers,
    cluster: &mut Cluster,
) -> io::Result<()> {
    let head = tokio::time::timeout(CLIENT, head(&mut client)).await??;
    let line = head.split(|byte| *byte == b'\r').next().unwrap_or_default();
    let mut words = line.split(|byte| *byte == b' ');
    let (method, target) = (words.next(), words.next().unwrap_or_default());
    let path = target.split(|byte| *byte == b'?').next();
    let (status, body) = match (method, path) {
        (Some(b"GET"), Some(b"/metrics")) => {
            brokers.ask_all(cluster, &[]).await;
            ("200 OK", metrics::page(cluster))
        }
        (Some(b"GET"), _) => ("404 Not Found", "the metrics are at /metrics\n".to_owned()),
        _ => ("405 Method Not Allowed", "only GET\n".to_owned()),
    };
    let answer = format!(
        "HTTP/1.1 {status}\r\nContent-Type: text/plain; version=0.0.4; charset=utf-8\r\n\
         Content-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    tokio::time::timeout(CLIENT, async {
        client.write_all(answer.as_bytes()).await?;
        client.shutdown().await
    })
    .await?
}

/// Read a request up to the empty line after its head.
async fn head(client: &mut (impl AsyncRead + Unpin)) -> io::Result<Vec<u8>> {
    let mut head = Vec::new();
    while !head.windows(4).any(|end| end == b"\r\n\r\n") {
        if head.len() >= HEAD || client.read_buf(&mut head).await? == 0 {
            return Err(io::ErrorKind::InvalidData.into());
        }
    }
    Ok(head)
}
