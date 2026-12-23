//! Noticing that a client left while none of its requests is read.

use std::{future::Future, time::Duration};
use tokio::io::{AsyncRead, AsyncWrite, Interest, Ready};
use tokio::net::TcpStream;
use tokio_rustls::server::TlsStream;

/// How often to look whether a client left that sent more before.
const LOOK: Duration = Duration::from_secs(1);

/// A client's connection.
pub(super) trait Connection: AsyncRead + AsyncWrite + Unpin {
    fn tcp(&self) -> &TcpStream;

    /// Ready once the client closed the connection. Takes nothing from it.
    fn left(&self) -> impl Future<Output = ()> {
        left(self.tcp())
    }
}

impl Connection for TcpStream {
    fn tcp(&self) -> &TcpStream {
        self
    }
}

impl Connection for TlsStream<TcpStream> {
    fn tcp(&self) -> &TcpStream {
        self.get_ref().0
    }
}

async fn left(stream: &TcpStream) {
    // Without input to read, the end shows at once.
    while matches!(stream.peek(&mut [0]).await, Ok(1..)) {
        // Behind other input it shows only as the socket's state.
        tokio::time::sleep(LOOK).await;
        let ready = stream.ready(Interest::READABLE).await;
        if ready.is_ok_and(Ready::is_read_closed) {
            return;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::{io::AsyncWriteExt, net::TcpListener};

    #[tokio::test]
    async fn a_client_that_left_is_noticed_also_behind_its_requests() {
        for sent in [&b""[..], b"request"] {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let client = TcpStream::connect(listener.local_addr().unwrap());
            let (client, accepted) = tokio::join!(client, listener.accept());
            let (mut client, (stream, _)) = (client.unwrap(), accepted.unwrap());
            client.write_all(sent).await.unwrap();
            let short = Duration::from_millis(50);
            assert!(tokio::time::timeout(short, stream.left()).await.is_err());
            drop(client);
            let left = tokio::time::timeout(Duration::from_secs(10), stream.left());
            left.await.expect("nobody noticed");
        }
    }
}
