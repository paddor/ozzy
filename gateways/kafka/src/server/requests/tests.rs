use super::{INPUT_FIRST, INPUT_MOST, Requests};
use crate::server::Limits;
use std::time::Duration;
use tokio::io::AsyncWriteExt;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::Semaphore;

/// A connected pair: the client's end and the gateway's.
async fn pair() -> (TcpStream, TcpStream) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let client = TcpStream::connect(listener.local_addr().unwrap());
    let (client, accepted) = tokio::join!(client, listener.accept());
    let client = client.unwrap();
    client.set_nodelay(true).unwrap();
    (client, accepted.unwrap().0)
}

/// `body` with its size before it.
fn framed(body: &[u8]) -> Vec<u8> {
    let size = i32::try_from(body.len()).unwrap();
    [&size.to_be_bytes(), body].concat()
}

/// A request body of `size` bytes that tells `tag` apart.
fn body(tag: usize, size: usize) -> Vec<u8> {
    (0..size).map(|index| (tag + index) as u8).collect()
}

#[tokio::test(flavor = "current_thread")]
async fn requests_sent_at_once_come_out_whole_and_in_order() {
    let (mut client, mut server) = pair().await;
    let buffered = Semaphore::new(1 << 20);
    let mut requests = Requests::new(Limits::default().request_bytes, &buffered);
    // More than the first input buffer holds: requests straddle reads.
    let bodies: Vec<_> = (0..400).map(|tag| body(tag, 10 + tag % 60)).collect();
    let sent: usize = bodies.iter().map(|body| body.len() + 4).sum();
    assert!(sent > 2 * INPUT_FIRST);
    client
        .write_all(
            &bodies
                .iter()
                .flat_map(|body| framed(body))
                .collect::<Vec<_>>(),
        )
        .await
        .unwrap();
    for expected in &bodies {
        let (request, held) = requests.next(&mut server).await.unwrap();
        assert_eq!(&request, expected);
        assert_eq!(held.num_permits(), expected.len());
    }
}

#[tokio::test(flavor = "current_thread")]
async fn a_request_that_arrives_a_byte_at_a_time_comes_out_whole() {
    let (mut client, mut server) = pair().await;
    let buffered = Semaphore::new(1 << 20);
    let mut requests = Requests::new(Limits::default().request_bytes, &buffered);
    let bytes = [framed(&body(1, 40)), framed(&body(2, 12))].concat();
    let writing = tokio::spawn(async move {
        for byte in bytes {
            client.write_all(&[byte]).await.unwrap();
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        client
    });
    assert_eq!(requests.next(&mut server).await.unwrap().0, body(1, 40));
    assert_eq!(requests.next(&mut server).await.unwrap().0, body(2, 12));
    drop(writing.await.unwrap());
}

#[tokio::test(flavor = "current_thread")]
async fn a_request_larger_than_the_input_is_read_into_its_own_buffer() {
    let (mut client, mut server) = pair().await;
    let buffered = Semaphore::new(1 << 22);
    let mut requests = Requests::new(Limits::default().request_bytes, &buffered);
    // The large request starts in the input, behind a small one, and a
    // small one follows it in the same write.
    let large = body(7, 3 * INPUT_MOST + 5);
    let bytes = [framed(&body(1, 30)), framed(&large), framed(&body(2, 30))].concat();
    client.write_all(&bytes).await.unwrap();
    assert_eq!(requests.next(&mut server).await.unwrap().0, body(1, 30));
    let (request, held) = requests.next(&mut server).await.unwrap();
    assert_eq!(request, large);
    assert_eq!(held.num_permits(), large.len());
    assert_eq!(requests.next(&mut server).await.unwrap().0, body(2, 30));
}

#[tokio::test(flavor = "current_thread")]
async fn a_read_dropped_half_done_loses_nothing() {
    let (mut client, mut server) = pair().await;
    let buffered = Semaphore::new(0);
    let mut requests = Requests::new(Limits::default().request_bytes, &buffered);
    let small = framed(&body(3, 50));
    let large = framed(&body(4, INPUT_MOST + 100));
    // Half a request arrives, and the read is dropped.
    client.write_all(&small[..20]).await.unwrap();
    let waited = tokio::time::timeout(Duration::from_millis(50), requests.next(&mut server));
    assert!(waited.await.is_err());
    // The rest arrives, with a large request, while no share is free.
    client.write_all(&small[20..]).await.unwrap();
    client.write_all(&large).await.unwrap();
    let waited = tokio::time::timeout(Duration::from_millis(50), requests.next(&mut server));
    assert!(waited.await.is_err());
    buffered.add_permits(50);
    assert_eq!(requests.next(&mut server).await.unwrap().0, body(3, 50));
    let waited = tokio::time::timeout(Duration::from_millis(50), requests.next(&mut server));
    assert!(waited.await.is_err());
    buffered.add_permits(INPUT_MOST + 100);
    assert_eq!(
        requests.next(&mut server).await.unwrap().0,
        body(4, INPUT_MOST + 100)
    );
}

#[tokio::test(flavor = "current_thread")]
async fn a_size_past_the_limit_fails_before_any_share_is_taken() {
    let (mut client, mut server) = pair().await;
    let buffered = Semaphore::new(1 << 20);
    let limits = Limits {
        request_bytes: 100,
        ..Limits::default()
    };
    let mut requests = Requests::new(limits.request_bytes, &buffered);
    client.write_all(&101_i32.to_be_bytes()).await.unwrap();
    let failed = requests.next(&mut server).await.map(|_| ()).unwrap_err();
    assert_eq!(failed.kind(), std::io::ErrorKind::InvalidData);
    assert_eq!(buffered.available_permits(), 1 << 20);
}
