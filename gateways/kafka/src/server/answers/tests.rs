use super::{Answered, Answers};
use crate::api::Refused;
use futures::future::{BoxFuture, FutureExt};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::task::{Context, Poll, Wake, Waker};
use tokio::io::AsyncReadExt;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{Semaphore, oneshot};

/// A connected pair: the client's end and the gateway's.
async fn pair() -> (TcpStream, TcpStream) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let client = TcpStream::connect(listener.local_addr().unwrap());
    let (client, accepted) = tokio::join!(client, listener.accept());
    (client.unwrap(), accepted.unwrap().0)
}

/// An answer of `bytes`, holding one byte of `buffered`.
fn ready<'c>(buffered: &'c Semaphore, bytes: &[u8]) -> BoxFuture<'c, Answered<'c>> {
    let held = buffered.try_acquire().unwrap();
    std::future::ready(Ok((bytes.to_vec(), held))).boxed()
}

/// An answer of `bytes` once `given` fires.
fn later<'c>(
    buffered: &'c Semaphore,
    bytes: &'static [u8],
) -> (oneshot::Sender<()>, BoxFuture<'c, Answered<'c>>) {
    let (give, given) = oneshot::channel();
    let answer = async move {
        given.await.unwrap();
        Ok((bytes.to_vec(), buffered.try_acquire().unwrap()))
    };
    (give, answer.boxed())
}

#[tokio::test(flavor = "current_thread")]
async fn answers_ready_together_are_taken_together_in_order() {
    let (mut client, mut server) = pair().await;
    let buffered = Semaphore::new(8);
    let mut answers = Answers::new();
    let (give, slow) = later(&buffered, b"one");
    answers.push(slow);
    answers.push(ready(&buffered, b"two"));
    answers.push(ready(&buffered, b""));
    answers.push(ready(&buffered, b"three"));
    assert!(answers.next().now_or_never().is_none(), "the first waits");
    give.send(()).unwrap();
    assert_eq!(answers.next().await, Some(false));
    assert_eq!((answers.len(), answers.ready.len()), (0, 4));
    answers.write(&mut server).await.unwrap();
    assert_eq!(buffered.available_permits(), 8, "written bytes are freed");
    let mut written = [0; 11];
    client.read_exact(&mut written).await.unwrap();
    assert_eq!(&written, b"onetwothree");
    assert_eq!(answers.next().await, None);
}

#[tokio::test(flavor = "current_thread")]
async fn a_closing_request_ends_the_answers_after_those_before_it() {
    let (mut client, mut server) = pair().await;
    let buffered = Semaphore::new(8);
    let mut answers = Answers::new();
    answers.push(ready(&buffered, b"one"));
    answers.push(std::future::ready(Err(Refused::Close)).boxed());
    answers.push(ready(&buffered, b"never"));
    assert_eq!(answers.next().await, Some(true));
    answers.write(&mut server).await.unwrap();
    drop(server);
    let mut written = Vec::new();
    client.read_to_end(&mut written).await.unwrap();
    assert_eq!(written, b"one");
}

/// A waker that counts its wakes.
#[derive(Default)]
struct Wakes(AtomicUsize);

impl Wake for Wakes {
    fn wake(self: Arc<Self>) {
        self.0.fetch_add(1, Ordering::Relaxed);
    }
}

#[test]
fn an_answer_that_waits_does_not_wake_its_connection() {
    let buffered = Semaphore::new(8);
    let mut answers = Answers::new();
    let (give, slow) = later(&buffered, b"one");
    answers.push(slow);
    let wakes = Arc::new(Wakes::default());
    let connection = Waker::from(wakes.clone());
    let mut cx = Context::from_waker(&connection);
    assert!(answers.poll_taken(&mut cx).is_pending());
    assert!(answers.poll_taken(&mut cx).is_pending());
    // Polled again without cause, a connection would yield to the
    // runtime, which polls its sockets before going on.
    assert_eq!(wakes.0.load(Ordering::Relaxed), 0);
    give.send(()).unwrap();
    assert_eq!(wakes.0.load(Ordering::Relaxed), 1, "the answer wakes it");
    assert_eq!(answers.poll_taken(&mut cx), Poll::Ready(Some(false)));
}
