//! The console's client of one broker's admin endpoint. A refresh sends
//! its requests one at a time; each gets a reply or times out. One command
//! runs beside the refresh.

use ozzy::admin::{Address, Admin, Unanswered};
use ozzy_proto::admin::{Reply, Request};
use std::{collections::VecDeque, future::Future, pin::Pin, rc::Rc, time::Duration};
use tokio::time::Instant;

/// How long one request waits. A partitions request alone can wait a second
/// for the broker's shards.
pub(crate) const REPLY_TIMEOUT: Duration = Duration::from_secs(5);
/// How long a command waits. The broker gives up on a group deletion after
/// 60 s and answers then.
pub(crate) const COMMAND_TIMEOUT: Duration = Duration::from_secs(70);

/// What a running refresh produced.
#[derive(Debug)]
pub enum Update {
    /// A reply to the running refresh.
    Reply(Reply),
    /// A request failed; the rest of the refresh is dropped.
    Failed(String),
    /// The reply to the running command.
    Command(Reply),
    /// The running command got no reply in time.
    CommandFailed(String),
}

/// A request on its way, until its reply or failure.
type Asked = Pin<Box<dyn Future<Output = Result<Reply, Unanswered>>>>;

/// The admin endpoint's client and its running refresh.
pub struct Client {
    admin: Rc<Admin>,
    /// Whether the last refresh found the broker.
    connected: bool,
    queue: VecDeque<Request>,
    /// The sent request of the refresh.
    waiting: Option<Asked>,
    /// The running command.
    command: Option<Asked>,
}

impl std::fmt::Debug for Client {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Client")
            .field("admin", &self.admin)
            .field("connected", &self.connected)
            .field("queue", &self.queue)
            .field("waiting", &self.waiting.is_some())
            .field("command", &self.command.is_some())
            .finish()
    }
}

impl Client {
    /// Connect to `address`. OMQ reconnects in the background, so a broker
    /// that starts later is found by a later [`Client::refresh`].
    ///
    /// # Errors
    ///
    /// Fails when the endpoint is not one OMQ can connect to.
    pub async fn connect(
        context: &ozzy::Context,
        address: impl Into<Address>,
    ) -> ozzy::Result<Self> {
        Ok(Self {
            admin: Rc::new(Admin::connect(context, address).await?),
            connected: false,
            queue: VecDeque::new(),
            waiting: None,
            command: None,
        })
    }

    /// Find the broker and queue `requests`, unless a refresh is still
    /// running. Returns whether a broker is connected; without one, the
    /// running refresh is dropped.
    pub async fn refresh(&mut self, requests: &[Request]) -> bool {
        let connected = self.admin.connected().await;
        self.connected = connected;
        if !connected {
            self.queue.clear();
            self.waiting = None;
        } else if self.queue.is_empty() && self.waiting.is_none() {
            self.queue.extend(requests.iter().cloned());
        }
        connected
    }

    /// Send `request` beside the refresh; [`Client::update`] returns its
    /// reply.
    ///
    /// # Errors
    ///
    /// The last refresh found no broker, or another command runs.
    pub fn command(&mut self, request: &Request) -> Result<(), String> {
        if !self.connected {
            return Err("not connected".into());
        }
        if self.command.is_some() {
            return Err("another command is running".into());
        }
        self.command = Some(self.ask(request, COMMAND_TIMEOUT));
        Ok(())
    }

    /// The next reply or failure of the running refresh or command. Pending
    /// while both are idle. Cancel safe: a dropped call loses no reply.
    pub async fn update(&mut self) -> Update {
        if self.waiting.is_none()
            && let Some(request) = self.queue.pop_front()
        {
            self.waiting = Some(self.ask(&request, REPLY_TIMEOUT));
        }
        let (waiting, command) = (&mut self.waiting, &mut self.command);
        let answered = tokio::select! {
            replied = answer(waiting) => Ok(replied),
            replied = answer(command) => Err(replied),
        };
        match answered {
            Ok(replied) => {
                self.waiting = None;
                match replied {
                    Ok(reply) => Update::Reply(reply),
                    Err(unanswered) => {
                        self.queue.clear();
                        Update::Failed(why(unanswered, REPLY_TIMEOUT))
                    }
                }
            }
            Err(replied) => {
                self.command = None;
                match replied {
                    Ok(reply) => Update::Command(reply),
                    Err(unanswered) => Update::CommandFailed(why(unanswered, COMMAND_TIMEOUT)),
                }
            }
        }
    }

    /// Close the socket without waiting for unsent requests.
    pub async fn close(mut self) {
        // The requests on their way hold the admin client too.
        (self.waiting, self.command) = (None, None);
        if let Ok(admin) = Rc::try_unwrap(self.admin) {
            admin.close().await;
        }
    }

    /// `request` on its way, given up after `wait`.
    fn ask(&self, request: &Request, wait: Duration) -> Asked {
        let (admin, request) = (Rc::clone(&self.admin), request.clone());
        let deadline = Instant::now() + wait;
        Box::pin(async move { admin.ask(&request, deadline).await })
    }
}

/// The outcome of `asked`, if a request is on its way; pending if not.
async fn answer(asked: &mut Option<Asked>) -> Result<Reply, Unanswered> {
    match asked {
        Some(asked) => asked.await,
        None => std::future::pending().await,
    }
}

/// Why a request that waited `wait` got no reply, for the console.
fn why(unanswered: Unanswered, wait: Duration) -> String {
    match unanswered {
        Unanswered::TimedOut => format!("no reply in {} s", wait.as_secs()),
        Unanswered::Unreachable => "not connected".to_owned(),
        other => other.to_string(),
    }
}
