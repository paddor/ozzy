//! The console's clients of the brokers' admin endpoints. A refresh sends
//! each broker its requests one at a time; each gets a reply or times out.
//! One command runs beside the refreshes.

use crate::App;
use ozzy::admin::{Address, Admin, Unanswered};
use ozzy_proto::admin::{RefusalKind, Reply, Request};
use std::{collections::VecDeque, future::Future, pin::Pin, rc::Rc, time::Duration};
use tokio::time::Instant;

/// How long one request waits. A partitions request alone can wait a second
/// for the broker's shards.
pub(crate) const REPLY_TIMEOUT: Duration = Duration::from_secs(5);
/// How long a command waits. The broker gives up on a group deletion after
/// 60 s and answers then.
pub(crate) const COMMAND_TIMEOUT: Duration = Duration::from_secs(70);

/// What a running refresh or command produced.
#[derive(Debug)]
enum Update {
    /// A reply to the running refresh.
    Reply(Reply),
    /// The broker does not list its principals.
    Unlisted(String),
    /// A request failed; the rest of the refresh is dropped.
    Failed(String),
    /// The reply to the running command.
    Command(Reply),
    /// The running command got no reply in time.
    CommandFailed(String),
}

/// A request on its way, until its reply or failure.
type Asked = Pin<Box<dyn Future<Output = Result<Reply, Unanswered>>>>;

/// One admin endpoint's client and its running refresh.
struct Client {
    admin: Rc<Admin>,
    /// Whether the last look found the broker.
    connected: bool,
    queue: VecDeque<Request>,
    /// The sent request of the refresh.
    waiting: Option<Asked>,
    /// Whether that asks for the principals, which only admins get.
    listing: bool,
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
            .field("listing", &self.listing)
            .field("command", &self.command.is_some())
            .finish()
    }
}

impl Client {
    fn new(admin: Admin) -> Self {
        Self {
            admin: Rc::new(admin),
            connected: false,
            queue: VecDeque::new(),
            waiting: None,
            listing: false,
            command: None,
        }
    }

    /// Find the broker and queue `requests`, unless a refresh is still
    /// running. Returns whether the broker is connected; without it, the
    /// running refresh is dropped.
    async fn refresh(&mut self, requests: Vec<Request>) -> bool {
        self.connected = self.admin.connected().await;
        if !self.connected {
            self.queue.clear();
            self.waiting = None;
        } else if self.queue.is_empty() && self.waiting.is_none() {
            self.queue.extend(requests);
        }
        self.connected
    }

    /// Send `request` beside the refresh.
    fn command(&mut self, request: &Request) -> Result<(), &'static str> {
        if !self.connected {
            return Err("not connected");
        }
        if self.command.is_some() {
            return Err("another command is running");
        }
        self.command = Some(self.ask(request, COMMAND_TIMEOUT));
        Ok(())
    }

    /// The next reply or failure of the running refresh or command. Pending
    /// while both are idle. Cancel safe: a dropped call loses no reply.
    async fn update(&mut self) -> Update {
        if self.waiting.is_none()
            && let Some(request) = self.queue.pop_front()
        {
            self.listing = matches!(request, Request::Principals);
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
                    Ok(Reply::Refused(refusal))
                        if self.listing && refusal.kind == RefusalKind::NotAllowed =>
                    {
                        Update::Unlisted(refusal.message)
                    }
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
    async fn close(mut self) {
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

/// The endpoint at `address`, and a client of it. Fails when it is not one OMQ
/// can connect to.
pub(crate) async fn connected(
    context: &ozzy::Context,
    address: Address,
) -> Result<(String, Admin), String> {
    let endpoint = address.endpoint.clone();
    let admin = Admin::connect(context, address).await;
    let admin = admin.map_err(|error| format!("{endpoint}: {error}"))?;
    Ok((endpoint, admin))
}

/// Why a request that waited `wait` got no reply.
pub(crate) fn why(unanswered: Unanswered, wait: Duration) -> String {
    match unanswered {
        Unanswered::TimedOut => format!("no reply in {} s", wait.as_secs()),
        Unanswered::Unreachable => "not connected".to_owned(),
        other => other.to_string(),
    }
}

/// The clients of every broker that one [`App`] shows.
#[derive(Debug)]
pub struct Clients {
    brokers: Vec<Client>,
    /// The rest of the running command, which goes out one by one.
    commands: VecDeque<(usize, Request)>,
}

impl Clients {
    /// Connect to `brokers`, and make the console that shows them. OMQ
    /// reconnects in the background, so a broker that starts later is found
    /// by a later [`Self::look`].
    ///
    /// # Errors
    ///
    /// Fails when an endpoint is not one OMQ can connect to.
    pub async fn connect(
        context: &ozzy::Context,
        brokers: Vec<(String, Address)>,
    ) -> Result<(Self, App), String> {
        let mut clients = Vec::with_capacity(brokers.len());
        let mut named = Vec::with_capacity(brokers.len());
        for (name, address) in brokers {
            let (endpoint, admin) = connected(context, address).await?;
            clients.push(Client::new(admin));
            named.push((name, endpoint));
        }
        let clients = Self {
            brokers: clients,
            commands: VecDeque::new(),
        };
        Ok((clients, App::new(named)))
    }

    /// Ask every broker what `app` shows, unless it still answers.
    pub async fn refresh(&mut self, app: &mut App) {
        for (index, client) in self.brokers.iter_mut().enumerate() {
            let up = client.refresh(app.requests(index)).await;
            app.link(index, up);
        }
    }

    /// Look for the brokers that were not connected, and ask those that are.
    /// Returns whether all are.
    pub async fn look(&mut self, app: &mut App) -> bool {
        for (index, client) in self.brokers.iter_mut().enumerate() {
            if !client.connected {
                let up = client.refresh(app.requests(index)).await;
                app.link(index, up);
            }
        }
        self.brokers.iter().all(|client| client.connected)
    }

    /// Give `app` the next reply or failure. Pending while no broker has
    /// anything to answer. Cancel safe: a dropped call loses no reply.
    pub async fn update(&mut self, app: &mut App) {
        let updates = self.brokers.iter_mut().enumerate();
        let updates =
            updates.map(|(index, client)| Box::pin(async move { (index, client.update().await) }));
        let ((index, update), ..) = futures::future::select_all(updates).await;
        match update {
            Update::Reply(reply) => {
                if let Some(member) = app.cluster.members.get_mut(index) {
                    member.facts.release = self.brokers[index].admin.release();
                }
                app.reply(index, reply);
            }
            Update::Unlisted(reason) => app.unlisted(reason),
            Update::Failed(message) => app.failed(index, message),
            Update::Command(reply) => {
                app.command_reply(reply);
                self.next_command(app);
            }
            Update::CommandFailed(message) => {
                app.command_failed(message);
                self.next_command(app);
            }
        }
    }

    /// Whether a broker still answers the last refresh.
    pub fn refreshing(&self) -> bool {
        let running = |client: &Client| client.waiting.is_some() || !client.queue.is_empty();
        self.brokers.iter().any(running)
    }

    /// Send `requests`, each to the broker at this position, beside the
    /// refresh and one after another. Each reply, or why there is none, goes
    /// to `app`.
    pub fn command(&mut self, app: &mut App, requests: Vec<(usize, Request)>) {
        self.commands = requests.into();
        self.next_command(app);
    }

    /// Send the next request of the command that a connected broker takes.
    fn next_command(&mut self, app: &mut App) {
        while let Some((broker, request)) = self.commands.pop_front() {
            let client = self.brokers.get_mut(broker);
            let sent = client.map(|client| client.command(&request));
            match sent.unwrap_or(Err("no such broker")) {
                Ok(()) => return,
                Err(message) => app.command_failed(message),
            }
        }
    }

    /// Close every socket without waiting for unsent requests.
    pub async fn close(self) {
        for client in self.brokers {
            client.close().await;
        }
    }
}
