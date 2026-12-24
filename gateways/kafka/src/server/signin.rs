//! How a client gets in: at once on a trusted network, or as a user that
//! signs in over TLS with SASL. Until then it is served nothing but the
//! versions and the sign-in, within bounds of its own.

use super::requests::Requests;
use crate::api::{self, Api, Header, Offered, Refused, error};
use crate::sasl::{self, Mechanism};
use crate::scram::{Exchange, First, Hash};
use crate::users::{Directory, Users};
use crate::wire::Reader;
use base64::{Engine, engine::general_purpose::STANDARD};
use ozzy::{SecretKey, admin::Principal};
use ozzy_proto::access::{Password, ScramKeys};
use ring::{
    hmac,
    rand::{SecureRandom, SystemRandom},
};
use std::{cell::Cell, sync::Arc, time::Duration};
use tokio::{
    io::AsyncWriteExt,
    net::TcpStream,
    sync::{Semaphore, watch},
    time::Instant,
};
use tokio_rustls::{TlsAcceptor, rustls::ServerConfig, server::TlsStream};

mod places;

pub(super) use places::Places;
pub use places::Signing;

/// Largest request before the sign-in.
const REQUEST_BYTES: usize = 16 * 1024;

/// Requests a client may send before it is signed in.
const REQUESTS: usize = 16;

/// Passwords all connections of a gateway hash at once, each on a thread of
/// its own for some milliseconds. Only PLAIN has the gateway hash one.
const HASHING: usize = 2;

/// How often a worker tells of failed sign-ins, and of refused ones.
const TELL: Duration = Duration::from_secs(10);

/// Bytes a nonce is made from.
const NONCE: usize = 24;

/// Whom a listener lets in.
#[derive(Debug, Clone)]
pub enum Door {
    /// Everybody: the network is trusted.
    Open,
    /// Users that sign in.
    Users(Box<SignIn>),
}

/// What it takes to sign users in.
#[derive(Debug, Clone)]
pub struct SignIn {
    config: watch::Receiver<Arc<ServerConfig>>,
    users: Directory,
    /// Makes up what users that do not exist would have.
    decoy: hmac::Key,
    /// Passwords the gateway hashes at once.
    hashing: Arc<Semaphore>,
    failures: Teller,
}

impl SignIn {
    /// Sign in the users of `users`, over TLS as `config` says. Gateways with
    /// the same `key` make up the same for a user that does not exist.
    pub fn new(
        config: watch::Receiver<Arc<ServerConfig>>,
        users: Directory,
        key: &SecretKey,
    ) -> Self {
        let derive = hmac::Key::new(hmac::HMAC_SHA256, key.expose());
        let decoy = hmac::sign(&derive, b"ozzy-kafka: salts of unknown users");
        Self {
            config,
            users,
            decoy: hmac::Key::new(hmac::HMAC_SHA256, decoy.as_ref()),
            hashing: Arc::new(Semaphore::new(HASHING)),
            failures: Teller::default(),
        }
    }

    /// Completes once `user` changed: see [`Directory::changed`].
    pub(super) async fn changed(&self, user: Arc<Principal>) {
        self.users.clone().changed(user).await;
    }

    /// Take a client in over `stream`. Gives the encrypted stream, what was
    /// read from it beyond the sign-in, and the user; `None` closes the
    /// connection, after the client was told why where Kafka has a way to.
    pub(super) async fn enter<'c>(
        &self,
        stream: TcpStream,
        peer: &str,
        buffered: &'c Semaphore,
        offered: Offered,
    ) -> Option<(TlsStream<TcpStream>, Requests<'c>, Arc<Principal>)> {
        let acceptor = TlsAcceptor::from(self.config.borrow().clone());
        let mut stream = acceptor.accept(stream).await.ok()?;
        let mut requests = Requests::new(REQUEST_BYTES, buffered);
        let mut asking = Asking {
            door: self,
            offered,
            step: Step::Mechanism,
            named: String::new(),
        };
        for _ in 0..REQUESTS {
            let (request, _held) = requests.next(&mut stream).await.ok()?;
            let (mut answer, turn) = asking.answer(&request).await.ok()?;
            api::seal(&mut answer);
            stream.write_all(&answer).await.ok()?;
            stream.flush().await.ok()?;
            match turn {
                Turn::Next => {}
                Turn::In(user) => return Some((stream, requests, user)),
                Turn::Out => {
                    // The client chose the name: escaped, and no longer than
                    // one is.
                    let user: String = asking.named.chars().take(64).collect();
                    self.failures.tell(|count| {
                        format!("{count} failed sign-ins, the last as {user:?} from {peer}")
                    });
                    break;
                }
            }
        }
        // Tells the client that nothing it was sent is missing.
        let _ = stream.shutdown().await;
        None
    }

    /// The password of `user`, and `user` itself if it may sign in. Others
    /// get a password that nothing matches, and that stays the same for a
    /// name, so nobody learns which users there are.
    fn password(&self, name: &str, users: &Users) -> (Password, Option<Arc<Principal>>) {
        let user = users.get(name).cloned();
        let known = (user.as_ref()).and_then(|user| user.password.as_deref().cloned());
        let password = known.unwrap_or_else(|| {
            let made_up = hmac::sign(&self.decoy, name.as_bytes());
            let mut salt = [0; 16];
            for (byte, made_up) in salt.iter_mut().zip(made_up.as_ref()) {
                *byte = *made_up;
            }
            Password {
                salt,
                iterations: Password::ITERATIONS,
                sha256: ScramKeys {
                    stored: [0; 32],
                    server: [0; 32],
                },
                sha512: ScramKeys {
                    stored: [0; 64],
                    server: [0; 64],
                },
            }
        });
        (password, user)
    }
}

/// Tells the gateway's log of what clients can make happen often.
#[derive(Debug, Clone, Default)]
struct Teller {
    /// When it last did.
    told: Cell<Option<Instant>>,
    untold: Cell<u64>,
}

impl Teller {
    /// Tell that it happened, at most every [`TELL`]: `line` gets how often
    /// it did since the last line.
    fn tell(&self, line: impl FnOnce(u64) -> String) {
        let (now, untold) = (Instant::now(), self.untold.get() + 1);
        if (self.told.get()).is_some_and(|told| now.duration_since(told) < TELL) {
            self.untold.set(untold);
            return;
        }
        self.told.set(Some(now));
        self.untold.set(0);
        eprintln!("ozzy-kafka: {}", line(untold));
    }
}

/// Where a sign-in stands.
enum Step {
    /// The client names a mechanism next.
    Mechanism,
    /// Its first token comes next.
    First(Mechanism),
    /// SCRAM waits for the proof of this user.
    Proof(Box<Exchange>, Option<Arc<Principal>>),
}

/// What comes after an answer.
enum Turn {
    Next,
    In(Arc<Principal>),
    Out,
}

/// What a token led to: a token to answer with, and the user once it is
/// signed in; or nothing, when it proves nothing.
type Proven = Option<(Vec<u8>, Option<Arc<Principal>>)>;

/// One client's sign-in.
struct Asking<'d> {
    door: &'d SignIn,
    /// The APIs to tell the client of.
    offered: Offered,
    step: Step,
    /// Who the client says it is.
    named: String,
}

impl Asking<'_> {
    /// The answer to `request`, before its size, and what comes after it.
    async fn answer(&mut self, request: &[u8]) -> Result<(Vec<u8>, Turn), Refused> {
        let mut reader = Reader::new(request);
        let mut answer = Vec::new();
        let header = match Header::read(&mut reader) {
            Ok(header) => header,
            Err(Refused::Versions { correlation }) => {
                let mut writer = api::begin(&mut answer, correlation, false);
                api::write_versions(&mut writer, 0, error::UNSUPPORTED_VERSION, self.offered);
                return Ok((answer, Turn::Next));
            }
            Err(refused) => return Err(refused),
        };
        let version = header.version;
        let mut writer = api::begin(&mut answer, header.correlation, header.tagged_answer());
        let turn = match header.api {
            Api::ApiVersions => {
                api::read_versions(&mut reader, version)?;
                api::write_versions(&mut writer, version, error::NONE, self.offered);
                Turn::Next
            }
            Api::SaslHandshake => {
                let named = Mechanism::of(sasl::read_handshake(&mut reader)?);
                let code = match named {
                    Some(mechanism) => {
                        self.step = Step::First(mechanism);
                        error::NONE
                    }
                    None => error::UNSUPPORTED_SASL_MECHANISM,
                };
                sasl::write_handshake(&mut writer, code);
                Turn::Next
            }
            Api::SaslAuthenticate => {
                let token = sasl::read_token(&mut reader, version)?;
                if let Some((token, user)) = self.token(token).await? {
                    sasl::write_token(&mut writer, version, error::NONE, None, &token);
                    user.map_or(Turn::Next, Turn::In)
                } else {
                    let code = error::SASL_AUTHENTICATION_FAILED;
                    let why = Some("wrong user name or password");
                    sasl::write_token(&mut writer, version, code, why, &[]);
                    Turn::Out
                }
            }
            _ => return Err(Refused::Close),
        };
        Ok((answer, turn))
    }

    /// Take the client's next token. While the users are not known the
    /// connection closes: clients try again after that, and give up after a
    /// failed sign-in.
    async fn token(&mut self, token: &[u8]) -> Result<Proven, Refused> {
        let users = self.door.users.users().ok_or(Refused::Close)?;
        match std::mem::replace(&mut self.step, Step::Mechanism) {
            Step::Mechanism => Err(Refused::Close),
            Step::First(Mechanism::Plain) => {
                let Some((name, typed)) = sasl::plain(token) else {
                    return Ok(None);
                };
                let (password, user) = self.door.password(name, &users);
                let typed = typed.to_owned();
                name.clone_into(&mut self.named);
                let hashing = self.door.hashing.acquire().await;
                let _hashing = hashing.map_err(|_| Refused::Close)?;
                // The worker's other connections do not wait for it.
                let right = tokio::task::spawn_blocking(move || password.matches(&typed));
                let right = right.await.map_err(|_| Refused::Close)?;
                Ok(user.filter(|_| right).map(|user| (Vec::new(), Some(user))))
            }
            Step::First(mechanism) => {
                let hash = match mechanism {
                    Mechanism::Sha512 => Hash::Sha512,
                    Mechanism::Sha256 | Mechanism::Plain => Hash::Sha256,
                };
                let Some(first) = First::read(token) else {
                    return Ok(None);
                };
                first.user.clone_into(&mut self.named);
                let (password, user) = self.door.password(first.user, &users);
                let mut random = [0; NONCE];
                let filled = SystemRandom::new().fill(&mut random);
                filled.map_err(|_| Refused::Close)?;
                let nonce = STANDARD.encode(random);
                let (exchange, challenge) = Exchange::begin(hash, &first, password, &nonce);
                self.step = Step::Proof(Box::new(exchange), user);
                Ok(Some((challenge.into_bytes(), None)))
            }
            Step::Proof(exchange, user) => {
                let proven = exchange.finish(token);
                Ok((proven.zip(user)).map(|(token, user)| (token.into_bytes(), Some(user))))
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Gateways with one key make up the same salt for a user that does not
    /// exist, as they have the same for one that does.
    #[test]
    fn made_up_salts_follow_from_the_gateways_key() {
        let salt = |key: &SecretKey, user: &str| {
            let (_, directory) = crate::users::directory();
            let config = ServerConfig::builder_with_provider(Arc::new(
                tokio_rustls::rustls::crypto::ring::default_provider(),
            ));
            let config = config.with_safe_default_protocol_versions().unwrap();
            let resolver = tokio_rustls::rustls::server::ResolvesServerCertUsingSni::new();
            let config = config
                .with_no_client_auth()
                .with_cert_resolver(Arc::new(resolver));
            let (_sender, config) = watch::channel(Arc::new(config));
            let door = SignIn::new(config, directory, key);
            let (password, known) = door.password(user, &Users::default());
            assert!(known.is_none());
            password.salt
        };
        let (key, other) = (SecretKey::generate(), SecretKey::generate());
        assert_eq!(salt(&key, "nobody"), salt(&key, "nobody"));
        assert_ne!(salt(&key, "nobody"), salt(&key, "noone"));
        assert_ne!(salt(&key, "nobody"), salt(&other, "nobody"));
    }
}
