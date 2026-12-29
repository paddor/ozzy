//! Broker endpoints: their transport schemes and what makes one usable.

use std::net::SocketAddr;

pub(super) const MAX_ENDPOINT: usize = 1024;

/// Transport scheme of a broker endpoint. Compressed schemes transform each
/// connection on its OMQ I/O thread. A broker receives every socket through
/// one buffer profile, so a deployment compresses every endpoint or none.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum EndpointScheme {
    /// Plain `tcp://host:port`.
    Tcp,
    /// `lz4+tcp://host:port`.
    Lz4Tcp,
    /// `zstd+tcp://host:port`.
    ZstdTcp,
    /// `ipc://` filesystem or abstract socket path.
    Ipc,
    /// `inproc://` name within one OMQ context.
    Inproc,
}

impl EndpointScheme {
    const ALL: [Self; 5] = [
        Self::Tcp,
        Self::Lz4Tcp,
        Self::ZstdTcp,
        Self::Ipc,
        Self::Inproc,
    ];

    /// Split an endpoint into its scheme and the address after `://`.
    #[must_use]
    pub fn parse(endpoint: &str) -> Option<(Self, &str)> {
        Self::ALL.into_iter().find_map(|scheme| {
            endpoint
                .strip_prefix(scheme.as_str())
                .and_then(|rest| rest.strip_prefix("://"))
                .map(|address| (scheme, address))
        })
    }

    /// The scheme without `://`.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Tcp => "tcp",
            Self::Lz4Tcp => "lz4+tcp",
            Self::ZstdTcp => "zstd+tcp",
            Self::Ipc => "ipc",
            Self::Inproc => "inproc",
        }
    }

    /// TCP, with or without a per-connection transform.
    #[must_use]
    pub const fn is_tcp(self) -> bool {
        matches!(self, Self::Tcp | Self::Lz4Tcp | Self::ZstdTcp)
    }

    /// Connections are compressed on the OMQ I/O thread.
    #[must_use]
    pub const fn compressed(self) -> bool {
        matches!(self, Self::Lz4Tcp | Self::ZstdTcp)
    }
}

/// Whether a client or broker can connect to `endpoint`. The error says what
/// is wrong with it.
pub fn check_endpoint(endpoint: &str) -> Result<(), &'static str> {
    let require = |valid: bool, message| valid.then_some(()).ok_or(message);
    require(
        endpoint.len() <= MAX_ENDPOINT,
        "endpoint exceeds protocol limit",
    )?;
    require(
        !endpoint
            .bytes()
            .any(|byte| byte.is_ascii_whitespace() || byte.is_ascii_control()),
        "endpoint contains whitespace or control bytes",
    )?;
    match EndpointScheme::parse(endpoint) {
        Some((scheme, address)) if scheme.is_tcp() => {
            if let Ok(address) = address.parse::<SocketAddr>() {
                return require(
                    address.port() > 0
                        && !address.ip().is_unspecified()
                        && !address.ip().is_multicast(),
                    "TCP endpoint must be connectable and use a fixed nonzero port",
                );
            }
            let (host, port) = address
                .rsplit_once(':')
                .ok_or("TCP endpoint requires host:port")?;
            require(
                !host.is_empty()
                    && host
                        .bytes()
                        .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'-'))
                    && port.parse::<u16>().is_ok_and(|port| port > 0),
                "invalid TCP host or port",
            )
        }
        Some((EndpointScheme::Ipc, name)) => require(
            name.starts_with('/') || (name.starts_with('@') && name.len() > 1),
            "IPC endpoint requires an absolute path or abstract name",
        ),
        Some((EndpointScheme::Inproc, name)) => require(!name.is_empty(), "empty inproc endpoint"),
        _ => Err("unsupported endpoint transport"),
    }
}
