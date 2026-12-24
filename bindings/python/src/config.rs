use pyo3::{exceptions::PyValueError, prelude::*};
use std::{ops::Deref, path::PathBuf, time::Duration};

/// Broker ID, control and data endpoints, public key.
type Address = (Vec<u8>, String, String, Option<String>);

#[pyclass(module = "ozzy._native", frozen, skip_from_py_object)]
#[derive(Debug, Clone)]
pub(crate) struct Config(ozzy_bindings::Config);

impl Deref for Config {
    type Target = ozzy_bindings::Config;
    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

#[pymethods]
impl Config {
    #[new]
    /// `client`: request timeout seconds, payload codec, SDK owner threads,
    /// secret key file.
    fn new(
        brokers: Vec<Address>,
        bounds: (usize, usize, usize, usize, usize, usize),
        capacity: (usize, usize, usize, usize),
        client: (f64, &str, usize, Option<PathBuf>),
    ) -> PyResult<Self> {
        let (timeout, compression, owner_threads, key_file) = client;
        let brokers = brokers
            .into_iter()
            .map(address)
            .collect::<PyResult<Vec<_>>>()?;
        let target = ozzy_bindings::target(brokers, key_file.as_deref())
            .map_err(|error| PyValueError::new_err(error.to_string()))?;
        let timeout = Duration::try_from_secs_f64(timeout)
            .map_err(|_| PyValueError::new_err("invalid request timeout"))?;
        let compression = match compression {
            "raw" => ozzy_bindings::Compression::Raw,
            "lz4" => ozzy_bindings::Compression::Lz4,
            "zstd" => ozzy_bindings::Compression::Zstd,
            _ => {
                return Err(PyValueError::new_err(
                    "compression must be 'raw', 'lz4', or 'zstd'",
                ));
            }
        };
        let batching = ozzy_bindings::Batching {
            compression,
            target_bytes: None,
            inflight_appends: None,
            pending_bytes: None,
        };
        ozzy_bindings::Config::new(target, bounds.into(), capacity.into(), timeout, batching)
            .and_then(|config| config.with_owner_threads(owner_threads))
            .map(Self)
            .map_err(PyValueError::new_err)
    }
}
fn address((id, peer, data_peer, public_key): Address) -> PyResult<ozzy_bindings::Broker> {
    let node = id
        .try_into()
        .map_err(|_| PyValueError::new_err("broker ID must be 16 bytes"))?;
    Ok(ozzy_bindings::Broker {
        node,
        peer,
        data_peer,
        public_key,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn compression_selects_rust_payload_packing() {
        for (codec, expected, queue) in [
            ("raw", false, 1),
            ("lz4", true, 8),
            ("lz4", true, 32),
            ("zstd", true, 8),
            ("raw", false, 64),
        ] {
            let config = Config::new(
                vec![(
                    vec![1; 16],
                    "inproc://peer".into(),
                    "inproc://data".into(),
                    None,
                )],
                (32768, 4096, 8, 32, 2048, 2048),
                (4, 1, 1, queue),
                (5.0, codec, 1, None),
            );
            assert!(config.is_ok());
            if let Ok(config) = config {
                assert_eq!(config.writer.compress_payloads, expected);
                assert_eq!(config.writer.limits.max_records, 8);
                assert_eq!(config.writer.limits.max_parts, 32);
                assert_eq!(config.links.parameters.receive.max_records, 2048);
                assert_eq!(config.links.parameters.receive.max_parts, 2048);
                assert_eq!(
                    config.links.reader.map(|limits| limits.queue_messages),
                    Some(queue)
                );
            }
        }
    }
}
