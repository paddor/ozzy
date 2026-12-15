//! The `ozzy-kafka` process stops on SIGTERM and SIGINT, as a container
//! runtime and a terminal send them. Its broker links connect lazily, so
//! no broker runs here.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod tests {
    mod stress {
        use std::{fs, net::TcpListener, path::PathBuf, process::Stdio, time::Duration};
        use tokio::{
            io::{AsyncBufReadExt, BufReader},
            process::Command,
            time::timeout,
        };

        /// Longest the gateway may take to start serving, and to stop.
        const WAIT: Duration = Duration::from_secs(10);

        /// A one-broker deployment TOML and its shared identity file, on
        /// free loopback ports. No broker serves them.
        struct Deployment {
            /// Holds both files until the test ends.
            _directory: tempfile::TempDir,
            config: PathBuf,
            identity: PathBuf,
        }

        impl Deployment {
            fn new() -> Self {
                let directory = tempfile::tempdir().unwrap();
                let ports: Vec<_> = (0..4)
                    .map(|_| TcpListener::bind("127.0.0.1:0").unwrap())
                    .collect();
                let address = |index: usize| ports[index].local_addr().unwrap();
                let toml = format!(
                    "[cluster]\nmode = \"single\"\n\n[topics.orders]\n\n\
                     [brokers.broker-0.endpoints]\npeer = \"tcp://{}\"\n\
                     data_peer = \"tcp://{}\"\nreader_pub = \"tcp://{}\"\n\
                     kafka = \"tcp://{}\"\n\n[brokers.broker-0.devices.ssd]\n\
                     root = \"{}\"\ncontroller = \"development\"\n",
                    address(0),
                    address(1),
                    address(2),
                    address(3),
                    directory.path().join("data").display(),
                );
                let identity = ozzy_config::Deployment::parse(&toml)
                    .unwrap()
                    .validate()
                    .unwrap()
                    .initialize(uuid::Uuid::now_v7)
                    .unwrap();
                let config = directory.path().join("deployment.toml");
                let identity_path = directory.path().join("shared.identity");
                fs::write(&config, toml).unwrap();
                fs::write(&identity_path, identity.encode().unwrap()).unwrap();
                Self {
                    _directory: directory,
                    config,
                    identity: identity_path,
                }
            }
        }

        /// Start the gateway, send it `signal` once it serves, and check
        /// it exits by itself and successfully.
        async fn stops_on(signal: &str) {
            let deployment = Deployment::new();
            let mut gateway = Command::new(env!("CARGO_BIN_EXE_ozzy-kafka"))
                .arg("--config")
                .arg(&deployment.config)
                .arg("--identity")
                .arg(&deployment.identity)
                .args(["--broker", "broker-0", "--trusted-transport"])
                .stdin(Stdio::null())
                .stderr(Stdio::piped())
                .kill_on_drop(true)
                .spawn()
                .unwrap();
            let mut lines = BufReader::new(gateway.stderr.take().unwrap()).lines();
            // Warnings, such as groups being off, come before it.
            let serving = timeout(WAIT, async {
                while let Some(line) = lines.next_line().await.unwrap() {
                    if line.contains("serving") {
                        return true;
                    }
                }
                false
            });
            assert!(serving.await.unwrap(), "the gateway stopped unserved");
            let pid = gateway.id().unwrap().to_string();
            let sent = Command::new("kill")
                .args(["-s", signal, "--", &pid])
                .status()
                .await
                .unwrap();
            assert!(sent.success());
            let status = timeout(WAIT, gateway.wait())
                .await
                .unwrap_or_else(|_| panic!("gateway ignored SIG{signal}"))
                .unwrap();
            assert!(status.success(), "{status}");
        }

        #[tokio::test(flavor = "current_thread")]
        async fn the_gateway_stops_on_sigterm() {
            stops_on("TERM").await;
        }

        #[tokio::test(flavor = "current_thread")]
        async fn the_gateway_stops_on_sigint() {
            stops_on("INT").await;
        }
    }
}
