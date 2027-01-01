//! Enforces the workspace dependency direction with `cargo metadata`.
//!
//! Only normal dependencies count. Dev and build dependencies may cross layers
//! for tests and benchmarks. `ozzy-bench` may depend on any crate; no crate may
//! depend on it, `ozzy-sim`, or `ozzy-test-alloc` outside dev dependencies.
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::unreachable,
    clippy::too_many_lines,
    clippy::too_many_arguments,
    reason = "test code"
)]

use std::collections::BTreeSet;
use std::process::Command;

use serde_json::Value;

/// Libraries that mark a layer boundary. A normal dependency on one of these
/// must be listed in `ALLOWED`.
const BOUNDARY: &[&str] = &["fanring", "omq-tokio", "rustix", "tokio"];

/// Allowed normal dependencies on workspace crates and boundary libraries.
const ALLOWED: &[(&str, &[&str])] = &[
    ("ozzy-proto", &[]),
    // Deployment validation applies the protocol's endpoint rules.
    ("ozzy-config", &["ozzy-proto"]),
    // Deployment assembly selects storage backends, starts application shards,
    // and binds the shared frontend. Lower layers never depend on the broker.
    (
        "ozzy-broker",
        &[
            "omq-tokio",
            "rustix",
            "ozzy-config",
            "ozzy-io",
            "ozzy-io-aio",
            "ozzy-io-pool",
            "ozzy-journal",
            "ozzy-journal-segment",
            "ozzy-proto",
            "ozzy-replication",
            "ozzy-runtime",
            "tokio",
        ],
    ),
    ("ozzy-io", &["fanring", "tokio"]),
    ("ozzy-test-alloc", &[]),
    ("ozzy-telemetry", &["omq-tokio"]),
    (
        "ozzy-io-pool",
        &["fanring", "rustix", "ozzy-io", "ozzy-telemetry", "tokio"],
    ),
    ("ozzy-io-aio", &["rustix", "ozzy-io", "ozzy-io-pool"]),
    ("ozzy-journal", &["ozzy-proto"]),
    ("ozzy-core", &["ozzy-journal", "ozzy-proto"]),
    (
        "ozzy-replication",
        &["ozzy-core", "ozzy-journal", "ozzy-proto"],
    ),
    // Typed canonical checkpoints, identity overlays, retention floors, and
    // canonical recovery consume `ozzy-core` state. This is the only
    // storage-to-application edge in the workspace.
    (
        "ozzy-journal-segment",
        &[
            "fanring",
            "rustix",
            "ozzy-core",
            "ozzy-io",
            // The legacy writer's AIO adapter remains until actor cutover.
            // Async journal code depends only on the backend-neutral contract.
            "ozzy-io-aio",
            "ozzy-journal",
            "ozzy-proto",
            "ozzy-telemetry",
        ],
    ),
    (
        "ozzy-runtime",
        &[
            "fanring",
            "omq-tokio",
            "ozzy-core",
            "ozzy-io",
            "ozzy-journal",
            "ozzy-journal-segment",
            "ozzy-proto",
            "ozzy-replication",
            "ozzy-telemetry",
            "tokio",
        ],
    ),
    // Feature `deployment` reads the deployment TOML into broker addresses.
    // The admin client's requests wait on an `ozzy-io` signal and tokio's
    // timers.
    (
        "ozzy",
        &[
            "omq-tokio",
            "ozzy-config",
            "ozzy-io",
            "ozzy-proto",
            "ozzy-runtime",
            "tokio",
        ],
    ),
    // Language bindings reuse the public SDK and own no transport or log core.
    ("ozzy-bindings", &["ozzy"]),
    ("ozzy-python", &["ozzy", "ozzy-bindings"]),
    // Java's executor polls SDK futures; all network I/O remains in the SDK.
    ("ozzy-java", &["ozzy", "ozzy-bindings", "tokio"]),
    // A gateway is an SDK client that speaks another protocol to its own
    // clients. Its listener for them is a plain TCP socket. It creates and
    // deletes topics through the broker's admin endpoint, as the console does.
    // Its groups loop waits on an `ozzy-io` signal. Its program raises the limit
    // of open files with `rustix`, and does nothing else with it.
    (
        "ozzy-kafka",
        // It checks a topic's limits by the rule of the brokers.
        &[
            "omq-tokio",
            "ozzy",
            "ozzy-config",
            "ozzy-io",
            "ozzy-proto",
            "rustix",
            "tokio",
        ],
    ),
    // The console core uses only the admin codec. Its terminal frontend adds
    // the SDK's admin client and reads the deployment config for the endpoint.
    ("ozzy-ui", &["ozzy", "ozzy-config", "ozzy-proto", "tokio"]),
    (
        "ozzy-sim",
        &[
            "ozzy-core",
            "ozzy-journal",
            "ozzy-broker",
            "ozzy-config",
            "ozzy-io",
            "ozzy-proto",
            "ozzy-replication",
            "ozzy-runtime",
            "tokio",
        ],
    ),
];

fn workspace_metadata() -> Value {
    let cargo = std::env::var_os("CARGO").unwrap_or_else(|| "cargo".into());
    let manifest = concat!(env!("CARGO_MANIFEST_DIR"), "/Cargo.toml");
    let output = Command::new(cargo)
        .args([
            "metadata",
            "--format-version",
            "1",
            "--no-deps",
            "--offline",
        ])
        .args(["--manifest-path", manifest])
        .output()
        .expect("run cargo metadata");
    assert!(
        output.status.success(),
        "cargo metadata failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    serde_json::from_slice(&output.stdout).expect("cargo metadata JSON")
}

/// User commands as (package, binary). Every other executable, tests
/// included, starts with `ozzy_`, so a process list shows its repository.
/// `ozzy-<command>` binaries leave room for a git-style `ozzy <command>`.
const COMMANDS: &[(&str, &str)] = &[
    ("ozzy-broker", "ozzy"),
    ("ozzy-ui", "ozzy-admin"),
    ("ozzy-ui", "ozzy-tui"),
    ("ozzy-kafka", "ozzy-kafka"),
];

fn tracked(name: &str) -> bool {
    name.starts_with("ozzy") || BOUNDARY.contains(&name)
}

#[test]
fn executable_names_identify_ozzy_and_every_test_file_is_in_a_program() {
    let metadata = workspace_metadata();
    for package in metadata["packages"].as_array().unwrap() {
        let targets = package["targets"].as_array().unwrap();
        for target in targets {
            if target["kind"] != serde_json::json!(["lib"])
                && target["kind"] != serde_json::json!(["custom-build"])
            {
                let name = target["name"].as_str().unwrap();
                let command = target["kind"] == serde_json::json!(["bin"])
                    && COMMANDS.contains(&(package["name"].as_str().unwrap(), name));
                assert!(
                    command || name.starts_with("ozzy_"),
                    "unprefixed executable: {target}"
                );
            }
        }
        let root = std::path::Path::new(package["manifest_path"].as_str().unwrap())
            .parent()
            .unwrap();
        let tests = root.join("tests");
        if !tests.is_dir() {
            continue;
        }
        let registered: BTreeSet<_> = targets
            .iter()
            .filter(|t| t["kind"] == serde_json::json!(["test"]))
            .map(|t| std::path::PathBuf::from(t["src_path"].as_str().unwrap()))
            .collect();
        let programs: String = registered
            .iter()
            .map(|program| std::fs::read_to_string(program).unwrap())
            .collect();
        for entry in std::fs::read_dir(tests).unwrap() {
            let path = entry.unwrap().path();
            let Some(name) = path.file_stem().and_then(|name| name.to_str()) else {
                continue;
            };
            let module = programs.contains(&format!("\nmod {name};\n"));
            assert!(
                registered.contains(&path)
                    || module
                    || path.extension().is_none_or(|extension| extension != "rs"),
                "no test program has {}",
                path.display()
            );
        }
    }
}

fn normal_dependencies(package: &Value) -> BTreeSet<String> {
    package["dependencies"]
        .as_array()
        .expect("dependency list")
        .iter()
        .filter(|dependency| dependency["kind"].is_null())
        .map(|dependency| dependency["name"].as_str().expect("dependency name"))
        .filter(|name| tracked(name))
        .map(str::to_owned)
        .collect()
}

fn simulator_feature_boundary(package: &Value) {
    let feature = package["features"]["broker"].as_array().unwrap();
    for dependency in package["dependencies"].as_array().unwrap() {
        let name = dependency["name"].as_str().unwrap();
        if dependency["kind"].is_null()
            && tracked(name)
            && !["ozzy-core", "ozzy-journal"].contains(&name)
        {
            assert!(
                dependency["optional"] == true
                    && feature.contains(&Value::String(format!("dep:{name}"))),
                "full-product simulator dependency must require its broker feature: {name}"
            );
        }
    }
}

#[test]
fn workspace_crates_only_depend_downward() {
    let metadata = workspace_metadata();
    let packages = metadata["packages"].as_array().expect("package list");
    let mut violations = Vec::new();
    let mut covered = BTreeSet::new();
    for package in packages {
        let name = package["name"].as_str().expect("package name");
        if name == "ozzy-bench" {
            continue;
        }
        let Some((_, allowed)) = ALLOWED.iter().find(|(rule, _)| *rule == name) else {
            violations.push(format!("{name}: no dependency rule"));
            continue;
        };
        covered.insert(name.to_owned());
        if name == "ozzy-sim" {
            simulator_feature_boundary(package);
        }
        for dependency in normal_dependencies(package) {
            if !allowed.contains(&dependency.as_str()) {
                violations.push(format!("{name} -> {dependency}"));
            }
        }
    }
    for (name, _) in ALLOWED {
        assert!(
            covered.contains(*name),
            "dependency rule names a missing crate: {name}"
        );
    }
    assert!(
        violations.is_empty(),
        "dependency direction violations:\n{}",
        violations.join("\n")
    );
}
