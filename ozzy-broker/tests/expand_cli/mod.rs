//! `ozzy expand` from the shell: a single broker provisioned with the CLI
//! becomes the first of three, and the other two join.

use super::*;

/// A deployment of `brokers` below `directory`: one small topic, loopback
/// endpoints, one device each, and `expanded_from = "a"` for three. Its
/// cluster ID is fixed; `init` makes every other ID at random.
fn config(directory: &Path, brokers: &[&str]) -> String {
    use std::fmt::Write;
    let three = brokers.len() == 3;
    let mut text = "[cluster]\nid = \"0193f3c8-6a5e-7c1d-9b2a-4e6f8a0b1c2d\"\n".to_owned();
    if three {
        text.push_str("mode = \"three\"\nexpanded_from = \"a\"\n");
    } else {
        text.push_str("mode = \"single\"\n");
    }
    for (index, name) in brokers.iter().enumerate() {
        let port = 7400 + 10 * index;
        let endpoint = |offset: usize| format!("\"tcp://127.0.0.1:{}\"", port + offset);
        writeln!(text, "\n[brokers.{name}.endpoints]").unwrap();
        writeln!(text, "peer = {}", endpoint(0)).unwrap();
        writeln!(text, "data_peer = {}", endpoint(1)).unwrap();
        writeln!(text, "reader_pub = {}", endpoint(2)).unwrap();
        if three {
            writeln!(text, "broker_peer = {}", endpoint(3)).unwrap();
            writeln!(text, "follower_pub = {}", endpoint(4)).unwrap();
        }
        writeln!(text, "\n[brokers.{name}.devices.ssd]").unwrap();
        writeln!(text, "root = \"{}\"", directory.join(name).display()).unwrap();
        writeln!(text, "controller = \"local\"").unwrap();
    }
    text.push_str("\n[topics.orders]\npartitions = 1\nsegment_bytes = 1048576\n");
    text.push_str("max_append_bytes = 65536\n");
    text
}

/// Run `ozzy --config config args`, returning its stdout, or its stderr as
/// the error.
fn ozzy(config: &Path, args: &[&str], paths: &[&Path]) -> Result<String, String> {
    let mut command = command(config);
    command.args(args);
    for path in paths {
        command.arg(path);
    }
    let output = command.output().unwrap();
    if output.status.success() {
        Ok(String::from_utf8_lossy(&output.stdout).into_owned())
    } else {
        Err(String::from_utf8_lossy(&output.stderr).into_owned())
    }
}

/// `init-broker`, `init-volumes` and `format` for `broker`, with the shared
/// identity at `identity`.
fn provision(config: &Path, broker: &str, identity: &Path, local: &Path) -> Result<String, String> {
    let mut last = String::new();
    for step in ["init-broker", "init-volumes", "format"] {
        last = ozzy(
            config,
            &[step, "--broker", broker, "--identity"],
            &[identity, Path::new("--local-identity"), local],
        )?;
    }
    Ok(last)
}

#[cfg(target_os = "linux")]
#[test]
fn cli_expand_turns_a_single_broker_into_the_first_of_three() {
    let directory = tempfile::tempdir().unwrap();
    let root = directory.path();
    for name in ["a", "b", "c"] {
        fs::create_dir_all(root.join(name)).unwrap();
    }
    let single = root.join("single.toml");
    let three = root.join("three.toml");
    fs::write(&single, config(root, &["a"])).unwrap();
    fs::write(&three, config(root, &["a", "b", "c"])).unwrap();
    let identity = root.join("shared.identity");
    let local = |name: &str| root.join(format!("{name}.identity"));
    ozzy(&single, &["init", "--identity"], &[&identity]).unwrap();
    provision(&single, "a", &identity, &local("a")).unwrap();

    // Only the source expands, and only once it is the named source.
    let other = ozzy(
        &three,
        &["expand", "--broker", "b", "--identity"],
        &[&identity, Path::new("--local-identity"), &local("a")],
    );
    assert!(other.unwrap_err().contains("not the source"));
    for _ in 0..2 {
        let expanded = ozzy(
            &three,
            &["expand", "--broker", "a", "--identity"],
            &[&identity, Path::new("--local-identity"), &local("a")],
        )
        .unwrap();
        assert!(expanded.contains("1 configured partitions"), "{expanded}");
    }
    let shared = ozzy_config::DeploymentIdentity::decode(&fs::read_to_string(&identity).unwrap());
    assert_eq!(shared.unwrap().mode, ozzy_config::DeploymentMode::Three);

    // The source keeps its stores; the others join as newcomers.
    let refused = ozzy(
        &three,
        &["format", "--broker", "a", "--identity"],
        &[&identity, Path::new("--local-identity"), &local("a")],
    );
    assert!(refused.is_err());
    for name in ["b", "c"] {
        let joined = provision(&three, name, &identity, &local(name)).unwrap();
        assert!(joined.contains("joins the expansion"), "{joined}");
        assert!(root.join(name).join("OZZY_JOINING").exists());
    }
}
