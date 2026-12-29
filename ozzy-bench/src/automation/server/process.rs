//! What the local Iggy and Redpanda fixtures share: pinned launches, startup
//! exits, and the CPU audit of every server thread.
use crate::automation::{Result, cpus, isolation};
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    fs,
    path::Path,
    process::{Child, Command},
};

/// A command that runs the program added next on `budget` only.
pub(super) fn pinned(budget: &[usize]) -> Command {
    let mut command = Command::new("taskset");
    command.args(["-c", &cpus::list(budget)]);
    command
}

/// Reject a server that exited before it was ready.
pub(super) fn check_started(child: &mut Child, server: &str, root: &Path) -> Result<()> {
    if let Some(status) = child.try_wait()? {
        return Err(format!(
            "{server} exited during startup: {status}; {}",
            root.display()
        )
        .into());
    }
    Ok(())
}

/// Name and allowed CPUs of every live thread of `pid`, by thread ID. A
/// thread allowed outside `budget` is an error; one that ends meanwhile is not.
pub(super) fn thread_cpus(
    pid: u32,
    budget: &[usize],
    server: &str,
) -> Result<BTreeMap<String, Value>> {
    let mut threads = BTreeMap::new();
    for entry in fs::read_dir(format!("/proc/{pid}/task"))? {
        let entry = entry?;
        let tid = entry.file_name().to_string_lossy().parse::<u32>()?;
        let task = entry.path();
        let result = (|| -> Result<Value> {
            let cpus = isolation::cpus(Some(tid))?;
            if cpus.iter().any(|cpu| !budget.contains(cpu)) {
                return Err(format!("{server} thread escaped CPU budget").into());
            }
            Ok(json!({"name":fs::read_to_string(task.join("comm"))?.trim(),"cpus":cpus}))
        })();
        match result {
            Ok(value) => {
                threads.insert(tid.to_string(), value);
            }
            Err(_) if !task.exists() => (),
            Err(error) => return Err(error),
        }
    }
    if threads.is_empty() {
        return Err(format!("{server} has no live threads").into());
    }
    Ok(threads)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::process::Stdio;

    #[test]
    fn pinned_servers_are_audited_until_they_exit() {
        let cpu = isolation::cpus(None).unwrap()[0];
        let mut child = pinned(&[cpu])
            .arg("cat")
            .stdin(Stdio::piped())
            .stdout(Stdio::null())
            .spawn()
            .unwrap();
        // `taskset` replaces itself with the program once it is pinned.
        let comm = format!("/proc/{}/comm", child.id());
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        while fs::read_to_string(&comm).unwrap().trim() != "cat" {
            assert!(std::time::Instant::now() < deadline);
            std::thread::yield_now();
        }
        let root = Path::new("fixture");
        check_started(&mut child, "Test", root).unwrap();
        let pid = child.id();
        assert_eq!(
            json!(thread_cpus(pid, &[cpu], "Test").unwrap()),
            json!({pid.to_string():{"name":"cat","cpus":[cpu]}})
        );
        let error = thread_cpus(pid, &[cpu + 1], "Test").unwrap_err();
        assert_eq!(error.to_string(), "Test thread escaped CPU budget");

        drop(child.stdin.take());
        child.wait().unwrap();
        let error = check_started(&mut child, "Test", root).unwrap_err();
        assert!(error.to_string().contains("exited during startup"));
    }
}
