use std::collections::BTreeSet;

use ozzy_config::HostResources;

use crate::StartupError;

/// Discover the calling thread's effective CPU affinity and allowed memory
/// nodes, and the memory and open files its process may have.
/// This is startup validation, not a topology optimizer or an IRQ tuning tool.
#[cfg(target_os = "linux")]
pub fn host_resources() -> Result<HostResources, StartupError> {
    use rustix::thread::{CpuSet, sched_getaffinity};
    use std::collections::BTreeMap;
    use std::fs;

    let affinity =
        sched_getaffinity(None).map_err(|error| StartupError::Host(error.to_string()))?;
    let status = fs::read_to_string("/proc/thread-self/status")
        .map_err(|error| StartupError::Host(error.to_string()))?;
    let memory = status
        .lines()
        .find_map(|line| line.strip_prefix("Mems_allowed_list:"))
        .ok_or_else(|| StartupError::Host("missing allowed memory nodes".to_owned()))?;
    let memory_nodes = parse_id_list(memory.trim())?;
    let mut cpus = BTreeMap::new();
    for cpu in 0..CpuSet::MAX_CPU {
        if !affinity.is_set(cpu) {
            continue;
        }
        cpus.insert(cpu as u32, numa_node(cpu)?);
    }
    Ok(HostResources {
        cpus,
        memory_nodes,
        memory_bytes: memory_bytes()?,
        open_files: open_files(),
        linux_aio: true,
    })
}

/// The memory node that `cpu` belongs to. None on a host that names none.
#[cfg(target_os = "linux")]
fn numa_node(cpu: usize) -> Result<Option<u32>, StartupError> {
    let failed = |error: String| StartupError::Host(error);
    let entries = match std::fs::read_dir(format!("/sys/devices/system/cpu/cpu{cpu}")) {
        Ok(entries) => entries,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(failed(error.to_string())),
    };
    let mut node = None;
    for entry in entries {
        let name = entry
            .map_err(|error| failed(error.to_string()))?
            .file_name();
        if let Some(number) = name.to_string_lossy().strip_prefix("node") {
            let number = number
                .parse::<u32>()
                .map_err(|error| failed(error.to_string()))?;
            if node.replace(number).is_some() {
                return Err(failed("ambiguous CPU NUMA node".to_owned()));
            }
        }
    }
    Ok(node)
}

/// How many files this process may have open once [`raise_open_files`] ran.
#[cfg(target_os = "linux")]
fn open_files() -> u64 {
    use rustix::process::{Resource, getrlimit};
    getrlimit(Resource::Nofile).maximum.unwrap_or(u64::MAX)
}

/// Let this process open as many files as the system allows it. Services and
/// shells start with 1024, for programs that use `select`, and each partition
/// has several files open.
pub(crate) fn raise_open_files() -> std::io::Result<()> {
    #[cfg(target_os = "linux")]
    {
        use rustix::process::{Resource, Rlimit, getrlimit, setrlimit};
        let limit = getrlimit(Resource::Nofile);
        if limit.current != limit.maximum {
            let raised = Rlimit {
                current: limit.maximum,
                ..limit
            };
            setrlimit(Resource::Nofile, raised)?;
        }
    }
    Ok(())
}

/// Physical memory, bounded by the cgroup v2 limits of this process and its
/// ancestors.
#[cfg(target_os = "linux")]
fn memory_bytes() -> Result<u64, StartupError> {
    use std::{fs, path::Path};

    let meminfo = fs::read_to_string("/proc/meminfo")
        .map_err(|error| StartupError::Host(error.to_string()))?;
    let mut limit = meminfo
        .lines()
        .find_map(|line| line.strip_prefix("MemTotal:"))
        .and_then(|value| value.trim().strip_suffix("kB"))
        .and_then(|value| value.trim().parse::<u64>().ok())
        .and_then(|kib| kib.checked_mul(1024))
        .ok_or_else(|| StartupError::Host("missing or invalid MemTotal".to_owned()))?;
    let root = Path::new("/sys/fs/cgroup");
    let groups = fs::read_to_string("/proc/self/cgroup").unwrap_or_default();
    if let Some(group) = groups.lines().find_map(|line| line.strip_prefix("0::")) {
        let mut directory = root.join(group.trim_start_matches('/'));
        while directory.starts_with(root) && directory != root {
            if let Ok(value) = fs::read_to_string(directory.join("memory.max"))
                && let Ok(bytes) = value.trim().parse::<u64>()
            {
                limit = limit.min(bytes);
            }
            directory.pop();
        }
    }
    Ok(limit)
}

#[cfg(not(target_os = "linux"))]
pub fn host_resources() -> Result<HostResources, StartupError> {
    Err(StartupError::Host(
        "native host discovery currently requires Linux".to_owned(),
    ))
}

// Bound expansions even if a damaged fixture contains a huge range. Sparse OS
// identifiers are valid; they are not indexes into an allocation-sized CPU array.
fn parse_id_list(input: &str) -> Result<BTreeSet<u32>, StartupError> {
    const MAX_IDS: usize = 65_536;
    let bad = || StartupError::Host("invalid or excessive kernel ID list".to_owned());
    let mut ids = BTreeSet::new();
    for part in input.split(',') {
        let (first, last) = part.split_once('-').unwrap_or((part, part));
        let first = first.parse::<u32>().map_err(|_| bad())?;
        let last = last.parse::<u32>().map_err(|_| bad())?;
        if first > last || u64::from(last) - u64::from(first) + 1 > MAX_IDS as u64 {
            return Err(bad());
        }
        for id in first..=last {
            if !ids.insert(id) || ids.len() > MAX_IDS {
                return Err(bad());
            }
        }
    }
    Ok(ids)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(target_os = "linux")]
    #[test]
    fn a_broker_may_open_as_many_files_as_its_plan_counts_on() {
        use rustix::process::{Resource, Rlimit, getrlimit, setrlimit};
        let limit = getrlimit(Resource::Nofile);
        let low = Rlimit {
            current: Some(512),
            ..limit
        };
        setrlimit(Resource::Nofile, low).unwrap();
        raise_open_files().unwrap();
        assert_eq!(getrlimit(Resource::Nofile), limit_of(open_files()));
        assert_eq!(getrlimit(Resource::Nofile).maximum, limit.maximum);
    }

    #[cfg(target_os = "linux")]
    fn limit_of(files: u64) -> rustix::process::Rlimit {
        let files = (files != u64::MAX).then_some(files);
        rustix::process::Rlimit {
            current: files,
            maximum: files,
        }
    }

    #[test]
    fn sparse_kernel_ids_are_os_identifiers() {
        assert_eq!(
            parse_id_list("0-2,6,20-21").unwrap(),
            [0, 1, 2, 6, 20, 21].into()
        );
        assert_eq!(parse_id_list("1000000").unwrap(), [1_000_000].into());
    }

    #[test]
    fn malformed_duplicate_and_excessive_ranges_are_rejected() {
        for input in [
            "",
            "2-1",
            "1,,3",
            "1-",
            "-1",
            "0-4294967295",
            "1,1",
            "1-3,3-4",
            "x",
        ] {
            assert!(parse_id_list(input).is_err(), "{input}");
        }
    }
}
