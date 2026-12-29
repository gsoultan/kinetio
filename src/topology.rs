//! CPU and NUMA topology, read from `/sys` with no dependencies.
//!
//! Thread-per-core runtimes are fastest when each core's memory stays on its
//! own NUMA node. Use these helpers to choose which CPUs a runtime runs on,
//! for example one runtime per node:
//!
//! ```no_run
//! for node in kinetio::topology::numa_nodes() {
//!     let cpus = node.cpus.clone();
//!     std::thread::spawn(move || {
//!         kinetio::Builder::new()
//!             .cpus(cpus)
//!             .run(|_core| async { /* serve */ })
//!     });
//! }
//! ```

use std::io;

use crate::sys;

/// One NUMA node and the CPUs on it that this process may use.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NumaNode {
    /// The node number, as in `/sys/devices/system/node/node<id>`.
    pub id: usize,
    /// CPUs of this node that this process may use, in order.
    pub cpus: Vec<usize>,
}

/// CPUs this process may run on (its affinity mask), in order.
pub fn cpus() -> Vec<usize> {
    sys::allowed_cpus()
}

/// The CPU the calling thread runs on now.
pub fn current_cpu() -> io::Result<usize> {
    sys::getcpu().map(|(cpu, _)| cpu)
}

/// The NUMA node the calling thread runs on now.
pub fn current_node() -> io::Result<usize> {
    sys::getcpu().map(|(_, node)| node)
}

/// NUMA nodes with at least one CPU this process may use. Machines without
/// NUMA information (or containers that hide it) report one node, 0, with
/// every allowed CPU.
pub fn numa_nodes() -> Vec<NumaNode> {
    let allowed = sys::allowed_cpus();
    let mut nodes = Vec::new();
    if let Ok(dir) = std::fs::read_dir("/sys/devices/system/node") {
        for entry in dir.flatten() {
            let name = entry.file_name();
            let Some(id) = name
                .to_str()
                .and_then(|n| n.strip_prefix("node"))
                .and_then(|n| n.parse::<usize>().ok())
            else {
                continue;
            };
            let Ok(list) = std::fs::read_to_string(entry.path().join("cpulist")) else {
                continue;
            };
            let cpus: Vec<usize> = parse_cpu_list(&list)
                .into_iter()
                .filter(|c| allowed.contains(c))
                .collect();
            if !cpus.is_empty() {
                nodes.push(NumaNode { id, cpus });
            }
        }
    }
    if nodes.is_empty() {
        nodes.push(NumaNode {
            id: 0,
            cpus: allowed,
        });
    }
    nodes.sort_by_key(|n| n.id);
    nodes
}

/// The NUMA node of `cpu`, if the kernel reports one.
pub fn node_of_cpu(cpu: usize) -> Option<usize> {
    numa_nodes()
        .into_iter()
        .find(|n| n.cpus.contains(&cpu))
        .map(|n| n.id)
}

/// More CPUs than any machine has.
pub(crate) const MAX_CPUS: usize = 1 << 16;

/// Parse the kernel's CPU list format, such as `0-3,8,10-11`. Of a list of
/// more than 65536 CPUs, which no machine has, only so many are returned.
pub fn parse_cpu_list(s: &str) -> Vec<usize> {
    let mut out = Vec::new();
    for part in s.trim().split(',').filter(|p| !p.is_empty()) {
        let (a, b) = part.split_once('-').unwrap_or((part, part));
        if let (Ok(a), Ok(b)) = (a.trim().parse::<usize>(), b.trim().parse::<usize>()) {
            out.extend((a..=b).take(MAX_CPUS - out.len()));
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cpu_list_format() {
        assert_eq!(parse_cpu_list("0-3,8,10-11\n"), vec![0, 1, 2, 3, 8, 10, 11]);
        assert_eq!(parse_cpu_list(""), Vec::<usize>::new());
        assert_eq!(parse_cpu_list("5"), vec![5]);
        assert_eq!(parse_cpu_list("x,3-1, 2 - 3 ,7"), vec![2, 3, 7]);
    }

    #[cfg_attr(miri, ignore = "Miri has a machine of its own")]
    #[test]
    fn every_allowed_cpu_is_on_a_node() {
        let mut all: Vec<usize> = numa_nodes().into_iter().flat_map(|n| n.cpus).collect();
        all.sort_unstable();
        assert_eq!(all, cpus());
        // macOS and FreeBSD do not say which CPU a thread runs on.
        #[cfg(not(any(target_os = "macos", target_os = "freebsd")))]
        assert!(current_cpu().is_ok());
    }
}
