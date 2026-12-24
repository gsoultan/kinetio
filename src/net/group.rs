//! Sockets on one port, one per core, steered by receiving CPU: what
//! [`UdpGroup`](super::UdpGroup) and [`TcpGroup`](super::TcpGroup) share.

use std::io;
use std::net::{SocketAddr, ToSocketAddrs};
use std::sync::atomic::{AtomicI32, Ordering};

use crate::sys;

/// `SO_REUSEPORT` sockets bound in order, with a program that picks the one
/// belonging to the CPU a packet arrived on. Closes those nobody took.
///
/// The sockets are only closed through the ring once a runtime owns them;
/// until then they are plain fds.
#[derive(Debug)]
pub(crate) struct FdGroup {
    addr: SocketAddr,
    /// `-1` once taken.
    fds: Box<[AtomicI32]>,
}

impl FdGroup {
    /// Make one socket per entry of `cpus` with `open`, which binds an
    /// `SO_REUSEPORT` socket to the address it is given and hands over its
    /// fd, and steer packets received on `cpus[i]` to socket `i`.
    pub(crate) fn bind(
        addr: impl ToSocketAddrs,
        cpus: &[usize],
        open: impl Fn(&SocketAddr) -> io::Result<i32>,
    ) -> io::Result<FdGroup> {
        if cpus.is_empty() {
            return Err(io::Error::new(io::ErrorKind::InvalidInput, "no CPUs"));
        }
        let mut group = FdGroup {
            addr: super::first_addr(addr)?,
            fds: cpus.iter().map(|_| AtomicI32::new(-1)).collect(),
        };
        // On an error, dropping `group` closes the sockets made so far.
        for slot in group.fds.iter_mut() {
            let fd = open(&group.addr)?;
            *slot.get_mut() = fd;
            if group.addr.port() == 0 {
                group.addr = sys::getsockname(fd)?;
            }
        }
        // Attaching to one socket applies the program to the whole group.
        sys::attach_reuseport_cbpf(*group.fds[0].get_mut(), &steer_by_cpu(cpus))?;
        Ok(group)
    }

    /// Hand over socket `index`, once.
    pub(crate) fn take(&self, index: usize) -> io::Result<i32> {
        let slot = self.fds.get(index).ok_or_else(|| {
            io::Error::new(io::ErrorKind::InvalidInput, "no such socket in the group")
        })?;
        match slot.swap(-1, Ordering::AcqRel) {
            -1 => Err(io::Error::new(
                io::ErrorKind::AlreadyExists,
                "socket already taken",
            )),
            fd => Ok(fd),
        }
    }

    pub(crate) fn len(&self) -> usize {
        self.fds.len()
    }

    pub(crate) fn local_addr(&self) -> SocketAddr {
        self.addr
    }
}

impl Drop for FdGroup {
    fn drop(&mut self) {
        for slot in self.fds.iter() {
            let fd = slot.swap(-1, Ordering::AcqRel);
            if fd >= 0 {
                sys::close(fd);
            }
        }
    }
}

/// A classic BPF program returning `i` for a packet received on
/// `cpus[i]`, and an out-of-range index (hash fallback) otherwise.
fn steer_by_cpu(cpus: &[usize]) -> Vec<sys::sock_filter> {
    const LD_W_ABS: u16 = 0x20; // BPF_LD | BPF_W | BPF_ABS
    const ALU_SUB_K: u16 = 0x14; // BPF_ALU | BPF_SUB | BPF_K
    const JEQ_K: u16 = 0x15; // BPF_JMP | BPF_JEQ | BPF_K
    const RET_K: u16 = 0x06; // BPF_RET | BPF_K
    const RET_A: u16 = 0x16; // BPF_RET | BPF_A
                             // SKF_AD_OFF + SKF_AD_CPU: the CPU handling the packet.
    const AD_CPU: u32 = (-0x1000i32 + 36) as u32;
    let ins = |code, jt, jf, k| sys::sock_filter { code, jt, jf, k };
    let mut prog = vec![ins(LD_W_ABS, 0, 0, AD_CPU)];
    let base = cpus[0];
    let consecutive = cpus.iter().enumerate().all(|(i, &c)| c == base + i);
    if consecutive {
        // cpu - base is the index; a CPU below `base` wraps to a huge
        // index, and one past the end is out of range: both hash.
        if base != 0 {
            prog.push(ins(ALU_SUB_K, 0, 0, base as u32));
        }
        prog.push(ins(RET_A, 0, 0, 0));
    } else {
        for (i, &cpu) in cpus.iter().enumerate() {
            // Equal: fall through to the return; otherwise skip it. The
            // first core of a CPU listed twice wins.
            prog.push(ins(JEQ_K, 0, 1, cpu as u32));
            prog.push(ins(RET_K, 0, 0, i as u32));
        }
        prog.push(ins(RET_K, 0, 0, u32::MAX));
    }
    prog
}

#[cfg(test)]
mod tests {
    use super::steer_by_cpu;

    #[test]
    fn steering_programs() {
        assert_eq!(steer_by_cpu(&[0, 1, 2, 3]).len(), 2);
        assert_eq!(steer_by_cpu(&[4, 5]).len(), 3);
        let p = steer_by_cpu(&[0, 2, 4]);
        assert_eq!(p.len(), 1 + 2 * 3 + 1);
        assert_eq!(p[3].k, 2);
        assert_eq!(p[4].k, 1);
    }
}
