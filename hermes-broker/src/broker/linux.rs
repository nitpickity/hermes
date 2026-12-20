//! Linux poll(2) and process shutdown signals. Keep the ABI boundary here.
//! For the epoll comparison, see hermes-broker/benchmarks/README.md#why-the-broker-uses-poll.
#![allow(unsafe_code)]
use std::ffi::{c_int, c_short, c_ulong};
use std::io;
use std::sync::atomic::{AtomicBool, Ordering};

pub(super) const READ: c_short = 1;
pub(super) const WRITE: c_short = 4;
#[repr(C)]
pub(super) struct Interest {
    pub fd: c_int,
    pub events: c_short,
    pub ready: c_short,
}

unsafe extern "C" {
    fn poll(fds: *mut Interest, count: c_ulong, timeout: c_int) -> c_int;
    fn signal(sig: c_int, handler: extern "C" fn(c_int)) -> *mut ();
}

pub(super) fn wait(set: &mut [Interest], timeout_ms: c_int) -> io::Result<()> {
    // SAFETY: Interest matches Linux struct pollfd. The slice is exclusively
    // borrowed for the call and nfds_t is unsigned long on Linux.
    let result = unsafe { poll(set.as_mut_ptr(), set.len() as c_ulong, timeout_ms) };
    if result < 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

static STOP: AtomicBool = AtomicBool::new(false);
extern "C" fn stop(_: c_int) {
    STOP.store(true, Ordering::Relaxed);
}

pub(super) fn shutdown_signals() -> io::Result<impl Fn() -> bool> {
    for sig in [2, 15] {
        // SAFETY: SIGINT and SIGTERM use the C signal handler ABI. The
        // handler has static lifetime and performs only an atomic store.
        if unsafe { signal(sig, stop) } as usize == usize::MAX {
            return Err(io::Error::last_os_error());
        }
    }
    Ok(|| !STOP.load(Ordering::Relaxed))
}
