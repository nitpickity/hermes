//! Unix poll(2) and process shutdown signals. Keep the ABI boundary here.
//! Scheduling and readiness rules are documented in hermes-broker/README.md.
#![allow(unsafe_code)]
use std::ffi::c_int;
use std::io;
use std::sync::atomic::{AtomicBool, Ordering};

pub(crate) use libc::{POLLIN as READ, POLLOUT as WRITE, pollfd as Interest};

pub(super) fn wait(set: &mut [Interest], timeout_ms: c_int) -> io::Result<()> {
    let count = libc::nfds_t::try_from(set.len()).map_err(|_| io::ErrorKind::InvalidInput)?;
    // SAFETY: poll has exclusive access to exactly count entries for this call.
    let result = unsafe { libc::poll(set.as_mut_ptr(), count, timeout_ms) };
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
    for sig in [libc::SIGINT, libc::SIGTERM] {
        // SAFETY: SIGINT and SIGTERM use the C signal handler ABI. The
        // handler has static lifetime and performs only an atomic store.
        if unsafe { libc::signal(sig, stop as *const () as libc::sighandler_t) } == libc::SIG_ERR {
            return Err(io::Error::last_os_error());
        }
    }
    Ok(|| !STOP.load(Ordering::Relaxed))
}
