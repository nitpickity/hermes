//! Only a recovering broker accepts offers on the subscription listener.
//! The generation identifies a lifetime. Donors must be trusted.
use super::*;
use hermes_core::{
    Frame, Log,
    client::{Recovery, SELECT_DONOR, offer_prefix},
};
use std::net::Shutdown;

const OFFER: usize = 37;

/// Offer a frozen replica to a recovering broker. Use the generation of
/// the original source. Configure socket timeouts before calling. A successful
/// transfer does not imply the replacement successfully started serving.
pub fn offer_recovery(
    mut socket: TcpStream,
    generation: u128,
    view: &Recovery<'_, impl core::alloc::Allocator + Copy>,
) -> io::Result<()> {
    socket.write_all(&view.offer(generation))?;
    let mut request = [0];
    socket.read_exact(&mut request)?;
    if request != [SELECT_DONOR] {
        return Err(invalid("invalid export request"));
    }
    let mut header = [0; HEADER];
    for frame in view.frames() {
        for bytes in frame
            .encode(&mut header)
            .map_err(|_| invalid("invalid export frame"))?
        {
            socket.write_all(bytes)?;
        }
    }
    socket.shutdown(Shutdown::Write)
}

struct Candidate {
    socket: Socket,
    admitted: Instant,
    offer: [u8; OFFER],
    used: usize,
}

impl Candidate {
    fn head(&self) -> u64 {
        let mut head = [0; 8];
        head.copy_from_slice(&self.offer[25..33]);
        u64::from_be_bytes(head)
    }

    fn count(&self) -> u32 {
        let mut count = [0; 4];
        count.copy_from_slice(&self.offer[33..]);
        u32::from_be_bytes(count)
    }

    fn collect(&mut self, expected: &[u8; 25], slots: usize) -> bool {
        if self.used == OFFER {
            return true;
        }
        if self.socket.handshaking() && self.admitted.elapsed() >= Duration::from_secs(30) {
            return false;
        }
        let events = self.socket.interest(READ);
        match self.socket.ready(events, events) {
            Ok(READ) => {}
            Ok(_) => return true,
            Err(e) => return keep::<()>(Err(e)),
        }
        match self.socket.read(&mut self.offer[self.used..]) {
            Ok(0) => return false,
            Ok(n) => self.used += n,
            Err(e) => {
                return matches!(
                    e.kind(),
                    io::ErrorKind::WouldBlock | io::ErrorKind::Interrupted
                );
            }
        }
        // Ordinary subscribers may be reconnecting too. Release their slots
        // as soon as the prefix differs instead of waiting for a full offer.
        let n = self.used.min(expected.len());
        if self.offer[..n] != expected[..n] {
            return false;
        }
        self.used < OFFER
            || (self.head() != 0
                && self.count() as usize <= slots
                && u64::from(self.count()) <= self.head())
    }
}

pub(super) struct Discovery {
    pub generation: u128,
    pub window: Duration,
    pub transfer: Duration,
}

impl Discovery {
    fn discover(&self, listener: &TcpListener, limits: &Limits) -> io::Result<Vec<Candidate>> {
        listener.set_nonblocking(true)?;
        let expected = offer_prefix(self.generation);
        let mut peers = Vec::new();
        peers.try_reserve_exact(limits.subscribers)?;
        writeln!(
            io::stderr(),
            "recovering {} generation {:032x}",
            listener.local_addr()?,
            self.generation
        )?;
        let start = Instant::now();
        while start.elapsed() < self.window {
            for _ in 0..32 {
                if peers.len() == limits.subscribers {
                    break;
                }
                match listener.accept() {
                    Ok((socket, _)) => {
                        if let Ok(socket) = limits.transport.accept(socket) {
                            peers.push(Candidate {
                                socket,
                                admitted: Instant::now(),
                                offer: [0; OFFER],
                                used: 0,
                            });
                        }
                    }
                    Err(e) if e.kind() == io::ErrorKind::WouldBlock => break,
                    Err(e)
                        if matches!(
                            e.kind(),
                            io::ErrorKind::Interrupted | io::ErrorKind::ConnectionAborted
                        ) =>
                    {
                        continue;
                    }
                    Err(e) => return Err(e),
                }
            }
            peers.retain_mut(|peer| peer.collect(&expected, limits.slots));
            if peers.len() == limits.subscribers && peers.iter().all(|p| p.used == OFFER) {
                break;
            }
            std::thread::sleep(Duration::from_millis(5));
        }
        peers.retain(|p| p.used == OFFER);
        peers.sort_unstable_by_key(Candidate::head);
        Ok(peers)
    }

    pub(super) fn restore<'a, A: core::alloc::Allocator + Copy>(
        &self,
        listener: &TcpListener,
        limits: &Limits,
        slots: &'a mut [Slot<A>],
        heap: A,
    ) -> io::Result<Log<'a, A>> {
        let candidates = self.discover(listener, limits)?;
        let mut bytes = buffer(limits.frame)?;
        let mut storage = slots;
        for donor in candidates.into_iter().rev() {
            // Keep every positive deadline until validation finishes so even
            // duplicate keys that expire during transfer are detectable.
            let mut log = Log::new(storage, heap, limits.arena, 0)
                .map_err(|_| invalid("invalid recovery storage"))?;
            let head = donor.head();
            match donor.transfer(
                &mut log,
                &mut bytes,
                self.transfer,
                limits.transport.compression,
            ) {
                Ok(()) => {
                    log.advance(now())
                        .map_err(|_| invalid("invalid recovery time"))?;
                    writeln!(io::stderr(), "restored {} keys from head {head}", log.len())?;
                    return Ok(log);
                }
                Err(e) => {
                    writeln!(
                        io::stderr(),
                        "discarded incomplete recovery at head {head}: {e}"
                    )?;
                    (storage, _, _) = log.into_storage();
                }
            }
        }
        Err(io::Error::other(
            "no complete recovery snapshot; refusing to start empty",
        ))
    }
}

impl Candidate {
    fn transfer(
        self,
        log: &mut Log<'_, impl core::alloc::Allocator + Copy>,
        bytes: &mut [u8],
        timeout: Duration,
        compression: Compression,
    ) -> io::Result<()> {
        let (head, count) = (self.head(), self.count());
        let mut socket = self.socket;
        let mut decoder = compression.decoder()?;
        let start = Instant::now();
        // Keep the socket nonblocking so a partial TLS record cannot extend
        // the deadline. The selection byte is never compressed.
        let wait = |socket: &mut Socket, desired| -> io::Result<()> {
            loop {
                let left = timeout.saturating_sub(start.elapsed());
                if left.is_zero() {
                    return Err(io::ErrorKind::TimedOut.into());
                }
                let events = socket.interest(desired);
                if events == READ && socket.buffered() {
                    return Ok(());
                }
                let mut event = watch(socket, events);
                let millis = left.as_millis().clamp(1, i32::MAX as u128) as i32;
                unix::wait(std::slice::from_mut(&mut event), millis)?;
                if socket.ready(events, event.revents)? & desired != 0 {
                    return Ok(());
                }
            }
        };
        wait(&mut socket, WRITE)?;
        socket.write_all(&[SELECT_DONOR])?;
        import(log, head, count, bytes, |buf| {
            loop {
                if start.elapsed() >= timeout {
                    return Err(io::ErrorKind::TimedOut.into());
                }
                if let Some(n) = decoder.read(buf, |dst| {
                    wait(&mut socket, READ)?;
                    socket.read(dst)
                })? {
                    return Ok(n);
                }
            }
        })
    }
}

// Only called on private, initially empty storage. Any error discards it.
fn import(
    log: &mut Log<'_, impl core::alloc::Allocator + Copy>,
    head: u64,
    count: u32,
    bytes: &mut [u8],
    mut read: impl FnMut(&mut [u8]) -> io::Result<usize>,
) -> io::Result<()> {
    let mut used = 0;
    loop {
        if used == bytes.len() {
            return Err(invalid("recovery frame too large"));
        }
        let n = read(&mut bytes[used..])?;
        if n == 0 {
            return Err(io::ErrorKind::UnexpectedEof.into());
        }
        used += n;
        let mut input = &bytes[..used];
        while let Some((frame, rest)) = Frame::decode_bounded(input, bytes.len())
            .map_err(|_| invalid("invalid recovery frame"))?
        {
            match frame {
                Frame::Put(e)
                    if log.head() < u64::from(count)
                        && e.seq == log.head() + 1
                        && e.expires_at != 0
                        && log.get(e.key).is_none() =>
                {
                    log.put(e.key, e.value, e.expires_at)
                        .map_err(|_| invalid("snapshot exceeds recovery capacity"))?;
                }
                Frame::Ready { head: end } if end == head && log.head() == u64::from(count) => {
                    if !rest.is_empty() || read(&mut [0])? != 0 {
                        return Err(invalid("trailing recovery bytes"));
                    }
                    return Ok(());
                }
                _ => return Err(invalid("inconsistent recovery snapshot")),
            }
            input = rest;
        }
        let left = input.len();
        bytes.copy_within(used - left..used, 0);
        used = left;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use hermes_core::Entry;

    fn put(seq: u64, key: &'static [u8], expires_at: u64) -> Frame<'static> {
        Frame::Put(Entry {
            seq,
            key,
            value: b"v",
            expires_at,
        })
    }

    fn wire(frames: &[Frame<'_>]) -> Vec<u8> {
        frames
            .iter()
            .flat_map(|frame| frame.encode(&mut [0; HEADER]).unwrap().concat())
            .collect()
    }

    #[test]
    fn fragmented_snapshot_expires_at_original_deadline() {
        let data = wire(&[put(1, b"a", 10), put(2, b"b", 11), Frame::Ready { head: 9 }]);
        for chunk in 1..=data.len() {
            let mut slots = [Slot::EMPTY; 2];
            let mut log = Log::new(&mut slots, std::alloc::System, 4, 0).unwrap();
            let mut input = data.as_slice();
            import(&mut log, 9, 2, &mut [0; HEADER + 2], |out| {
                let n = chunk.min(out.len());
                input.read(&mut out[..n])
            })
            .unwrap();
            log.advance(10).unwrap();
            assert!(log.get(b"a").is_none());
            assert_eq!(log.get(b"b").unwrap().expires_at, 11);
        }
    }

    #[test]
    fn reject_invalid_or_incomplete_images() {
        let ready = Frame::Ready { head: 9 };
        let a = put(1, b"a", 10);
        let b = put(2, b"b", 10);
        let valid = wire(&[a, b, ready]);
        let reject = |mut input: &[u8], budget| {
            let mut slots = [Slot::EMPTY; 2];
            let mut log = Log::new(&mut slots, std::alloc::System, budget, 0).unwrap();
            assert!(import(&mut log, 9, 2, &mut [0; 128], |buf| input.read(buf)).is_err());
        };
        for cut in 0..valid.len() {
            reject(&valid[..cut], 4);
        }
        reject(&valid, 3);
        for bad in [
            wire(&[a, ready]),
            wire(&[b, a, ready]),
            wire(&[a, put(2, b"a", 10), ready]),
            wire(&[a, b, Frame::Ready { head: 10 }]),
            wire(&[a, b, ready, ready]),
            wire(&[a, Frame::Delete { seq: 2, key: b"a" }, ready]),
        ] {
            reject(&bad, 4);
        }
    }
}
