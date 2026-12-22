use crate::log::{Scan, Step};
use crate::ring::{Change, Ring};
use crate::wire::frame_fits;
use crate::{Error, Frame, HEADER, Log, Slot};
use core::alloc::Allocator;

/// One writer, latest values and bounded sequence-indexed history.
pub struct Topic<'a, A: Allocator + Copy> {
    log: Log<'a, A>,
    ring: Ring<'a>,
}

/// Only valid for the originating topic. Retain staged frames across short writes.
#[derive(Clone, Copy, PartialEq, Eq)]
pub struct Subscription {
    through: u64,
    phase: Phase,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Phase {
    Scan(Scan, u64),
    Replay,
    ReadyPending,
    Live,
}

impl Subscription {
    pub fn is_ready(&self) -> bool {
        matches!(self.phase, Phase::Live)
    }
}

#[derive(Debug, PartialEq, Eq)]
pub enum TopicError {
    Storage(Error),
    FrameTooLarge,
    Lagged,
    InvalidProgress,
}

impl<'a, A: Allocator + Copy> Topic<'a, A> {
    /// Divide history between eight-byte references and removal keys.
    pub fn new(
        slots: &'a mut [Slot<A>],
        heap: A,
        max_bytes: usize,
        history: &'a mut [u8],
        now: u64,
    ) -> Result<Self, TopicError> {
        let ring = Ring::new(history, 0)?;
        let log = Log::new(slots, heap, max_bytes, now).map_err(TopicError::Storage)?;
        Ok(Self { log, ring })
    }

    /// Set independent byte budgets for references and removed keys.
    pub fn with_history(
        slots: &'a mut [Slot<A>],
        heap: A,
        max_bytes: usize,
        refs: &'a mut [u8],
        keys: &'a mut [u8],
        now: u64,
    ) -> Result<Self, TopicError> {
        let ring = Ring::with_buffers(refs, keys, 0)?;
        let log = Log::new(slots, heap, max_bytes, now).map_err(TopicError::Storage)?;
        Ok(Self { log, ring })
    }

    /// Preloaded sequences precede all retained changes.
    pub fn from_log(log: Log<'a, A>, history: &'a mut [u8]) -> Result<Self, Log<'a, A>> {
        let ring = Ring::new(history, log.head());
        Self::preload(log, ring)
    }

    /// Like from_log, with independent reference and removal-key buffers.
    pub fn from_log_with_history(
        log: Log<'a, A>,
        refs: &'a mut [u8],
        keys: &'a mut [u8],
    ) -> Result<Self, Log<'a, A>> {
        let ring = Ring::with_buffers(refs, keys, log.head());
        Self::preload(log, ring)
    }

    fn preload(log: Log<'a, A>, ring: Result<Ring<'a>, TopicError>) -> Result<Self, Log<'a, A>> {
        if !frame_fits(log.live_bytes() as u64)
            && log
                .iter()
                .any(|e| !frame_fits((e.key.len() + e.value.len()) as u64))
        {
            return Err(log);
        }
        match ring {
            Ok(ring) => Ok(Self { log, ring }),
            Err(_) => Err(log),
        }
    }

    /// Staging budget for a shared snapshot. Streaming readers can continue
    /// beyond this budget. Hosts must abandon a full image without Ready.
    pub fn snapshot_budget(&self) -> Option<usize> {
        self.log
            .len()
            .checked_add(1)?
            .checked_mul(HEADER)?
            .checked_add(self.log.live_bytes())?
            .checked_add(self.ring.bytes())
    }

    pub fn subscribe(&self) -> Subscription {
        self.scan_after(0)
    }

    fn scan_after(&self, after: u64) -> Subscription {
        Subscription {
            through: self.log.head(),
            phase: Phase::Scan(self.log.scan(after), after),
        }
    }

    /// Zero starts a full snapshot. Otherwise the caller must retain its
    /// applied view from this topic lifetime. Both streams certify the
    /// caught-up state with Ready before entering live delivery.
    pub fn resume(&self, after: u64) -> Result<Subscription, TopicError> {
        if after == 0 {
            return Ok(self.subscribe());
        }
        let head = self.log.head();
        match self.ring.check(after, head) {
            Ok(()) => Ok(Subscription {
                through: after,
                phase: Phase::Replay,
            }),
            // A scan can recover puts beyond retention, but cannot tell a
            // reader which keys to remove. Never guess across a removal.
            Err(TopicError::Lagged) if self.ring.can_scan_after(after) => {
                Ok(self.scan_after(after))
            }
            Err(e) => Err(e),
        }
    }

    /// Checks reference retention. A lost removal key is detected by read.
    pub fn has_pending(&self, sub: &Subscription) -> Result<bool, TopicError> {
        self.ring.check(sub.through, self.log.head())?;
        Ok(!sub.is_ready() || sub.through != self.log.head())
    }

    /// Stage one complete frame. Zero means idle or bounded scan work.
    /// On insufficient space retry with a larger buffer. On loss start over.
    pub fn read(&self, sub: &mut Subscription, out: &mut [u8]) -> Result<usize, TopicError> {
        let mut next = *sub;
        let count = self.step(&mut next, out)?;
        *sub = next;
        Ok(count)
    }

    fn step(&self, sub: &mut Subscription, out: &mut [u8]) -> Result<usize, TopicError> {
        let head = self.log.head();
        self.ring.check(sub.through, head)?;
        let encode = |f: Frame<'_>, out: &mut [u8]| {
            f.encode_into(out).map_err(|_| TopicError::FrameTooLarge)
        };
        if let Phase::Scan(scan, after) = &mut sub.phase {
            // A replacement may expire before the scan reaches it. An
            // incremental scan cannot leave the replica's older value alive.
            if *after != 0 && !self.ring.can_scan_after(*after) {
                return Err(TopicError::Lagged);
            }
            match self.log.step(scan) {
                Step::Entry(e) => return encode(Frame::Put(e), out),
                Step::Seek => return Ok(0),
                Step::Done => sub.phase = Phase::Replay,
            }
        }
        // Never freeze a replay head before checking stale references.
        // Once caught up, pin Ready even if a writer runs before the next call.
        if sub.phase == Phase::ReadyPending || sub.through == head {
            if sub.is_ready() {
                return Ok(0);
            }
            sub.phase = Phase::Live;
            return encode(Frame::Ready { head: sub.through }, out);
        }
        // A hot key may leave many consecutive superseded references.
        // Bound each call and yield without output if all were stale.
        const MAX_PROBES: u64 = 256;
        for _ in 0..MAX_PROBES.min(head - sub.through) {
            sub.through += 1;
            let seq = sub.through;
            let n = match self.ring.load(seq) {
                Change::Removal(pos) => self.ring.encode_delete(pos, seq, out)?,
                Change::Slot(index) => match self.log.resolve(index, seq) {
                    Some(entry) => encode(Frame::Put(entry), out)?,
                    None if seq < head => continue,
                    // The newest publication cannot have been superseded.
                    None => return Err(TopicError::InvalidProgress),
                },
            };
            if seq == head && !sub.is_ready() {
                sub.phase = Phase::ReadyPending;
            }
            return Ok(n);
        }
        Ok(0)
    }

    pub fn advance(&mut self, now: u64) -> Result<(), Error> {
        let head = self.log.head();
        self.log
            .advance_with(now, |e| self.ring.deleted(head, e.seq, e.key))
    }

    pub fn put(&mut self, key: &[u8], value: &[u8], expires_at: u64) -> Result<(), TopicError> {
        if !self.ring.fits(key)
            || u32::try_from(value.len()).is_err()
            || !frame_fits(key.len() as u64 + value.len() as u64)
        {
            return Err(TopicError::FrameTooLarge);
        }
        let seq = self
            .log
            .put(key, value, expires_at)
            .map_err(TopicError::Storage)?;
        if expires_at <= self.log.now() {
            self.ring.deleted(seq, seq, key)
        } else {
            self.ring.put(seq, self.log.latest_slot())
        }
        Ok(())
    }

    pub fn delete(&mut self, key: &[u8]) -> Result<(), TopicError> {
        if !self.ring.fits(key) {
            return if self.log.get(key).is_none() {
                Ok(())
            } else {
                Err(TopicError::FrameTooLarge)
            };
        }
        if let Some(seq) = self.log.delete(key).map_err(TopicError::Storage)? {
            self.ring.deleted(seq, seq, key);
        }
        Ok(())
    }
}
