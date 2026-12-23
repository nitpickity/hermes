use super::*;
use crate::stream::Reader;
use hermes_core::{
    Frame,
    client::{Join, Subscriber},
};
use parking_lot::{FairMutex as Mutex, FairMutexGuard as MutexGuard};
use std::future::poll_fn;
use std::time::{SystemTime, UNIX_EPOCH};
use tokio::sync::watch;
use tokio::time::{self, sleep};

/// Loading hides the map, including during same-lifetime catch-up.
/// Disconnected, donating and terminal views can be stale.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Phase {
    Loading,
    Live,
    Disconnected,
    Donating,
    Terminal,
}

#[derive(Clone, Debug)]
pub struct Status {
    pub phase: Phase,
    /// None means there is no complete map. Some(0) is a valid empty snapshot.
    pub head: Option<u64>,
    pub cause: Option<Arc<Error>>,
}

impl Status {
    pub fn is_stale(&self) -> bool {
        self.phase != Phase::Live
    }
}

/// A value and its status sampled under the same lock.
#[derive(Debug)]
pub struct Read {
    pub value: Option<Vec<u8>>,
    pub status: Status,
}

/// Clones share a single map and task. The last drop cancels the task.
#[derive(Clone)]
pub struct Subscription {
    view: Arc<Shared>,
    stop: watch::Sender<()>,
}

impl Subscription {
    fn lock(&self) -> MutexGuard<'_, View> {
        let mut view = self.view.lock();
        // A runtime can be dropped while a clone is held on another thread.
        if self.stop.is_closed() && view.phase != Phase::Terminal {
            view.disconnect(Error::TaskFailed, Phase::Terminal);
        }
        view
    }

    /// Copy the current value, including from a stale complete map. A private
    /// map gives [Error::Unavailable]. An absent key gives Ok(None).
    pub fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>, Error> {
        Ok(self.read(key)?.value)
    }

    pub fn read(&self, key: &[u8]) -> Result<Read, Error> {
        self.lock().read(key, now()?)
    }

    pub fn status(&self) -> Status {
        self.lock().status()
    }

    /// Stop all clones and wait until the socket and task have been released.
    pub async fn close(&self) -> Result<(), Error> {
        self.stop.send_replace(());
        self.stop.closed().await;
        if matches!(self.status().cause.as_deref(), Some(Error::TaskFailed)) {
            return Err(Error::TaskFailed);
        }
        Ok(())
    }
}

// The macro owns the Vec and enforces that the unique borrower drops first.
// Only the mutex owner can access the subscriber or reclaim its slots.
#[ouroboros::self_referencing]
struct Map {
    slots: Vec<Slot<System>>,
    #[borrows(mut slots)]
    #[covariant]
    sub: Subscriber<'this, System>,
}

fn map(slots: Vec<Slot<System>>, limit: usize, now: u64) -> Result<Map, Error> {
    Map::try_new(slots, |s| Subscriber::new(s, System, limit, now)).map_err(Error::Storage)
}

fn now() -> Result<u64, Error> {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|t| t.as_secs())
        .map_err(|_| Error::Storage(StorageError::TimeReversed))
}

pub(super) type Shared = Mutex<View>;

pub(super) struct View {
    // Taken only under the lock while reusing the slots for a new lifetime.
    map: Option<Map>,
    phase: Phase,
    cause: Option<Arc<Error>>,
    // The subscriber's time stands still during an export. Reads must
    // still detect clock reversal and never redisplay expired values.
    observed: u64,
}

impl View {
    fn new(slots: usize, limit: usize) -> Result<Self, Error> {
        let observed = now()?;
        Ok(Self {
            map: Some(map(buffer(slots)?, limit, observed)?),
            observed,
            phase: Phase::Loading,
            cause: None,
        })
    }

    pub(super) fn sub(&self) -> Result<&Subscriber<'_, System>, Error> {
        self.map
            .as_ref()
            .map(Map::borrow_sub)
            .ok_or(Error::Unavailable)
    }

    fn map(&mut self) -> Result<&mut Map, Error> {
        self.map.as_mut().ok_or(Error::Unavailable)
    }

    fn status(&self) -> Status {
        Status {
            phase: self.phase,
            head: self.map.as_ref().and_then(|m| m.borrow_sub().head()),
            cause: self.cause.clone(),
        }
    }

    fn advance(&mut self, time: u64) -> Result<(), Error> {
        if time < self.observed {
            return Err(Error::Storage(StorageError::TimeReversed));
        }
        if self.phase != Phase::Donating {
            self.map()?
                .with_sub_mut(|s| s.advance(time))
                .map_err(Error::Storage)?;
        }
        self.observed = time;
        Ok(())
    }

    fn read(&mut self, key: &[u8], time: u64) -> Result<Read, Error> {
        self.advance(time)?;
        let sub = self.sub()?;
        sub.head().ok_or(Error::Unavailable)?;
        let value = sub
            .entry(key)
            .filter(|e| time < e.expires_at)
            .map(|e| copy(e.value))
            .transpose()?;
        Ok(Read {
            value,
            status: self.status(),
        })
    }

    fn apply(&mut self, frame: Frame<'_>) -> Result<(), Error> {
        self.advance(now()?)?;
        self.map()?.with_sub_mut(|s| s.apply(frame))?;
        if matches!(frame, Frame::Ready { .. }) {
            self.phase = Phase::Live;
            self.cause = None;
        }
        Ok(())
    }

    fn disconnect(&mut self, cause: Error, phase: Phase) {
        if let Some(map) = self.map.as_mut() {
            map.with_sub_mut(|s| s.disconnect());
        }
        self.phase = phase;
        self.cause = Some(Arc::new(cause));
    }

    fn freeze(&mut self) -> Result<bool, Error> {
        self.advance(now()?)?;
        if self.sub()?.recovery().is_none() {
            return Ok(false);
        }
        self.phase = Phase::Donating;
        Ok(true)
    }

    fn restart(&mut self, resume: bool, limit: usize) -> Result<u64, Error> {
        self.advance(now()?)?;
        let after = if resume {
            self.map()?.with_sub_mut(|s| s.resume())?
        } else {
            let slots = self
                .map
                .take()
                .ok_or(Error::Unavailable)?
                .into_heads()
                .slots;
            self.map = Some(map(slots, limit, self.observed)?);
            0
        };
        self.phase = Phase::Loading;
        Ok(after)
    }
}

impl Client {
    /// Wait for a complete initial snapshot. Reconnect automatically after
    /// Ready, with a fresh map by default. Never offer the view for recovery.
    pub async fn subscribe(&self) -> Result<Subscription, Error> {
        self.subscribe_inner(None).await
    }

    /// Volunteer for recovery on every join. After disconnect, offer an
    /// eligible view to the same service before rebuilding from zero.
    pub async fn subscribe_with_replica(&self, replica: Replica) -> Result<Subscription, Error> {
        replica.validate()?;
        self.subscribe_inner(Some(replica)).await
    }

    async fn subscribe_inner(&self, replica: Option<Replica>) -> Result<Subscription, Error> {
        self.validate()?;
        let view = Arc::new(Shared::new(View::new(self.slots, self.live_bytes)?));
        // Until Ready the caller's future owns everything. Cancelling it
        // cannot leave an orphaned reader or a background reconnect loop.
        let (socket, _) = self.connect(&self.subscribe).await?;
        let reader = self.load(socket, 0, &view, replica.is_some()).await?;
        let (stop, mut shutdown) = watch::channel(());
        let client = self.clone();
        let shared = view.clone();
        tokio::spawn(async move {
            let mut tick = time::interval(Duration::from_secs(1));
            tick.set_missed_tick_behavior(time::MissedTickBehavior::Skip);
            let mut run = std::pin::pin!(client.drive(reader, &shared, replica));
            let cause = loop {
                tokio::select! {
                    biased;
                    _ = shutdown.changed() => break Error::Closed,
                    _ = tick.tick() => {
                        let mut view = shared.lock();
                        if let Err(e) = now().and_then(|t| view.advance(t)) {
                            break e;
                        }
                    }
                    Err(e) = &mut run => break e,
                }
            };
            shared.lock().disconnect(cause, Phase::Terminal);
        });
        Ok(Subscription { view, stop })
    }

    async fn load(
        &self,
        socket: Socket,
        after: u64,
        view: &Shared,
        replica: bool,
    ) -> Result<Reader, Error> {
        timeout(self.join_timeout, async {
            let join = if replica {
                Join::Replica
            } else {
                Join::After(after)
            };
            let mut reader = Reader::join(self, socket, join).await?;
            receive(&mut reader, view).await?;
            Ok(reader)
        })
        .await?
    }

    async fn drive(
        &self,
        mut reader: Reader,
        view: &Shared,
        replica: Option<Replica>,
    ) -> Result<std::convert::Infallible, Error> {
        loop {
            // The core rejects a second Ready on a live connection.
            let Err(cause) = receive(&mut reader, view).await else {
                return Err(Error::TaskFailed);
            };
            if !cause.transient() {
                return Err(cause);
            }
            view.lock().disconnect(cause, Phase::Disconnected);
            let generation = reader.generation;
            let bytes = reader.into_buffer();
            if let (Some(config), Some(generation)) = (&replica, generation)
                && view.lock().freeze()?
            {
                let result = config.offer(self, generation, view, bytes).await;
                let mut v = view.lock();
                v.phase = Phase::Disconnected;
                v.advance(now()?)?;
                if let Err(e) = result {
                    v.cause = Some(Arc::new(e));
                }
            } else {
                drop(bytes);
            }
            let mut backoff = Backoff::default();
            loop {
                backoff.wait().await;
                let attempt = async {
                    let (socket, peer) = self.connect(&self.subscribe).await?;
                    let head = view.lock().sub()?.head();
                    // No lock during external lifetime confirmation.
                    let resume = replica.is_none()
                        && head.is_some_and(|h| {
                            h != 0 && self.resume.as_ref().is_some_and(|confirm| confirm(peer, h))
                        });
                    let after = view.lock().restart(resume, self.live_bytes)?;
                    self.load(socket, after, view, replica.is_some()).await
                }
                .await;
                match attempt {
                    Ok(next) => {
                        reader = next;
                        break;
                    }
                    Err(e) if e.transient() => view.lock().disconnect(e, Phase::Disconnected),
                    Err(e) => return Err(e),
                }
            }
        }
    }
}

async fn receive(reader: &mut Reader, view: &Shared) -> Result<(), Error> {
    loop {
        for _ in 0..64 {
            let ready = poll_fn(|cx| {
                reader.poll_frame(cx, |frame| {
                    view.lock().apply(frame)?;
                    Ok(matches!(frame, Frame::Ready { .. }))
                })
            })
            .await?;
            if ready {
                return Ok(());
            }
        }
        tokio::task::yield_now().await;
    }
}

#[derive(Default)]
pub(super) struct Backoff(u64);

impl Backoff {
    pub(super) async fn wait(&mut self) {
        self.0 = (self.0 * 2).clamp(50, 2000);
        sleep(Duration::from_millis(fastrand::u64(self.0 / 2..=self.0))).await;
    }
}

#[cfg(test)]
mod tests;
