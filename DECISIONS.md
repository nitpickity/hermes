# Rust client decisions for review

These are the choices left open by the [client plan](PLAN.md#ergonomic-rust-client).

## API and ownership

- The two addresses identify one topic. `Client::new` accepts strings and
  socket addresses and defers validation to connection setup. The builder
  validates immediately. Both accept hostnames. Recovery requires a numeric
  loopback address.
- `put` uses `u64::MAX`. `put_until` takes absolute Unix seconds, including
  past deadlines. A single rejection is an error. Batches return ordered
  `Ack` values because rejections are independent. Once sending starts, we
  conservatively report every unmatched command as unknown. Cancellation
  drops the connection and the pending report. Nothing is retried.
- The initial managed join returns its first error. Automatic retries start
  after Ready. This keeps initial setup bounded and makes cancellation before
  Ready as simple as dropping the future. A clone's `close` stops all clones.
  The last complete view remains readable, even after a terminal error.
  `read` samples the value, phase, cause and head together.
- Managed storage uses one slot vector and the system allocator. The byte
  limit is logical. Zero slots and zero bytes are valid, as in the storage
  contract. Both are independent of frame size. A larger wire frame may be
  a deletion or an expired put that needs no storage.
- We kept the worker handoff. Copying one unsent suffix lets the pool reuse
  an evicted batch even with a stalled reader. A shared compressed chunk has
  one logical continuation. Its byte offsets belong to individual sockets.
  Pending encrypted bytes belong to the TLS session that moves with the socket.

## Lifetimes and recovery

- A reconnect uses zero unless a synchronous `resume_if` callback confirms
  the new connection belongs to the retained lifetime. It runs outside the
  view lock. Confirmation needs external evidence. Neither TLS identity nor
  a larger head establishes lifetime. Any unfinished replay loses its
  checkpoint. There is no second map during loading.
- One `Replica` binds only the initial connection. On its first disconnect,
  an eligible view attempts donation before reconnecting. The binding is
  consumed even if the donor is ineligible, unselected or fails. The next
  join always requests zero. Subscribe again with a new generation to rearm.
  Discovery includes retries and selection. Transfer gets a separate deadline.
  There is no success acknowledgement from the replacement.
- A live gap is legal but blocks export. For example, a cached Ready(0) could
  be followed by Delete(2) after Put(1) was superseded. Even an empty local
  map cannot certify that no survivor was skipped. A complete Ready(2) with
  zero keys can be donated.

## Dependencies and transport

- Tokio provides I/O, scheduling, timers and shutdown signalling.
  `futures-core` supplies the Stream trait, `thiserror` the error boilerplate,
  and `fastrand` reconnect jitter. `ouroboros` owns the slots and their unique
  borrower without application-written unsafe code. `parking_lot::FairMutex`
  limits starvation during large reads. See the [measurements](hermes-client/README.md#measurements).
- The requested optional transports need transitive dependencies beyond the
  usual broker depth limit. The exception is confined to the hosts.
  `rustls` and `tokio-rustls` use the AWS-LC provider and TLS 1.3. The shared
  host adapter uses `zstd-safe` with vendored Zstandard for a bounded streaming
  decoder and independent frames. Both features default off. The broker
  and client use each other only in tests. Core has no dependencies.
- The client supplies explicit PEM trust roots and one verified server name
  across all listeners. There is no client certificate authentication or
  mode negotiation. Compression is level 1 with a 1 MiB maximum history
  window. Both hosts must opt in. Never compress secrets alongside
  attacker-controlled data.
