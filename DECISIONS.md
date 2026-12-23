# Rust client decisions for review

These are the choices left open by the [client plan](PLAN.md#ergonomic-rust-client).

## API and ownership

- The two addresses identify one topic. `Client::new` accepts strings and
  socket addresses and defers validation to connection setup. The builder
  validates immediately. Both accept hostnames. Recovery reconnects to the
  configured subscription address, including a fresh hostname lookup.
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
- A managed replica volunteers on each subscription. The broker returns
  its generation on that connection. A usable view must reach Ready before
  it can offer that generation. After a disconnect it offers before rebuilding,
  always rejoins from zero and learns the next generation automatically.
  Discovery includes retries and selection. Transfer gets a separate deadline.
  There is no success acknowledgement from the replacement.
- First start creates an empty topic immediately. An explicit `--recover`
  requires the previous generation from the operator. With no persistent
  metadata, lack of offers cannot prove a first start. A failed recovery
  exits before opening publication. Donor authentication and sealed
  handover remain separate work. Restrict access to trusted participants.
- Both phases reuse the subscription listener. Consumers never publish
  addresses or contact one another. The all-ones checkpoint introduces a
  one-byte tag. Ordinary joins retain their original bytes except at
  `u64::MAX`, which now needs tag 0. Replica joins use tag 1 and recovery
  offers use tag 2. Upgrade the broker and donors together. The former
  separate port and `HMR1` offers are retired.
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
