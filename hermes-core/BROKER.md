# Broker protocol

`hermes_core::broker` implements the wire protocol on top of a single-writer
[topic](TOPIC.md). The topic uses the host’s allocator.
The broker module uses `no_std` and has no unsafe code, sockets or clock reads.
The [broker CLI](../hermes-broker) supplies a bounded jemalloc arena.

Run the [in-memory example](examples/memory.rs) with a real client, fragmented
input, short writes and explicit expiry.

```sh
cargo run -p hermes-core --example memory
```

## Embedding

Share one `Topic` across connections. Keep one session per connection. The host
maps those objects to its own handles. Dropping a connection drops only
that session. The host owns admission limits, scheduling, clocks and the
shutdown deadline. Supply a [topic allocator](README.md#caller-provided-allocator)
for live entries. Use fixed-length connection buffers such as `&mut [u8]` or `Vec<u8>`.
Serialize mutations and call `topic.advance(unix_seconds)` even when idle.

### Publishers

1. Give `Publisher::new` an input buffer, a reply buffer and a maximum frame
   size. The input must fit one maximum frame. Reserve at least
   `input.len() / HEADER` reply bytes.
2. Read into `input()` and call `received(&mut topic, n)` exactly once with
   the number of bytes received. This applies complete commands, saves an
   incomplete suffix and queues one reply per command in order. Byte 0 means
   accepted in RAM and byte 1 means rejected without mutation.
3. Write from `pending()` and report accepted bytes with `written(n)`.
   Input stays disabled until all replies drain. On `InvalidCommand`, drain
   replies for the valid prefix and close. A lost reply leaves the outcome
   unknown. Never replay a command to recover its reply.

### Subscribers

For TCP, start with `Subscriber::connecting(storage)`. An embedded host
can use `Subscriber::new(storage)` to join a shared snapshot directly.
Give each subscriber space for one maximum live frame.

Call `subscriber.poll(&topic, image)` for the next action. Pass `None`
until a shared image is available. Each I/O action borrows the session
and consumes the offer when progress is reported. The topic stays free
for publication while a write is in flight.

| Action | Host operation |
|---|---|
| `Receive(mut request)` | Read into `request.buffer()`, then call `request.received(&topic, n)`. Close on EOF or error. |
| `Send(output)` | Write a prefix of `output.bytes()`, then call `output.written(n)`. The next offer retains any unsent bytes. |
| `AwaitSnapshot` | Start or extend the shared snapshot before polling again. |
| `Retry` | Schedule another turn. A bounded scan made progress without producing a frame. |
| `Idle` | Wait for a new publication. |

`received` returns `None` until the [join](CLIENT.md#subscribe) is complete.
`Join::After(0)` selects a shared snapshot and a positive checkpoint selects
an independent catch-up cursor. A failed resume requires a fresh snapshot.
For `Join::Replica`, send `REPLICA_ACK` and the broker's big-endian u128
generation before writing any bytes of the shared snapshot.
For readiness-based scheduling, `is_connecting()` identifies a pending
request. Once a shared snapshot exists for any joiners, `has_pending`
checks for delivery work without staging a frame. This includes scan work
that may yield `Retry`.

For a shared join, reserve `topic.snapshot_budget()` bytes for a new
`Snapshot`. Call `step` with a positive work budget until ready. A short
buffer may need to grow to fit a frame. Abandon the join if the host budget
runs out. Pass `Some(snapshot.image(&bytes)?)` to joining readers, even
while the snapshot is building. Keep the staged prefix intact and use
the same snapshot for each reader until it leaves the join. Never splice
a new image into a partial write. Keep checking `snapshot.check(&topic)`
while the image is cached. Discard a lagged image and close its joiners.
Close any lagged live connection, even mid-frame.

For shared live delivery, `continuation()` gives a cursor after all staged
bytes drain. A worker can take over at that boundary. Copy live bytes
using a copy of the cursor and commit progress once the batch is queued.
Retain the bytes and the cursor immediately after them. To hand a slow
socket back, copy the unsent suffix of its current batch to the start of
its buffer and call `Subscriber::resume(buffer, cursor, suffix_len)`.
The suffix and subsequent history form one continuous byte stream even
when a write ends inside a frame. Keep cursors with their original topic.

### Transport failures

Only report confirmed byte counts. On a retryable failure leave the
operation pending. If cancellation leaves the count unknown, close the
connection. On shutdown stop admission and new reads before draining
queued replies. The [broker host contract](../hermes-broker/SPEC.md) gives
one concrete policy for retries, timeouts, worker queues and shutdown.

The [deterministic tests](tests/flows.rs) exercise fragmentation, malformed
suffixes, capacity rejection, shared joins, lag, handoff offsets and wrap.
