# Hermes broker

`hermes-broker` implements the wire protocol on top of a single-writer
[topic](../hermes-core/TOPIC.md). The topic uses the host’s allocator.
The broker crate uses `no_std` and has no unsafe code, sockets or clock reads.
The [Linux CLI](../hermes-linux) supplies a bounded jemalloc arena.

Run the [in-memory example](examples/memory.rs) with a real client, fragmented
input, short writes and explicit expiry.

```sh
cargo run -p hermes-broker --example memory
```

## Embedding

Keep one `Topic` and one state object per admitted connection. The host
maps those objects to its own handles. Dropping a connection drops only
that session. The host owns admission limits, scheduling, clocks and the
shutdown deadline. Supply a [topic allocator](../hermes-core/README.md#caller-provided-allocator)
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

For TCP, start with `Subscriber::connecting(storage)`. While `request()`
returns a slice, fill it from the socket and report the count through
`received(&topic, n)`. Close on EOF or error. The request uses eight bytes
of the frame buffer. Zero enters the shared join below. A nonzero request
uses an independent cursor and goes directly to step 3 with no image.
An embedded host can use `Subscriber::new` to start a shared join directly.

1. Begin a shared `Snapshot` and reserve `topic.snapshot_budget()` bytes for it.
   Call `step` with the same growing buffer and a positive work budget until
   ready. Keep the staged prefix intact. A short buffer may need to grow to
   fit a frame. Abandon the join if the host budget runs out. Keep checking `snapshot.check(&topic)`
   while the image is cached. Discard a lagged image and close its joiners.
2. Give each `Subscriber` space for one maximum live frame.
   Offer the same `snapshot.image(&bytes)` to
   all its joiners. They may read a staged prefix before the build finishes.
3. Use `has_pending` to decide whether to request write readiness. Send a
   prefix of `pending` and call `written(n)` only for bytes accepted. After
   Ready drains, the subscriber follows the live stream independently.
   Pass `None` for the image when live. The returned bytes borrow no topic
   storage, so a host can publish while a write is in flight.
4. On `TopicError::Lagged`, close the connection. A failed resume
   requires a fresh snapshot. A stream may end inside a frame.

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
queued replies. The [Linux host contract](../hermes-linux/SPEC.md) gives
one concrete policy for retries, timeouts, worker queues and shutdown.

The [deterministic tests](tests/flows.rs) exercise fragmentation, malformed
suffixes, capacity rejection, shared joins, lag, handoff offsets and wrap.
