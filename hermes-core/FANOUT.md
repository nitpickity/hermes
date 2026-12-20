# Fanout and replication

`Fanout` lets many readers follow one [log](README.md).
A new reader gets the current state, then follows live changes. The log
keeps the latest value for each key. A shared byte ring keeps recent
changes in publication order, including deletes.

The crate uses `no_std`, with no heap allocation, unsafe code or external
dependencies. You supply the buffers, advance time and move the bytes.

## Example

Two readers join after the first write to A. Both get the same snapshot.
One keeps up. The other stalls while the writer overwrites A three times.

Each put in this example takes 27 bytes. The ring holds two puts.

```rust
use hermes_core::{Fanout, FanoutError, Frame, HEADER, Log, Ring, Slot};

fn main() -> Result<(), FanoutError> {
    let mut slots = [Slot::default(); 1];
    let mut arena = [0; 8];
    const PUT_BYTES: usize = HEADER + 1 + 1; // header + key + value
    let mut bytes = [0; 2 * PUT_BYTES];
    let now = 10;
    let deadline = now + 80;
    let log = Log::new(&mut slots, &mut arena, now).map_err(FanoutError::Storage)?;
    let ring = Ring::new(&mut bytes)?;
    let mut fanout = Fanout::new(log, ring);

    fanout.put(b"A", b"1", deadline)?;
    let mut join = fanout.rolling();
    let mut snapshot = [0; PUT_BYTES + HEADER];
    let mut used = 0;
    let mut fast = loop {
        used += fanout.stage(&mut join, &mut snapshot[used..])?;
        if let Some(reader) = join.live() {
            break reader;
        }
    };
    // Both readers receive these same bytes before reading the ring.
    let slow = fast;
    let (put, rest) = Frame::decode(&snapshot[..used]).unwrap().unwrap();
    assert!(matches!(put, Frame::Put(entry) if entry.value == b"1"));
    assert_eq!(Frame::decode(rest), Ok(Some((Frame::Ready { head: 1 }, &[][..]))));

    for value in [b"2", b"3", b"4"] {
        fanout.put(b"A", value, deadline)?;
        let bytes = fanout.pending(&fast)?;
        assert_eq!(bytes.len(), PUT_BYTES);
        // Simulate a transport that accepted the whole slice.
        fanout.written(&mut fast, bytes.len())?;
    }

    assert!(fanout.pending(&fast)?.is_empty());
    assert_eq!(fanout.pending(&slow), Err(FanoutError::Lagged));
    Ok(())
}
```

## How the ring works

Each accepted mutation adds one encoded frame to the ring, regardless of
reader count. Each `Reader` holds the absolute byte offset it needs next.
Only the index into the buffer wraps.

```text
Absolute offset    0         27        54        81        108
Publications       [ A = 1  ][ A = 2  ][ A = 3  ][ A = 4  ]
                             ↑         └─ still in ring ──┘↑
                            slow                          fast
```

The slow reader still needs A = 2. A = 4 overwrote those bytes. The fast
reader has consumed all four publications. A fresh snapshot now contains
only A = 4, followed by `Ready(4)`.

- **Setup.** `Ring::new` requires at least `HEADER` bytes. Validate the ring
  before moving a preloaded log into `Fanout::new`. If validation fails,
  keep the log and retry with a larger buffer.
- **Capacity.** Allow at least `HEADER + max_key_bytes + max_value_bytes`.
  For a reader to finish joining, the ring must retain all unread changes.
  Key and value lengths must each fit in `u32`, even for expired puts.
  `Fanout` checks both the wire format and ring capacity before changing
  the log.
- **Partial writes.** `pending()` returns one contiguous slice. It can span
  several frames or end inside one. Call `written()` with the number of bytes
  accepted before the next mutation. On backpressure leave the reader alone.
- **Recovery.** On `Lagged`, the host can send `Frame::Reset` after finishing
  any partial live frame from retained bytes. Follow it with a fresh snapshot.
  If the host cannot finish the frame or the reader is still joining, close
  the stream and start a new one. Fanout itself never inserts Reset into the ring.

## From snapshot to live changes

`rolling()` captures the starting head and ring position together.
Each `stage()` call scans one slot, copies replay bytes or emits `Ready`.
The writer can publish between calls. After sending `Ready`, each reader
follows the ring from the position returned by `join.live()`.

Keep each `Rolling` and `Reader` with its original `Fanout`. Positions carry
no topic identity. Mixing topics can produce a valid sequence with the
wrong values. Start a fresh join whenever the source instance changes.

```text
Snapshot                     Live changes
Put(A, 1) → Ready(1)    →    Put(A, 2) → Put(A, 3) → Put(A, 4)
```

- **Frame.** `encode()` returns header, key and value slices. If `decode()`
  returns `Ok(None)`, keep the input and supply more bytes. On success,
  continue with the returned suffix. A declared frame too large for a
  single slice on the receiver returns `WireError::TooLarge`.
- **Cursor.** Use `Cursor::default()` on the receiver. Check each frame with
  `accept()` before applying it. Start with an empty private map. Apply
  puts and deletes in increasing sequence order. Gaps are allowed until
  `Ready(head)`. Then expose the map and require consecutive updates
  starting at `head + 1`. On an ordering or apply error, discard and restart.
- **Reset.** Keep the same cursor across Reset. Rebuild in an empty private
  map while continuing to expire the visible map. Swap maps at the next
  validated Ready. Its head cannot precede the last accepted live sequence.
- **Visibility.** `Ready` marks the snapshot head. A cached snapshot can
  still have recent changes waiting in the ring.

## Expiry and replica capacity

The source and each replica use their own Unix time in whole seconds.
Advance local time during snapshot loading, replay, live delivery and idle
periods. Expiry sends no frame. If `expires_at <= now`, remove any previous
value for the key. Skipping the put could leave a stale value.

A fast replica can expire a key early. A slow replica can retain it after
the source has reused its space. For example, A expires at 100. At 100 the
source replaces the freed slot with B. A replica still at 99 needs room for
both keys until its clock reaches 100.

Allow spare slots and payload bytes for this overlap. The protocol sets no
clock skew limit or fixed memory margin. If an update cannot fit, discard
the replica and restart from a fresh snapshot. Never skip a failed update.

Size for the largest overlap during the lag window. A burst of expiries
can free many slots at the source while the replica still needs them.
The [bounded replica simulation](tests/simulation/skew.rs) checks both
slot and byte limits.

## Rolling snapshot

Suppose the scan starts with A and B. It sends A. The writer then deletes
A and replaces B before the scan reaches it.

```text
Initial state     A@1   B@2
Scan              Put(A)@1
Ring replay       Delete(A)@3 → Put(B)@4
Handoff           Ready(4)                 Replica contains only B@4
```

The scan skips versions newer than its initial head. At scan completion,
the writer captures a second head and ring position. Replay covers every
mutation between the two heads. The last mutation wins for each changed
key. Unchanged keys survive the scan or expire. At equal logical time the
replica matches the source at the second head.

1. Call `rolling()`. Give `stage()` room for one maximum frame. Keep the
   returned bytes until sent. Staging replay bytes advances the reader.
2. Bound calls and bytes per writer turn. A zero-byte step means the scan
   is seeking its place. Retry a short buffer with more space.
3. During stalls call `fanout.check_lag(&join)`. Once `join.live()`
   returns a reader, finish sending `Ready` and use normal live delivery.

Each join uses constant state plus the staging buffer. If the next slot
was freed or reused, the scan walks from the start and skips entries
already sent. Repeated restarts can make total scan work quadratic.

## Sharing a snapshot

The TCP broker stages one scan into a shared buffer. Each socket drains
the available prefix at its own pace. A reader that reaches the end of
the prefix waits for more bytes until it has received `Ready`. A stalled
reader cannot hold up the scan.

The default TCP frame limit is 64 KiB. A preloaded entry can
exceed the 256 KiB staging budget. In that case the writer makes space
over several turns, then copies the complete frame in one step.

For a shared buffer, call `snapshot_bound()` immediately before `rolling()`.
The upper bound in bytes is

```text
live key and value bytes + (live keys + 1) × HEADER + ring bytes
```

The scan can only emit entries live at the start. At the replay boundary
all required mutations must fit in the ring. The extra header holds
`Ready`. A bound that overflows `usize` returns `None`. A streaming sender
can use a single frame buffer instead.

## Try it

```sh
cargo run -p hermes-broker --example demo
cargo test -p hermes-core --test simulation
```

The [simulation](tests/simulation.rs) checks snapshots and live updates
against a reference map using explicit time and byte budgets. The clock
skew cases also apply frames to a fixed-capacity `Log`.

See the [client guide](../hermes-client/README.md#wire-format) for the frame layout.
