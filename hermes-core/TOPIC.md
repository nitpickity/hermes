# Topics and subscriptions

`Topic` lets many readers follow one [log](README.md).
A new reader gets the current state, then follows live changes. The log
keeps the latest value for each key. A bounded history buffer keeps recent
changes in publication order, including deletes.

The crate uses `no_std` and has no external dependencies. Supply a
[caller-provided allocator](README.md#caller-provided-allocator),
slot storage and history. A failed allocation leaves history unchanged.

## Example

Two readers join after the first write to A. Both get the same snapshot.
One keeps up. The other stalls while the writer overwrites A three times.

Each put in this example takes 27 bytes. History holds two puts.

```rust
use hermes_core::{Frame, HEADER, Slot, Topic, TopicError};

fn main() -> Result<(), TopicError> {
    let mut slots = [Slot::EMPTY; 1];
    const PUT_BYTES: usize = HEADER + 1 + 1; // header + key + value
    let mut history = [0; 2 * PUT_BYTES];
    let now = 10;
    let deadline = now + 80;
    let mut topic = Topic::new(&mut slots, std::alloc::System, 8, &mut history, now)?;

    topic.put(b"A", b"1", deadline)?;
    let mut fast = topic.subscribe();
    let mut buffer = [0; 4 * PUT_BYTES + HEADER];
    let mut used = 0;
    while topic.has_pending(&fast)? {
        used += topic.read(&mut fast, &mut buffer[used..])?;
    }
    let (put, rest) = Frame::decode(&buffer[..used]).unwrap().unwrap();
    assert!(matches!(put, Frame::Put(entry) if entry.value == b"1"));
    assert_eq!(Frame::decode(rest), Ok(Some((Frame::Ready { head: 1 }, &[][..]))));

    // The second reader starts with the same bytes and stream position.
    let mut slow = fast;
    for value in [b"2", b"3", b"4"] {
        topic.put(b"A", value, deadline)?;
        while topic.has_pending(&fast)? {
            used += topic.read(&mut fast, &mut buffer[used..])?;
        }
    }

    assert_eq!(used, buffer.len());
    assert_eq!(topic.read(&mut slow, &mut buffer), Err(TopicError::Lagged));
    Ok(())
}
```

## History and lag

The topic appends one frame for each successful put or deletion of a live
key, regardless of reader count. Each reader tracks its progress in a
`Subscription`.

```text
Absolute offset    0         27        54        81        108
Publications       [ A = 1  ][ A = 2  ][ A = 3  ][ A = 4  ]
                             ↑         └─ retained here ──┘↑
                            slow                          fast
```

The slow reader still needs A = 2. A = 4 overwrote those bytes. The fast
reader has consumed all four publications. A fresh snapshot now contains
only A = 4, followed by `Ready(4)`.

- **Setup.** `Topic::new(slots, heap, max_bytes, history, now)` uses the
  [log limits](../SPEC.md#capacity-and-failure) for live entries. History must
  hold at least `HEADER` bytes. To start from an existing log, use
  `Topic::from_log(log, history)`. If the buffer
  is too short or a preloaded entry plus its header exceeds `isize::MAX`,
  `Err(log)` returns the unchanged log.
- **History capacity.** Allow at least `HEADER + max_key_bytes + max_value_bytes`.
  For a reader to finish joining, history must retain all unread changes.
  Key and value lengths must each fit in `u32`, even for expired puts.
  `Topic` checks both the wire format and history capacity before changing
  the log.
- **Partial writes.** A read advances the subscription. Keep the bytes until
  sent, including across stalls. A chunk can span frames or end inside one.
  Check `has_pending()` during stalls to detect lag without advancing.
- **Recovery.** On `Lagged`, the host can send `Frame::Resync` after finishing
  any partial live frame from retained bytes. Follow it with a fresh snapshot.
  If the host cannot finish the frame or the reader is still joining, close
  the stream and start a new one. The topic never inserts Resync into history.

## From snapshot to live changes

`subscribe()` captures the starting position. Call `read()` throughout the
subscription. The writer can publish between calls. Use a buffer large
enough for one maximum frame. Retry `FrameTooLarge` with more space.
Budget calls as well as bytes per turn. A read can skip an overwritten
entry and return zero. While `has_pending()` is true, keep polling.

For optional zero-copy writes after `subscription.is_ready()`, borrow a
slice with `pending()` and call `written()` with the number of bytes accepted
before the next mutation. Never call `written()` for bytes from `read()`.

Keep each `Subscription` with its original `Topic`. Positions carry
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
- **Validation.** Use `StreamValidator::default()` on the receiver. Check each frame with
  `accept()` before applying it. Start with an empty private map. Apply
  puts and deletes in increasing sequence order. Gaps are allowed until
  `Ready(head)`. Then expose the map and require consecutive updates
  starting at `head + 1`. On an ordering or apply error, discard and restart.
- **Resync.** Keep the same validator across Resync. Rebuild in an empty private
  map while continuing to expire the visible map. Swap maps at the next
  validated Ready. Its head cannot precede the last accepted live sequence.
- **Visibility.** `Ready` marks the snapshot head. A cached snapshot can
  still have recent changes waiting in history.

## Expiry and subscriber capacity

The source and each subscriber use their own Unix time in whole seconds.
Advance local time during snapshot loading, replay, live delivery and idle
periods. Expiry sends no frame. If `expires_at <= now`, remove any previous
value for the key. Skipping the put could leave a stale value.

A fast subscriber can expire a key early. A slow subscriber can retain it after
the source has reused its space. For example, A expires at 100. At 100 the
source replaces the freed slot with B. A subscriber still at 99 needs room for
both keys until its clock reaches 100.

Allow spare slots and payload bytes for this overlap. The protocol sets no
clock skew limit or fixed memory margin. If an update cannot fit, discard
the view and restart from a fresh snapshot. Never skip a failed update.

Size for the largest overlap during the lag window. A burst of expiries
can free many slots at the source while the subscriber still needs them.
The [bounded subscriber simulation](tests/simulation/skew.rs) checks both
slot and byte limits.

## Rolling snapshot

Suppose the scan starts with A and B. It sends A. The writer then deletes
A and replaces B before the scan reaches it.

```text
Initial state     A@1   B@2
Scan              Put(A)@1
Replay            Delete(A)@3 → Put(B)@4
Handoff           Ready(4)                 View contains only B@4
```

The scan skips versions newer than its initial head. At scan completion,
the writer captures a second head and stream position. Replay covers every
mutation between the two heads. The last mutation wins for each changed
key. Unchanged keys survive the scan or expire. At equal logical time the
subscriber matches the source at the second head.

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

To share the initial bytes, call `ready_bound()` just before `subscribe()`.
Read until `is_ready()` becomes true. Each reader can then copy the same
subscription and continue independently after sending the shared prefix.
The upper bound in bytes is

```text
live key and value bytes + (live keys + 1) × HEADER + history capacity
```

The scan can only emit entries live at the start. At the replay boundary
all required mutations must fit in history. The extra header holds
`Ready`. A bound that overflows `usize` returns `None`. A streaming sender
can use a single frame buffer instead.

## Try it

```sh
cargo run -p hermes-linux --example demo
cargo test -p hermes-core --test simulation
```

The [simulation](tests/simulation.rs) checks snapshots and live updates
against a reference map using explicit time and byte budgets. The clock
skew cases also apply frames to a fixed-capacity `Log`.

See the [client guide](../hermes-client/README.md#wire-format) for the frame layout.
