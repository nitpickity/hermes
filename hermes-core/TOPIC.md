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

Each put encodes to 27 bytes. History holds two references.

```rust
use hermes_core::{Frame, HEADER, Slot, Topic, TopicError};

fn main() -> Result<(), TopicError> {
    let mut slots = [Slot::EMPTY; 1];
    const PUT_BYTES: usize = HEADER + 1 + 1; // header + key + value
    let mut history = [0; 32];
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

The log owns each live key and value. The publication links order the
snapshot scan. Each new sequence uses one eight-byte ring cell. A put
points to a slot. The reader checks the slot sequence before using it,
so replacement or slot reuse can never substitute a different value.
The reader skips superseded puts and continues to the newer change.

Deletes and already expired puts point to a retained key with a four-byte
length. When a live value expires, its retained reference becomes a delete
at the original sequence. This clears an older value even if a reader
missed the replacement. Expiry consumes no new sequence.

In the example, sequences 3 and 4 remain. The slow reader stopped at 1.
Sequence 2 is outside retention, so the live cursor returns `Lagged`.
The reader can [resume](#resume) from 1 by scanning the log because
no key was removed. A reader at 2 can replay the ring, skip the
superseded reference at 3 and receive A = 4.

- **Storage.** `Topic::new` and `Topic::from_log` use eight bytes per
  complete 16 bytes of history for references and the rest for removal
  keys. Supply at least 16 bytes. Preloaded sequences precede history.
  `from_log` returns the unchanged log on invalid capacity or frame size.
- **Sizing.** `Topic::with_history` accepts separate buffers. Reserve eight
  bytes per publication during a stall and four bytes plus the key length
  per removal, including expiry bursts. Every new key must fit the removal
  buffer. Key and value lengths must each fit in `u32`. Values can exceed
  history capacity. A failed write leaves state and history unchanged.
- **Progress.** Keep a staged frame until fully sent. `has_pending()`
  detects reference overrun. `read()` also detects an overwritten removal
  key. On `Lagged`, stop using the cursor.

### Resume

`resume(0)` starts a full snapshot. For a nonzero sequence keep an intact
replica from this same topic instance. Use its last fully applied sequence.
Discard any partial frame and continue advancing the replica's time.

Within retention, `resume(after)` replays references after that sequence.
If the ring wrapped, a scan can still send only the newer live entries.
The topic tracks the greatest sequence removed by deletion or expiry.
When that sequence is newer than `after`, a scan could miss a removal
and leave a stale key in the replica. In that case the scan is refused
or aborted. Preloaded history before the initial head is unknown.

Both paths end catch-up with `Ready(head)`, then continue live. Keep the
replica private until Ready. Future sequences return `InvalidProgress`.
On failed catch-up discard the partial replica and start empty at zero.

## From snapshot to live changes

`subscribe()` captures the starting position. Call `read()` throughout the
subscription. The writer can publish between calls. Use a buffer large
enough for one maximum frame. Retry `FrameTooLarge` with more space.
Budget calls as well as bytes per turn. A read can skip an overwritten
entry and return zero. While `has_pending()` is true, keep polling.

A successful read stages at most one complete frame. A short buffer
leaves the cursor unchanged.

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
  puts and deletes in increasing sequence order. Gaps are legal before
  and after `Ready(head)`. Expose the map at Ready. The live sequence
  records progress. A skipped value may have its replacement still in
  flight. On an ordering or apply error, discard and restart.
- **Visibility.** `Ready` marks the snapshot head. A cached snapshot can
  still have recent changes waiting in history.

## Expiry and subscriber capacity

The source and each subscriber use their own Unix time in whole seconds.
Advance local time during snapshot loading, replay, live delivery and idle
periods. Expire received values locally. If `expires_at <= now`, remove any previous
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

The scan skips versions newer than its initial head. Replay follows the
references after that head until the reader reaches the current writer
head. Only then can it fix the Ready sequence. A write after that point
belongs to live delivery. At equal logical time the reader matches the
source at Ready and whenever it has caught up.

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

To share the initial bytes, call `snapshot_budget()` just before `subscribe()`.
Read until `is_ready()` becomes true. Each reader can then copy the same
subscription and continue independently after sending the shared prefix.
The default staging budget in bytes is

```text
live key and value bytes + (live keys + 1) × HEADER + history capacity
```

The extra header holds Ready. Overflow returns `None`. Replay can encode
more bytes than the references occupy. If a shared image fills before
Ready, grow it within the host limit or abandon the join. A streaming
sender can use a single frame buffer.

## Try it

```sh
cargo run -p hermes-broker --example demo
cargo test -p hermes-core --test simulation
```

The [simulation](tests/simulation.rs) checks snapshots and live updates
against a reference map using explicit time and byte budgets. The clock
skew cases also apply frames to a fixed-capacity `Log`.

See the [client guide](CLIENT.md#wire-format) for the frame layout.
