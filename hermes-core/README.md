# hermes-core

Use `Log` for standalone storage or [`Topic`](TOPIC.md) for rolling snapshots
and live updates. Create an empty topic with `Topic::new` or supply an
existing log with `Topic::from_log`. The host owns the buffers, sockets and clock.

`Log` stores the latest live value for each key in memory. It keeps entries
in the order of their most recent write. Overwriting a key moves it to the
end and drops its previous value.

The core uses `no_std`, with no heap allocation, unsafe code or dependencies.
You supply the storage and the time. The same calls with the same inputs
produce the same state.

## Example

The third argument to `put` is an absolute expiry time in Unix seconds.
The second write to B shortens its lifetime from 80 seconds to 10.

```rust
use hermes_core::{Error, Log, Slot};

fn main() -> Result<(), Error> {
    let mut slots = [Slot::default(); 3];
    let mut arena = [0; 8];
    let now = 10;
    let long_deadline = now + 80;
    let short_deadline = now + 10;
    let mut log = Log::new(&mut slots, &mut arena, now)?;

    log.put(b"A", b"1", long_deadline)?;
    log.put(b"B", b"2", long_deadline)?;
    log.put(b"C", b"3", long_deadline)?;
    log.put(b"B", b"4", short_deadline)?;

    assert!(log.iter().map(|entry| entry.seq).eq([1, 3, 4]));
    assert_eq!(log.get(b"B").map(|entry| entry.value), Some(&b"4"[..]));

    log.advance(short_deadline)?;
    assert!(log.get(b"B").is_none());
    assert_eq!(log.head(), 4);
    Ok(())
}
```

## How the log works

The log borrows two buffers. Each live key uses one `Slot` for metadata
and exactly `key.len() + value.len()` bytes in the arena.

The example looks like this just before and after the second write to B.
The number after `@` is the publication sequence.

```text
                     Before                After
Slot indices         0:A   1:B   2:C       0:A   1:B   2:C
Publication order    A@1 ↔ B@2 ↔ C@3       A@1 ↔ C@3 ↔ B@4
Arena                [A1][B2][C3][  ]      [A1][..][C3][B4]
```

- **Lookup.** A hash of the key selects a bucket. The log follows
  `bucket_next` links and compares key bytes until it finds a match.
- **Ordering.** Each slot holds its own `order.prev` and `order.next` indices.
  This intrusive list lets the log move B to the end by changing links.
  Free slots reuse `order.next` to form a free list.
- **Packing.** The old B leaves a gap. If a write fits in total but lacks
  space at the end, the log walks the list and slides live payloads left.
  Publication order matches byte order, so each move preserves unread data.
- **Capacity.** A replacement gets credit for its old bytes. If the result
  exceeds either limit, the write fails and the log stays unchanged.

## Time and sequence

Deadlines are absolute Unix seconds. Only `advance(now)` moves time forward.
A key expires when `now >= expires_at`. An already expired write removes
the previous value immediately. Older values never return.

Each accepted `put` and each `delete` of a present key advances `head()`.
Expiry and removal of a missing key leave it unchanged.

## Reading the log

- `get(key)` borrows one live entry.
- `iter()` borrows a stable snapshot in publication order.
- `since(seq)` returns surviving entries written after `seq`. It cannot
  tell you which keys disappeared.
- [`Topic::subscribe()`](TOPIC.md#example) starts one stream. Call `Topic::read`
  for current values, the `Ready` marker and subsequent changes.

See [SPEC.md](../SPEC.md) for the full storage contract.
