# hermes-core

The [client](CLIENT.md) and [broker](BROKER.md) modules implement the
two sides of the wire protocol. Both use caller-owned buffers and forbid
unsafe code. The [in-memory example](examples/memory.rs) connects them
without a socket or runtime.

Use `Log` for standalone storage or [`Topic`](TOPIC.md) for rolling snapshots
and live updates. Create an empty topic with `Topic::new` or supply an
existing log with `Topic::from_log`. The host owns the buffers, sockets and clock.

`Log` stores the latest live value for each key in memory. It keeps entries
in the order of their most recent write. Overwriting a key moves it to the
end and drops its previous value.

The library uses only `core` and requires Rust 1.100 or later. Each log
uses a caller-provided allocator, metadata slots and a live byte limit.

## Example

The third argument to `put` is an absolute expiry time in Unix seconds.
The second write to B shortens its lifetime from 80 seconds to 10.

```rust
use hermes_core::{Error, Log, Slot};

fn main() -> Result<(), Error> {
    let mut slots = [Slot::EMPTY; 3];
    let now = 10;
    let long_deadline = now + 80;
    let short_deadline = now + 10;
    let mut log = Log::new(&mut slots, std::alloc::System, 8, now)?;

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

## Caller-provided allocator

`Log::new(slots, heap, max_bytes, now)` borrows a mutable slice of
`Slot<A>` and takes a copyable `core::alloc::Allocator` handle `A`. A shared
reference works even when the allocator itself cannot be copied.
The example uses `System` for simplicity. Its eight-byte limit counts
live keys and values. For a physical memory bound, supply a fixed pool
or a dedicated arena such as the [Linux broker's](../hermes-broker/src/arena.rs).
Budget slots and external allocator metadata separately.

One block holds a key and value together. An empty pair needs no block.
Replacements reuse a fitting block. Below half capacity, the log tries
to return the oversized block for use by other keys. If that allocation
fails, the old block still fits. Growth must succeed before the old
block can be released. Deletion, expiry and dropping the log release
owned blocks. The [block owner](src/log/allocated.rs) confines unsafe
code to accessing, transferring and releasing the allocator's memory.

The logical limit is an upper bound. Size classes, fragmentation and
temporary space during growth can cause `BytesFull` before reaching it.
A rejected write leaves the old entry in place. To reuse storage
explicitly, `log.into_storage()` returns
`(slots, heap, max_bytes)` after releasing the blocks. See the [two-block
test](tests/allocator.rs).

## How the log works

Each live key uses one `Slot`. Order is independent of block placement.

The example looks like this just before and after the second write to B.
The number after `@` is the publication sequence.

```text
                     Before                After
Slot indices         0:A   1:B   2:C       0:A   1:B   2:C
Publication order    A@1 ↔ B@2 ↔ C@3       A@1 ↔ C@3 ↔ B@4
Payloads by slot     [A1][B2][C3]          [A1][B4][C3]
```

- **Lookup.** A hash of the key selects a bucket. The log follows
  `bucket_next` links and compares key bytes until it finds a match.
- **Ordering.** Each slot holds its own `order.prev` and `order.next` indices.
  This intrusive list lets the log move B to the end by changing links.
  Free slots reuse `order.next` to form a free list.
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
