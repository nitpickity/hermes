# Hermes storage contract

A log holds at most one live entry per key, ordered by the sequence of its
latest publication. It answers **what survives now?** It cannot tell a reader
which keys disappeared or replay superseded publications.

## State

An entry is `(key, value, expires_at, seq)`. Keys and values are arbitrary byte
strings, including empty strings. Keys compare byte for byte. An empty value
is a value, never a deletion. The log owns a copy of each live key and value.

The caller supplies the initial time and all subsequent time readings as
`u64` Unix seconds. Deadlines are absolute. An entry is live exactly while
`now < expires_at`. Only `advance` changes the time returned by `now()`.

The log starts empty at sequence zero. `head()` returns the last assigned
sequence, even if the log is now empty. Sequences are local to one log lifetime.

## Operations

```rust
fn now(&self) -> u64;
fn head(&self) -> u64;
fn len(&self) -> usize;
fn get(&self, key: &[u8]) -> Option<Entry<'_>>;
fn put(&mut self, key: &[u8], value: &[u8], expires_at: u64) -> Result<u64, Error>;
fn delete(&mut self, key: &[u8]) -> Result<Option<u64>, Error>;
fn advance(&mut self, now: u64) -> Result<(), Error>;
fn iter(&self) -> impl Iterator<Item = Entry<'_>>;
fn since(&self, after: u64) -> impl Iterator<Item = Entry<'_>>;
```

- `put` assigns and returns the next sequence, even for an identical write.
  The new entry replaces the old one and moves to the end of publication order.
  If `expires_at <= now`, the publication still consumes a sequence but leaves
  the key absent, even if the previous value had a later deadline. It needs no
  storage capacity.
- `delete` deletes a present key and returns `Some(next_sequence)`. Removing
  an absent key returns `None` without advancing the sequence.
- `advance` rejects earlier times with `TimeReversed`. Equal time is a no-op.
  Advancing past any number of deadlines removes all entries due at or before
  the new time and releases their capacity. Expiration consumes no sequence.
  The original publication already supplied the deadline.
- `len` counts live keys. `get` returns the live entry or `None`.
- `iter` yields all live entries in strictly increasing sequence order.
  `since(after)` yields the same entries with `seq > after`, in the same order.
  `since(0)` is a full snapshot. A cursor at or beyond `head()` yields nothing.

Entries and iterators borrow the log. For a stable snapshot, read
`head()` and iterate under the same shared borrow. Mutation requires exclusive access.
A consumer replacing its state from a snapshot must drop keys missing from it.
Applying `since` alone to an older copy can leave deleted keys behind.

## Capacity and failure

Hermes Core targets 32-bit and 64-bit pointer widths.

The library uses `core` only. `Log::new` borrows caller-owned slots and
accepts a copyable `core::alloc::Allocator` handle, such as a shared
reference to a pool. More than `u32::MAX` slots returns `InvalidStorage`.
Zero slots are valid. The log reads no clock and performs no I/O.
Stack space is independent of input and log size.

`Log::new(slots, heap, max_bytes, now)` holds at most `slots.len()` keys
and at most `max_bytes` live payload bytes. Each entry counts as one slot
and `key.len() + value.len()` logical bytes. Credit the previous version
before checking its replacement against the limit. Metadata, spare block
capacity and allocator overhead are separate from logical bytes.

The allocator controls the physical limit. The combined length of one
key and value must fit in `u32` and a valid byte layout. Growth can
require room for both versions. Size classes or fragmentation can cause
allocation failure below the logical limit. An empty key with an empty
value requires no block. Expired publications require no allocation.

For `put` and `delete`, check failures in this order:

1. `SequenceExhausted` if a required sequence would exceed `u64::MAX`.
2. `KeysFull` if the resulting key count exceeds its limit.
3. `BytesFull` if the resulting payload exceeds its limit or a required
   allocation fails.

Sequences and capacity calculations never wrap. Every error preserves
time, sequence, entries, order and ownership of existing blocks.
The log never silently evicts a live entry. At sequence exhaustion reads, `advance` and
removal of absent keys still work.

## Example

This example starts at time 10 with two slots, a four-byte limit and
sufficient physical space. Replacing A gets credit for its old bytes.

| Operation | Result | Live entries in order |
|---|---|---|
| `put(A, x, 90)` | 1 | A@1 |
| `put(B, y, 20)` | 2 | A@1 B@2 |
| `put(A, zz, 30)` | BytesFull | A@1 B@2 |
| `put(A, z, 30)` | 3 | B@2 A@3 |
| `put(A, w, 10)` | 4 | B@2 |
| `advance(20)` | success | empty |

The final head is 4. `since(2)` is empty both before and after `advance(20)`.
No earlier version of A can reappear.

## Storage invariants

- The slot count fits in `u32`. The sentinel `u32::MAX` is
  outside the range of valid slot indices.
- Every live slot appears once in publication order and once in its hash
  bucket. All other slots are free. A free slot has sequence zero, including
  after storage reuse. A scan must never read its payload.
- Live payloads do not overlap. Their combined length equals the live byte
  count. Allocator-backed blocks stay valid until released. Replacing a
  key never moves another key's bytes.
- The next expiry check can run early. It must never run later than
  the earliest live deadline.

Dropping a log releases its live blocks. `into_storage()` consumes the log,
releases the blocks and returns the slots, allocator handle and byte limit.

The [allocator tests](hermes-core/tests/allocator.rs) cover exhaustion,
reuse and the interaction between physical and logical limits.
The [structural tests](hermes-core/src/log/tests.rs) check internal state.
The [storage tests](hermes-core/tests/storage.rs) check observable behaviour
against a reference map.

## Performance targets

Aim for expected constant-time lookup, insertion, replacement and removal,
excluding hashing, comparing and moving bytes. Aim for linear snapshot traversal
and `since` work proportional to the number of surviving matches plus one.
Measure allocation and expiration pauses separately from steady-state
writes. These are performance targets, not correctness requirements.
