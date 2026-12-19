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
`now < expires_at`. Only `advance` changes `now`.

The log starts empty at sequence zero. `head()` returns the last assigned
sequence, even if the log is now empty. Sequences are local to one log lifetime.

## Operations

```rust
fn head(&self) -> u64;
fn len(&self) -> usize;
fn get(&self, key: &[u8]) -> Option<Entry<'_>>;
fn put(&mut self, key: &[u8], value: &[u8], expires_at: u64) -> Result<u64, Error>;
fn remove(&mut self, key: &[u8]) -> Result<Option<u64>, Error>;
fn advance(&mut self, now: u64) -> Result<(), Error>;
fn iter(&self) -> impl Iterator<Item = Entry<'_>>;
fn since(&self, after: u64) -> impl Iterator<Item = Entry<'_>>;
```

- `put` assigns and returns the next sequence, even for an identical write.
  The new entry replaces the old one and moves to the end of publication order.
  If `expires_at <= now`, the publication still consumes a sequence but leaves
  the key absent, even if the previous value had a later deadline. It needs no
  storage capacity.
- `remove` deletes a present key and returns `Some(next_sequence)`. Removing
  an absent key returns `None` without advancing the sequence.
- `advance` rejects earlier times with `TimeReversed`. Equal time is a no-op.
  Advancing past any number of deadlines removes all entries due at or before
  the new time and releases their capacity. Expiration consumes no sequence:
  the original publication already supplied the deadline.
- `len` counts live keys. `get` returns the live entry or `None`.
- `iter` yields all live entries in strictly increasing sequence order.
  `since(after)` yields the same entries with `seq > after`, in the same order.
  `since(0)` is a full snapshot. A cursor at or beyond `head()` yields nothing.

Entries and iterators borrow the log. A shared borrow gives a stable snapshot:
read `head()` and iterate under that borrow. Mutation requires exclusive access.
A consumer replacing its state from a snapshot must drop keys missing from it.
Applying `since` alone to an older copy can leave deleted keys behind.

## Capacity and failure

The core uses `core` only: no `std`, `alloc`, dependencies or unsafe code.
Construction borrows caller-owned storage for the log's lifetime and rejects
invalid layouts with `InvalidStorage`. No operation allocates, performs I/O,
reads a clock or requires stack space proportional to the input or log size.

A valid log has two fixed limits: live key count and total live payload bytes.
Each entry costs one slot and exactly `key.len() + value.len()` payload bytes.
Metadata is budgeted separately. Check the **resulting** state, crediting the
old entry before charging its replacement. Exact fits succeed. Fragmentation
must not cause failure, even if satisfying a write requires moving bytes.

For `put` and `remove`, check failures in this order:

1. `SequenceExhausted` if a required sequence would exceed `u64::MAX`.
2. `KeysFull` if the resulting key count exceeds its limit.
3. `BytesFull` if the resulting payload exceeds its limit.

Arithmetic never wraps. Every error preserves the previous observable state,
including time, sequence, entries, order and available capacity. The log never
silently evicts a live entry. At sequence exhaustion reads, `advance` and
removal of absent keys still work.

## Example

At time 10, with two slots and four payload bytes:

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

## Performance targets

Aim for expected constant-time lookup, insertion, replacement and removal,
excluding hashing, comparing and moving bytes. Aim for linear snapshot traversal
and `since` work proportional to the number of surviving matches plus one.
Measure payload relocation and expiration pauses separately from steady-state
writes. These are performance targets, not correctness requirements.
