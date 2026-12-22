# Hermes client contract

The host supplies ordered bytes, complete decoded frames, storage and time.
The client uses the caller’s allocator through the log. It performs no I/O,
reads no clock and uses no unsafe code or
stack space proportional to input size. See the [wire format](README.md#wire-format)
and [storage contract](../SPEC.md).

## Subscriber

One subscriber follows one source lifetime. Its visible state consists of
a map, a source sequence called the head, and local time. `get`, `len` and
`is_empty` observe only that map. `head()` is `None` until the first Ready.
`Some(0)` means a complete view at sequence zero. An empty map alone says
nothing about readiness.

| State | Visible map | Allowed frames |
|---|---|---|
| Loading | Empty | Put, Delete, Ready |
| Live | Last complete view with subsequent updates | Put, Delete, Resync |
| Resyncing | Previous complete view with local expiry | Put, Delete, Ready |
| Disconnected | Last visible map with local expiry | None |

`is_live()` is true only in Live. The four states describe the contract.
The implementation derives them from the session, validator and visible head.

### Time

`new(slots, heap, max_bytes, now)` starts in Loading at the supplied Unix second.
Only `advance(now)` changes time. It works in every state, including while
idle or disconnected. Equal time succeeds. Earlier time returns
`TimeReversed` without changing either map, the head or the session.

An entry survives exactly while `now < expires_at`. Advance expires due
entries in the visible and any pending map without consuming a sequence.
A pending map starts at the visible time and advances with it, so a valid
advance of the visible map is also valid for the pending map.

### Frame application

`apply(frame)` uses the last supplied time. Validate order before applying
a mutation. A Put replaces its key, even when its value is empty. An
already expired Put removes the key. Delete leaves the key absent. An
absent Delete still advances the source sequence.

- Loading and Resyncing start with an empty private map. Apply mutations
  there in strictly increasing positive sequence order. Gaps are legal.
- Ready is legal only while building a private map. Its head must be at
  least the last private sequence and the previous visible head, if any.
  Publish the entire map and head together and enter Live. Keys missing
  from the replacement disappear.
- Live mutations must have exactly the next sequence. Commit the visible
  head only after applying the mutation. At `u64::MAX` no further live
  mutation is legal. Expiry and Resync remain possible.
- Resync is legal only in Live. Start rebuilding privately. The previous
  visible head is the minimum acceptable Ready head, even if all keys expire.

An invalid transition or sequence returns `Protocol(OutOfOrder)`. Storage
failures return `Storage(error)`. Either error disconnects the session.
The visible map, head and time are unchanged. Further frames return
`Disconnected`, including a Ready that would otherwise publish staged data.

On EOF, a decoding error or a permanent transport failure the host calls
`disconnect()` or drops the subscriber. Disconnect is idempotent and has
the same visibility guarantees as a failed frame. The retained view may
be stale. Reconnect with a new subscriber, which may reuse the slots and allocator.

### Capacity and correctness

Slot count and live byte limit split in half, rounded down for the
initial staging view. The halves exchange roles at each Ready. Budget
each for the largest intermediate map, including [expiry overlap](../hermes-core/TOPIC.md#expiry-and-subscriber-capacity).
The views share one allocator. Allow enough space for both maps and
replacement allocations. A failed update preserves the visible map.
Ready releases the superseded blocks, and disconnection releases staging.

For a conforming source, complete ordered delivery, sufficient capacity
and aligned logical time, the visible map at Ready and after each accepted
live mutation equals the source map at that head and time. The argument
has three parts.

1. The [topic stream](../hermes-core/TOPIC.md#rolling-snapshot) supplies
   surviving entries and every intervening mutation through Ready. Applying
   them to an empty map leaves the latest surviving value for each key.
2. Each subsequent live step applies exactly the next source mutation
   with the same replacement and expiry rules. Equal time advances remove
   the same due keys on both sides.
3. Resync repeats the first step privately. Only a validated Ready can
   replace the visible map. Errors remove the path to that swap.

A receiver cannot detect a source omitting a survivor before Ready or
lying about a value. Clock skew may change which keys survive. A head
identifies publication progress within one lifetime, not freshness or
durability.

## Publisher

A successful append adds exactly one complete command with sequence zero.
A failed append leaves all prior bytes and the command count unchanged.
Exact fits succeed. `finish()` returns the encoded prefix and one pending
outcome per command. Commands in a batch can succeed or fail independently.

Feed one reply byte per command in order. Accepted and Rejected each reduce
`pending()` by one. An extra reply returns `OutOfOrder`. An unknown byte with
commands pending returns `InvalidHeader`. After either error every further
byte returns `OutOfOrder` and the count stays fixed. Discard the connection.
On transport failure stop feeding replies. The remaining count is the
number of unmatched commands. An absent reply gives no basis for assuming
rejection or safely retrying. Acceptance covers RAM only.

## Verification

Run `cargo test -p hermes-client`. The [reference model](tests/state.rs)
uses ordered maps and its own transition rules. It checks every prefix of
all 161,051 five-action traces over 11 actions with one slot and two bytes
per view. It compares results, liveness, head, size and every possible key
in that alphabet. A second test compares actual Topic bytes decoded into
a Subscriber against a source map over 32 rounds. [Boundary tests](src/tests.rs)
cover sequence exhaustion, clock reversal, capacity and reply failures.
These are bounded checks. They do not prove correctness for all inputs.
