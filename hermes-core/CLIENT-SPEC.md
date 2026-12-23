# Hermes client contract

The host supplies ordered bytes, complete decoded frames, storage and time.
The client uses the caller’s allocator through the log. It performs no I/O,
reads no clock and uses no unsafe code or
stack space proportional to input size. See the [wire format](CLIENT.md#wire-format)
and [storage contract](../SPEC.md).

## Subscriber

One subscriber follows one source lifetime. Its visible state consists of
a map, a source sequence called the head, and local time. `get`, `len` and
`is_empty` observe only that map. `head()` is `None` during loading.
`Some(0)` means a complete view at sequence zero. An empty map alone says
nothing about readiness.

| State | Visible map | Allowed frames |
|---|---|---|
| Loading | Empty | Put, Delete, Ready |
| Live | Last complete view with subsequent updates | Put, Delete |
| Disconnected | Last visible map with local expiry | None |

`is_live()` is true only in Live.

### Time

`new(slots, heap, max_bytes, now)` starts in Loading at the supplied Unix second.
Only `advance(now)` changes time. It works in every state, including while
idle or disconnected. Equal time succeeds. Earlier time returns
`TimeReversed` without changing the map, the head or the session.

An entry survives exactly while `now < expires_at`. Advance expires due
entries without consuming a sequence.

### Frame application

`apply(frame)` uses the last supplied time. Validate order before applying
a mutation. A Put replaces its key, even when its value is empty. An
already expired Put removes the key. Delete leaves the key absent. An
absent Delete still advances the source sequence.

- Loading starts with an empty or resumed private map. Apply mutations
  there in strictly increasing positive sequence order. Gaps are legal.
- Ready is legal only while building a private map. Its head must be at
  least the last private sequence. Expose the map and head together.
- Live mutations must have a strictly greater sequence. Commit the visible
  head only after applying the mutation. At `u64::MAX` no further live
  mutation is legal. Expiry remains possible.

An invalid transition or sequence returns `Protocol(OutOfOrder)`. Storage
failures return `Storage(error)`. Either error disconnects the session.
The visible map, head and time are unchanged. Further frames return
`Disconnected`, including a Ready that would otherwise publish staged data.

On EOF, a decoding error or a permanent transport failure the host calls
`disconnect()` or drops the subscriber. Disconnect is idempotent and has
the same visibility guarantees as a failed frame. The retained view may
be stale. Only a disconnected replica with a nonzero visible head can
call `resume()`. It returns that sequence and enters Loading, retaining
the map privately. The next mutation must exceed the returned sequence.
Ready must be at least that sequence. An invalid resume request returns
`Protocol(OutOfOrder)` without changing the replica. A failed catch-up
requires a fresh subscriber. Only reuse a map across connections when
the host knows the topic lifetime has not changed.

### Recovery offers

A donor explicitly borrows a frozen view with `Subscriber::recovery()`.
Only a disconnected, visible, nonzero head is eligible. Ready establishes
consistency and consecutive live updates preserve it. Any live gap blocks
export until another successful Ready, even after further consecutive
updates. A same-lifetime resume can restore eligibility. Advance local
expiry before borrowing. A valid snapshot may contain zero entries.
The host retains the generation from the [replica join](CLIENT.md#subscribe).
Reconnect to the subscription service and send `recovery.offer(generation)`.
Only after `SELECT_DONOR` send the frozen frames and finish the write side.
Transfer ordinals and local storage sequences cannot identify the source
head. Always use a fresh view and generation when rejoining as a replica.

### Capacity and correctness

One map uses the entire slot and live byte budget. Size it for the
largest intermediate map, including [expiry overlap](TOPIC.md#expiry-and-subscriber-capacity)
and temporary allocations during growth. A failed update preserves the
visible map. Dropping the subscriber releases its blocks.

With ordered delivery, sufficient capacity and aligned logical time,
the map matches the source at Ready and whenever caught up. The
[topic stream](TOPIC.md#rolling-snapshot) supplies surviving
values and the removals needed to clear stale entries. A superseded put
can be omitted if its replacement or removal follows. Between these
points the head records the last applied sequence. The map can still
contain older values whose replacements are in flight.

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

Run `cargo test -p hermes-core`. The [reference model](tests/state.rs)
uses ordered maps and its own transition rules. It checks every prefix of
all 161,051 five-action traces over 11 actions with one slot and two bytes
of payload. It compares results, liveness, head, size and every possible key
in that alphabet. A second test compares actual Topic bytes decoded into
a Subscriber against a source map over 32 rounds. [Boundary tests](src/client/tests.rs)
cover sequence exhaustion, clock reversal, capacity and reply failures.
These are bounded checks. They do not prove correctness for all inputs.
