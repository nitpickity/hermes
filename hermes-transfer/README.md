# Fanout

One `Fanout` owns a log and a caller-provided byte ring. Each write encodes
one mutation into the ring, regardless of subscriber count. Budget at least
`HEADER + max_key_bytes + max_value_bytes` and enough space for writes during
a snapshot transfer. An oversized publication fails before changing the log.

1. Call `subscribe()` to capture a snapshot iterator and matching `Reader`.
   Encode the iterator once, including `Ready`. Its borrow ends before the next
   mutation. Share those bytes and copy the reader for each new subscriber.
2. Send the snapshot first. `pending` then borrows a contiguous run of live
   bytes, possibly spanning frames or ending midway through one. Write without
   blocking and immediately report the accepted count to `written`. An empty
   slice means caught up. On backpressure, leave the reader alone.
3. `Lagged` means unread bytes were overwritten. Discard the partial stream,
   open a new one and bootstrap an empty replica. Never splice a new snapshot
   into a partial frame. Readers are valid only for their originating fanout.

`Reader` tracks sender bytes. `Cursor` checks receiver sequence numbers. Give
both logs time updates independently: expiry produces no traffic. See
`cargo run -p hermes-demo` for a two-client loopback example.
