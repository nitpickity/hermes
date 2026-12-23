# Client protocol

`hermes_core::client` implements the client protocol without I/O.
It borrows metadata slots and uses the caller’s allocator for payloads.
The host supplies transport, framing via `Frame::decode` and Unix time.
See the [client contract](CLIENT-SPEC.md) and [blocking TCP adapter](examples/support/mod.rs).

For Tokio, the [Rust client](../hermes-client/README.md) supplies the transport,
clock and bounded storage. It supports raw events, managed lookups and
opt-in recovery.

## Try TCP

Run the broker and [client](examples/tcp.rs) in separate terminals on a
trusted machine. From the workspace root, start the broker on Linux or macOS.

```sh
cargo run --release --bin hermes-broker
```

In another terminal, watch a key.

```sh
cargo run -p hermes-core --example tcp -- watch sensor
```

In a third terminal, change its value.

```sh
cargo run -p hermes-core --example tcp -- put sensor 21
cargo run -p hermes-core --example tcp -- put sensor 22
cargo run -p hermes-core --example tcp -- delete sensor
```

Puts expire after 60 seconds. Append `HOST:PORT` to override the default
publisher address `127.0.0.1:7700` or subscriber address `127.0.0.1:7701`.
The watcher receives the entire topic and prints the selected key's
current value after Ready and when it changes. One read can combine several
updates. On disconnect, restart
the watcher to build a fresh view.

The example assumes 64 KiB frames and one view of 100,000 slots and 64 MiB. Adjust these for larger topics or expiry overlap. The adapter keeps
partial frames across reads and advances expiry during idle timeouts.

For a [self-contained demo](../hermes-broker/examples/demo.rs) with two readers, run

```sh
cargo run -p hermes-broker --example demo
```

## Client API

- **Publisher.** Construct `Batch` with a byte slice. Append puts and
  deletes. A command that exceeds the remaining space leaves the batch
  intact. `finish()` returns the bytes and a `Replies` tracker. Send once
  and feed each reply byte to `accept()` in order. If transport fails,
  `pending()` counts the outcomes still unknown. For large batches, read
  replies concurrently so neither socket direction blocks the other.
  A malformed reply freezes the pending count. Discard the connection.
- **Subscriber.** `Subscriber::new(slots, heap, max_bytes, now)` uses all slots
  and the live byte budget for one map. Allow for [expiry overlap](TOPIC.md#expiry-and-subscriber-capacity).
  Call `advance(now)` before applying a group of frames and while idle.
  Supply nondecreasing Unix seconds. `apply(frame)` uses that time.
  `head()` is absent until the first Ready.
  The map stays private until Ready. A failed frame disconnects the
  subscriber. A complete view remains readable with local expiry.
  A reversed clock reading can be corrected and retried.

## Wire format

Each frame starts with a 25-byte header, followed by the key and value.
All integers are unsigned and big-endian. Lengths count bytes.

```text
tag:u8  sequence:u64  expires_at:u64  key_len:u32  value_len:u32  key  value
```

| Tag | Meaning | Fields |
|---|---|---|
| 1 | Put | Absolute expiry in Unix seconds. An empty value is valid. |
| 2 | Delete | Expiry and value length are zero. |
| 3 | Ready | Sequence is the snapshot head. Expiry and both lengths are zero. |

## Publish

Send puts and deletes with sequence zero. The default maximum frame size is
65,536 bytes including the header. Each command returns one byte in order.
`0` means accepted in RAM and `1` means rejected. Deleting a missing key
succeeds without publishing a change.

```python
import socket, struct, time

with socket.create_connection(("127.0.0.1", 7700)) as publisher:
    key, value = b"a", b"new"
    deadline = int(time.time()) + 60
    header = struct.pack("!BQQII", 1, 0, deadline, len(key), len(value))
    publisher.sendall(header + key + value)
    assert publisher.recv(1) == b"\x00"
```

Malformed input closes the connection. A missing acknowledgement leaves
the outcome unknown. Idle publisher connections time out after 60 seconds.

## Subscribe

1. Connect and send one request using `join.encode(&mut [0; 9])`. Keep both
   halves open. Ordinary requests are eight-byte big-endian checkpoints.
   - Use `Join::After(0)` for a full snapshot into an empty subscriber.
   - For an intact disconnected subscriber from the **same topic lifetime**,
     use `Join::After(subscriber.resume()?)`. This hides the map until the
     next Ready. At `u64::MAX` the encoder appends byte 0 to the checkpoint.
     A restarted source can reuse sequence numbers. Start fresh if identity
     is uncertain.
   - Use `Join::Replica` to volunteer for recovery and request a full snapshot.
     Send eight 0xff bytes and byte 1. Read `REPLICA_ACK` (0x52) and the
     broker's 16-byte big-endian generation before decoding frames. Keep that
     generation with this view for [recovery](CLIENT-SPEC.md#recovery-offers).
2. Apply puts and deletes to the private map. Sequences increase strictly
   above the checkpoint (zero for a replica join) and may have gaps. An
   expired put removes the previous value.
3. At `Ready(head)`, expose the map. A cached snapshot may have newer
   changes waiting in history. Live sequences also increase strictly
   and may skip superseded values.
4. Advance local time even when idle. Expire values locally. A put may
   expire while its bytes are in flight. Apply it at the time the complete
   frame arrives so it still clears any older value.
5. On EOF or a decoding or transport failure, call `disconnect()` if you
   keep the subscriber. Its last view remains readable and may be stale.
   Discard partial frame bytes. If a resume ends before Ready, reconnect
   with zero and a new subscriber. You can reuse the slots and allocator.

An up-to-date replica receives Ready immediately. Even after ring wrap,
the broker can [scan newer values](TOPIC.md#resume) when
no removal could be missing. If the sequence is ahead or recovery is
unsafe, the broker closes the connection without completing the join.
The example watcher always starts empty.

The writer builds one [shared snapshot](TOPIC.md#sharing-a-snapshot).
Each socket drains it independently. The cache can be reused for 30 seconds
and stays available longer while readers drain it, provided its continuation
is still in history.
