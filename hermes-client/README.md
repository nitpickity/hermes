# Hermes client

`hermes-client` is a Sans-I/O Rust library. It uses `no_std`, borrows metadata slots,
uses the supplied allocator for payloads and depends only on [hermes-core](../hermes-core/README.md).
The host supplies transport, framing via `Frame::decode` and Unix time.
See the [client contract](SPEC.md) and [blocking TCP adapter](examples/support/mod.rs).

## Try TCP

Run the broker and [client](examples/tcp.rs) in separate terminals on a
trusted machine. From the workspace root, start the broker on Linux.

```sh
cargo run --release --bin hermes-broker
```

In another terminal, watch a key.

```sh
cargo run -p hermes-client --example tcp -- watch sensor
```

In a third terminal, change its value.

```sh
cargo run -p hermes-client --example tcp -- put sensor 21
cargo run -p hermes-client --example tcp -- put sensor 22
cargo run -p hermes-client --example tcp -- delete sensor
```

Puts expire after 60 seconds. Append `HOST:PORT` to override the default
publisher address `127.0.0.1:7700` or subscriber address `127.0.0.1:7701`.
The watcher receives the entire topic and prints the selected key's
current value after Ready and when it changes. One read can combine several
updates. It handles Resync on the same connection. On disconnect, restart
the watcher to build a fresh view.

The example assumes 64 KiB frames and two views of 100,000 slots and 64 MiB
each. Adjust these for larger topics or expiry overlap. The adapter keeps
partial frames across reads and advances expiry during idle timeouts.

For a [self-contained demo](../hermes-linux/examples/demo.rs) with two readers, run

```sh
cargo run -p hermes-linux --example demo
```

## Client API

- **Publisher.** Construct `Batch` with a byte slice. Append puts and
  deletes. A command that exceeds the remaining space leaves the batch
  intact. `finish()` returns the bytes and a `Replies` tracker. Send once
  and feed each reply byte to `accept()` in order. If transport fails,
  `pending()` counts the outcomes still unknown. For large batches, read
  replies concurrently so neither socket direction blocks the other.
  A malformed reply freezes the pending count. Discard the connection.
- **Subscriber.** `Subscriber::new(slots, heap, max_bytes, now)` divides
  slots and the live byte limit between the visible and staging views.
  The shared allocator must accommodate both, including [expiry overlap](../hermes-core/TOPIC.md#expiry-and-subscriber-capacity).
  Call `advance(now)` before applying a group of frames and while idle.
  Supply nondecreasing Unix seconds. `apply(frame)` uses that time.
  `head()` is absent until the first Ready.
  During recovery `is_live()` is false and `get` reads the last complete
  view with local expiry. A failed frame disconnects the subscriber.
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
| 4 | Resync | Subscriber only. All 24 bytes after the tag are zero. |

The Linux broker uses [in-stream recovery](../hermes-linux/README.md#recovering-without-reconnecting).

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

1. Connect and keep both halves of the socket open. Send no data.
2. Apply puts and deletes to an empty private map. Sequences increase
   strictly and may have gaps. An expired put removes the previous value.
3. At `Ready(head)`, expose the map. A cached snapshot may have newer
   changes waiting in history. Expect consecutive updates from `head + 1`.
4. Advance local time even when idle. Expiry sends no frame.
5. On Resync during live delivery, repeat steps 2 and 3. Keep expiring the
   old map until the replacement is ready. Replace the entire map at Ready,
   whose head must be at least the last live sequence before Resync.
6. On EOF or a decoding or transport failure, call `disconnect()` if you
   keep the subscriber. Its last view remains readable and may be stale.
   Reconnect with a new subscriber. You can reuse the same slots and allocator.

The writer builds one [shared snapshot](../hermes-core/TOPIC.md#sharing-a-snapshot).
Each socket drains it independently. The cache can be reused for 30 seconds
and stays available longer while readers drain it, provided its continuation
is still in history.
