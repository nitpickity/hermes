# Hermes client

`hermes-client` is a Sans-I/O Rust library. It uses `no_std`, borrows its
storage and depends only on [hermes-core](../hermes-core/README.md).
The host supplies transport, framing via `Frame::decode` and Unix time.
See the [client contract](SPEC.md), [TCP adapter](../hermes-broker/examples/support/mod.rs) and
[complete demo](../hermes-broker/examples/demo.rs).

```sh
cargo run -p hermes-broker --example demo
```

- **Publisher.** Construct `Batch` with a byte slice. Append puts and
  deletes. A command that exceeds the remaining space leaves the batch
  intact. `finish()` returns the bytes and a `Replies` tracker. Send once
  and feed each reply byte to `accept()` in order. If transport fails,
  `pending()` counts the outcomes still unknown. For large batches, read
  replies concurrently so neither socket direction blocks the other.
  A malformed reply freezes the pending count. Discard the connection.
- **Subscriber.** Give `Subscriber::new` slot and payload buffers sized for two
  views. Each half must fit one complete view, including [expiry overlap](../hermes-core/TOPIC.md#expiry-and-subscriber-capacity).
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

The Linux broker uses [in-stream recovery](../hermes-broker/README.md#recovering-without-reconnecting).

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
   Reconnect with a new subscriber. You can reuse the same buffers.

The writer builds one [shared snapshot](../hermes-core/TOPIC.md#sharing-a-snapshot).
Each socket drains it independently. The cache can be reused for 30 seconds
and stays available longer while readers drain it, provided its continuation
is still in history.
