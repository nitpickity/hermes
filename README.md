# Hermes

One volatile, TTL-aware compacted topic per process. One writer loop owns the log,
a shared snapshot and a byte ring. No per-subscriber queues or external crates.

```sh
cargo run --release -p hermes-demo                # two subscribers, real TCP
cargo run --release -p hermes-demo -- serve      # publish :7700, subscribe :7701
```

Both listeners default to loopback. To change them supply two socket addresses
after `serve`. Use a trusted network; the protocol is plaintext. The demo uses
400,000 slots, a 1.2 GB arena and 64 MiB of tail. Allow another arena's worth
of RAM plus frame headers for the cached snapshot and space for TCP buffers.
A publisher gets a 1 MiB receive buffer. Limits: 32 publishers and 512 readers.

## Wire contract

Connect to the publish port and send one or more frames. All integers are
unsigned big endian. The header is 25 bytes followed by raw key and value:

```
tag:u8  sequence:u64  expires_at:u64  key_len:u32  value_len:u32  key  value
```

- `1` put: absolute Unix seconds. An expired put supersedes the old value.
- `2` delete: deadline and value length zero. Missing keys are a successful no-op.
- `3` ready: subscriber only. Sequence is the snapshot head. Other fields zero.

Publish with sequence zero and at most 65,536 bytes including header. Read one
byte per command in order: `0` accepted in RAM, `1` rejected for capacity.
Malformed streams are closed; a lost acknowledgement leaves the outcome unknown.
Idle publisher connections time out after 60 seconds. There is no durable commit:
restart loses the topic. `SPEC.md` defines storage semantics.

Connect to the subscribe port with a fresh map. Apply puts until `Ready`, then
apply consecutive live changes including deletes. Sequences may skip during the
snapshot. The source sequence is independent of a replica's local write count.
Advance local time even when idle: expiry emits no delete. Treat an already
expired put as a removal. A cached snapshot can precede recent mutations; these
follow `Ready` immediately. On EOF, gaps or partial frames reconnect with a new
map and replace the old view. Slow readers that lose the ring are disconnected.
See [fanout](hermes-transfer/README.md) for the Sans-I/O interface.

```python
import socket, struct, time
with socket.create_connection(('127.0.0.1', 7700)) as s:
    s.sendall(struct.pack('!BQQII', 1, 0, int(time.time()) + 60, 1, 3) + b'a' + b'new')
    assert s.recv(1) == b'\0'
```

## Reproduce

```sh
cargo nextest run --workspace
cargo run --release -p hermes-core --example storage -- 300000
cargo run --release -p hermes-demo --example load -- 300
```

The load driver preloads the log, connects real TCP readers and checks each
snapshot's keys, count and sequence. It then sends 2,500 overwrites through the
publisher socket at 2 ms intervals. Readers verify source order, key and value
length without retaining 300 copies of the map. Latency starts at the scheduled
send time, ends at decode and includes writer stalls. The small extra arena
space forces two full compactions. The test fails on a gap, rejection, missing
delivery or any latency of one second or more. The cold join sends over 300 GB
uncompressed on loopback. Use `2` instead of `300` for a quick smoke test.

## Original baseline on macOS, arm64, Rust 1.100.0, release

The unstaged 300-connection run on loopback produced:

```text
300000 keys, 1000200000 raw bytes, 300 TCP clients
all snapshots verified in 34.804707917s
2500 writes at 500/s; 750000 verified deliveries; scheduled-to-decode ms: p50 4.39 p99 33.57 max 67.40
```

This is five seconds of live traffic **after** bootstrap, not a WAN or endurance
measurement. Live payload plus framing costs about 504 MB/s across 300 clients.
Allow at least 4.1 Gbit/s before TCP and link overhead. The daemon does not compress.
The load driver uses a 16 MiB ring and 1,000 writes of arena headroom; the daemon
uses larger defaults. Near a completely full arena, repeated packs can dominate
latency. Snapshot encoding also pauses writes, but sending the image does not.

### Decisions from the runs

- At 10,000 keys an intrusive hash index and write-order list made initial fill
  34× and 500 replacements 23× faster than the original linear array in a
  single paired run. The slot array stores its own bucket heads; no third slice.
  A full pack was 0.85× as fast. At 300,000 keys the linear fill did not
  finish within 300 seconds. Indexed fill completed in 151 ms and a forced
  pack took 54 ms. The timeout gives a lower bound, not an exact speedup.
- The first 300-connection burst failed during snapshot construction. Staging
  admission at 32 outstanding connects worked. A dedicated acceptor and bounded
  512-socket handoff let the original unstaged burst pass. Excess sockets close.
- One shared image is reused for 30 seconds, longer while clients are still
  transferring it, provided its continuation is retained. An overwritten tail
  invalidates that generation. The next connection builds a fresh image. Readers
  blocked without write progress for 30 seconds are dropped. Keep both halves
  of the subscriber connection open. Retry with backoff after disconnect.

For the matched single-broker workload, configuration and measured saturation
results, see [Kafka comparison](bench/kafka/README.md).


## Single-worker batching (macOS arm64, release)

At 4,000/s the original worker spent 4.76 s on delivery, 1.33 s sleeping and
0.067 s on ingress in a 6.165 s run; 1,052 of 1,057 iterations took at least
19 frames. At 11,000/s with a 256 KiB budget, 5.50 of 5.64 s elapsed inside
socket writes. Read and live write budgets are now 1 MiB, while snapshot writes
stay at 256 KiB. Sleep only when no publisher supplied bytes. No batch fill delay.

```sh
ARENA_BYTES=1200000000 STAGE_SECONDS=20 cargo run --release -p hermes-demo --example load -- 300 500 4000 6000 11000 12500 14000
```

| Offered/s | Delivered | p99 ms | Max ms | Drain s |
|---:|---:|---:|---:|---:|
| 500 | 3M | 6.78 | 16.34 | 20.004 |
| 4,000 | 24M | 9.02 | 72.69 | 20.027 |
| 6,000 | 36M | 19.44 | 87.57 | 20.024 |
| 11,000 | 66M | 91.33 | 142.17 | 20.047 |
| 12,500 | 75M | 82.08 | 108.97 | 20.050 |
| 14,000 | 84M | 723.39 | 816.21 | 20.855 |

One publisher, 300 loopback readers, same 16 MiB test ring. At 14,000/s the
publisher took 20.701 s to submit, so the latency check alone hides overload.

See [Performance envelope v1](bench/envelope/RESULTS.md) for the frozen multi-axis comparison, controls and raw data.
