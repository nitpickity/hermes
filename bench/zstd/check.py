"""Zstd -2 on synthetic Hermes wire bytes. Requires Python 3.10+ and libzstd."""

import ctypes as c
import json
import random
import statistics
import struct
import time
from ctypes.util import find_library

lib = c.CDLL(find_library("zstd") or "/opt/homebrew/opt/zstd/lib/libzstd.dylib")
ptr, size = c.c_void_p, c.c_size_t


def bind(name, result, *args):
    fn = getattr(lib, "ZSTD_" + name)
    fn.restype = result
    fn.argtypes = args
    return fn


version = bind("versionString", c.c_char_p)
bound = bind("compressBound", size, size)
error = bind("isError", c.c_uint, size)
compress = bind("compressCCtx", size, ptr, ptr, size, ptr, size, c.c_int)
decompress = bind("decompressDCtx", size, ptr, ptr, size, ptr, size)
encoder = bind("createCCtx", ptr)()
decoder = bind("createDCtx", ptr)()
assert encoder and decoder

VALUE = 3326
FRAME = VALUE + 33
COUNT = 20000


def corpus(kind):
    rng = random.Random(42)
    data = bytearray()
    for i in range(COUNT):
        key = i * 7919 % 300000
        data.extend(
            struct.pack("!BQQII", 1, i + 1, 1800000000 + rng.randrange(7200), 8, VALUE)
        )
        data.extend(struct.pack("<Q", key))
        if kind == "random":
            data.extend(rng.randbytes(VALUE))
            continue
        # Fixed-size synthetic telemetry, with optional opaque binary attachments.
        fields = {
            "device": key,
            "time": 1799999900 + i // 500,
            "region": rng.choice(["us", "eu", "au"]),
            "readings": [
                {
                    "sensor": s,
                    "value": rng.randrange(100000),
                    "quality": rng.randrange(5),
                    "status": rng.choice(["ok", "idle", "stale"]),
                }
                for s in range(48)
            ],
        }
        body = json.dumps(fields, separators=(",", ":")).encode()
        if kind == "mixed":
            body = body[: VALUE // 2]
        assert len(body) <= VALUE
        data.extend(body + rng.randbytes(VALUE - len(body)))
    return bytes(data)


def run(kind, data, records):
    length = records * FRAME
    cap = bound(length)
    dst = c.create_string_buffer(cap)
    out = c.create_string_buffer(length)
    start = c.cast(c.c_char_p(data), ptr).value
    times = []
    for trial in range(4):
        encoded = enc = dec = 0
        batches = COUNT // records
        for j in range(batches):
            src = start + j * length
            t = time.perf_counter_ns()
            n = compress(encoder, dst, cap, src, length, 2)
            mid = time.perf_counter_ns()
            m = decompress(decoder, out, length, dst, n) if not error(n) else -1
            end = time.perf_counter_ns()
            assert m == length
            if trial == 0:
                assert out.raw == data[j * length : (j + 1) * length]
            enc += mid - t
            dec += end - mid
            encoded += n
        if trial:
            times.append((enc / batches / 1000, dec / batches / 1000))
    e, d = map(statistics.median, zip(*times))
    wire = encoded / (batches * records)
    print(
        f"{kind},{records},{FRAME / wire:.3f},{wire:.1f},{e:.2f},{d:.2f},{length / e:.1f},{length / d:.1f}",
        flush=True,
    )


print("libzstd", version().decode(), "level 2; seed 42; frame bytes", FRAME)
print("kind,records,ratio,bytes_per_record,encode_us,decode_us,encode_MBps,decode_MBps")
for kind in ("structured", "mixed", "random"):
    data = corpus(kind)
    for records in (1, 5, 10, 25, 100, COUNT):
        run(kind, data, records)
bind("freeCCtx", size, ptr)(encoder)
bind("freeDCtx", size, ptr)(decoder)
