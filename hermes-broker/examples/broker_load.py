"""Loopback smoke benchmark for target/release/hermes-broker. Run from workspace root."""
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
import socket
import struct
import subprocess
from time import perf_counter_ns

HEADER = struct.Struct(">BQQII")
VALUE = bytes(1024)
BATCH = 64
ROUNDS = 1000


def put(key):
    return HEADER.pack(1, 0, 2**64 - 1, 4, len(VALUE)) + key.to_bytes(4, "big") + VALUE


def connect(port):
    sock = socket.create_connection(("127.0.0.1", port), timeout=10)
    sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
    return sock


@contextmanager
def broker():
    with subprocess.Popen(
        ["target/release/hermes-broker", "--publish", "127.0.0.1:0",
         "--subscribe", "127.0.0.1:0"], stderr=subprocess.PIPE, text=True
    ) as process:
        try:
            _, pub, _, sub = process.stderr.readline().split()
            with connect(int(pub.split(":")[-1])) as writer:
                yield writer, int(sub.split(":")[-1])
        finally:
            process.terminate()
            if process.wait(timeout=8):
                raise RuntimeError(process.stderr.read())


def receive(sock, size):
    data = bytearray()
    while len(data) < size:
        chunk = sock.recv(size - len(data))
        if not chunk:
            raise EOFError("connection closed")
        data.extend(chunk)
    return data


def publish(writer, batch):
    start = perf_counter_ns()
    writer.sendall(batch)
    if receive(writer, BATCH) != bytes(BATCH):
        raise RuntimeError("rejected publication or missing ACK")
    return (perf_counter_ns() - start) / 1000


def drain(sock, remaining):
    with sock:
        while remaining:
            chunk = sock.recv(min(remaining, 256 * 1024))
            if not chunk:
                raise EOFError("reader dropped")
            remaining -= len(chunk)


def report(label, samples, start):
    rate = len(samples) * BATCH * 1e9 / (perf_counter_ns() - start)
    samples.sort()
    print(f"{label}: {rate:,.0f} puts/s, batch ACK p50 {samples[len(samples)//2]:.0f} "
          f"us, p99 {samples[len(samples)*99//100]:.0f} us")


def fanout(count):
    batch = b"".join(map(put, range(BATCH)))
    with broker() as (writer, port), ThreadPoolExecutor() as pool:
        readers = []
        for _ in range(count):
            reader = connect(port)
            reader.sendall(bytes(8))
            if receive(reader, HEADER.size) != HEADER.pack(3, 0, 0, 0, 0):
                raise RuntimeError("expected Ready(0)")
            readers.append(pool.submit(drain, reader, len(batch) * ROUNDS))
        start = perf_counter_ns()
        samples = [publish(writer, batch) for _ in range(ROUNDS)]
        for reader in readers:
            reader.result()
        report(f"{count} live readers", samples, start)


def snapshot(port):
    with connect(port) as sock, sock.makefile("rb") as stream:
        sock.sendall(bytes(8))
        while True:
            tag, head, _, key, value = HEADER.unpack(stream.read(HEADER.size))
            if tag == 3:
                return head
            if tag != 1 or len(stream.read(key + value)) != key + value:
                raise RuntimeError("invalid snapshot")


def reconnect():
    batch = b"".join(map(put, range(BATCH)))
    with broker() as (writer, port), ThreadPoolExecutor() as pool:
        for i in range(0, 8192, BATCH):
            publish(writer, b"".join(map(put, range(i, i + BATCH))))
        for attempt in range(2):
            start = perf_counter_ns()
            join = pool.submit(snapshot, port)
            samples = []
            while not join.done() or not samples:
                samples.append(publish(writer, batch))
            report(f"join {attempt+1}, Ready({join.result()})", samples, start)


if __name__ == "__main__":
    fanout(0)
    fanout(4)
    reconnect()
