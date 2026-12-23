# Hermes

- Protect acknowledged data first. Only replacement, deletion or expiry may remove a live value. Never silently evict or reset the topic to recover from an error.
- Aim for zero panics in the library and the running broker. Handle bad input, capacity limits and I/O failures explicitly. Isolate client failures from the writer.
- Check fallible conditions before changing state. Keep the log and live stream consistent. A rejected mutation must change neither.
- Review indexing, slicing, arithmetic, `unwrap` and `expect`. Where a check is redundant, make the invariant clear and test its boundaries. Never hide an error to avoid a panic.
- Choose the simplest design that preserves correctness.
- Keep `hermes-core` strictly `#![no_std]` with no `alloc` crate. Use `core::alloc::Allocator` for payloads. Confine unsafe code in the core to the [block owner](hermes-core/src/log/allocated.rs) and document each safety invariant.
- Keep the log independent of the wire format, ring and fanout. Keep implementation details crate-private.
- Prefer zero external dependencies, especially in storage and protocol code. Allow a direct external crate only if it depends solely on Rust-provided libraries. Workspace crates do not count toward this depth limit.
- The high-level Rust client is exempt from the dependency depth limit. Choose reasonable dependencies for concrete needs, explain their use and enable only the features needed. Keep them out of the core and shared protocol.
- Check normal and build dependencies across targets with `cargo tree --workspace --edges normal,build --target all`. In the core and protocol, dependencies must also work with `core` alone.
- Use bounded, caller-owned storage. Keep stack use independent of input and log size.
- Make resource limits configurable at startup. Keep defaults and parsing in the host. Derive key capacity from slots. Enforce the caller’s live byte limit and handle earlier allocation failure. Reject inconsistent limits before accepting writes.
- Keep the library free of I/O and clock reads. Pass time and bytes explicitly.
- Keep optional persistence possible in the host. Preserve consistent snapshots, absolute deadlines and ordered mutations. Keep RAM acceptance distinct from durable commit. See [Optional persistence](PLAN.md#optional-persistence).
- Keep sockets, scheduling, allocator selection and native allocator bindings in the host. Tests, examples and benchmarks may use `std`.
- Check changes against [SPEC.md](SPEC.md). Test failure paths and capacity limits.
- Require a concrete correctness need or a measured benefit before adding state, abstractions or fast paths.
