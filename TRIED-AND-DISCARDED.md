# Tried and discarded

- Packing the payload arena: one put could stall the writer for 78–83 ms with 500,000 keys and 1 KiB values.
- Full payloads in the replay ring: duplicated live data and shortened retention for large values.
- In-stream resync with a second subscriber map: needed space for two complete views.
- Lockstep outbound workers: one slow group could stall the writer.
- Level-triggered epoll: slower than poll in the active broadcast tests.
- Edge-triggered epoll: lower idle CPU, but more bookkeeping and no consistent win during broadcasts.
- Subscriber-specific insertion order: saved about 11 ns per random replacement at the cost of a separate update path.
