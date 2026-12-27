# Tests

The tests use small protocol conversations instead of a callback-heavy broker
interception framework. `support/peer.toit` is a duplex byte pipe and a peer that
can send or receive one packet. A test chooses the response explicitly:

```toit
receipt := client.publish "sensor" #[1]
packet := peer.receive as PublishPacket
expect-not receipt.is-complete
peer.send (PubAckPacket --packet-id=packet.packet-id)
receipt.wait
```

Each named function describes a behavior. Files group behaviors by boundary:

- `wire-test`: fragmentation, truncation, invalid headers, byte limits, topics.
- `lifetime-test`: persistent completion, concurrent observers, fake timestamps.
- `client-test`: delivery, reconnection, session restoration, shutdown, rejection.
- `client-failures-test`: ACK during writes, uncertain writes, backoff cancellation,
  exhaustion, authentication, delayed acknowledgments, missing PINGRESP.
- `backpressure-test`: large messages, slow, stuck, canceled, and several consumers, bounded inboxes,
  closing and losing the connection while the reader is paused, default limits.
- `broker-test`: offline capacity, retained ownership, malformed clients, expiry,
  wills, connection/subscription limits, connection replacement.
- `file-store-test`: real files, cache eviction, corruption, failed writes, quotas,
  and background storage failure terminating the broker lifetime.
- `retry-out-of-memory-test`: trying again while the heap is full.
- `qos-2-test`: both directions of the handshake, interrupted after each step.
- `log-test`: what the client and the broker log, and that nobody can forge a line.
- `wire-v5-test`, `client-v5-test`, `broker-v5-test`: the same boundaries for MQTT 5. The
  expected bytes in `wire-v5-test` are written by hand, following the specification.
- `tree-shaking.toit`: programs for MQTT 3.1.1 don't contain code for MQTT 5.
- `out-of-memory.toit`: the broker recovers after the heap was full. It must be started
  manually, since it needs an SDK where tasks can end without memory.
- `interop.toit`: the clients against Mosquitto and Mosquitto clients against the brokers.

Pure keepalive tests advance timestamps. One client test exercises the real ping
deadline through the scheduler; it waits for packets/results and does not sleep. The
backpressure tests need slow consumers, and sleep for that. `broker-v5-test` waits for
expiry times, which are at least a second.
Protocol scenarios use bounded outer deadlines as deadlock guards. No test depends
on counting arbitrary scheduler yields to infer that a broker is idle.

Run `make test`, or `toit run tests/client-test.toit` for a focused scenario group.
Mosquitto tests are registered only when the broker and both CLI tools exist.
Host tests do not measure an ESP32 heap or validate an SD card driver.
