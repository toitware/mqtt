# Broker storage and memory budgets

The broker owns routing metadata. `PayloadStore` owns payload bytes, identified by
integer keys. One payload can have several references: retained data, queued
subscriber deliveries, and an owner's will. The broker releases the key only when
the last reference is gone. It checks every recipient's capacity before admitting
a publish and acknowledges QoS 1 only after admission succeeds.

`BrokerLimits` bounds active connections (and one more that waits for its CONNECT packet), persistent sessions, filters and filter
bytes per session, deliveries per session, total deliveries, retained topics,
stored payload bytes, encoded packet bytes, topic bytes, and client ID bytes.
The properties of MQTT 5 messages are stored in front of the payload, and count as part of it.
Messages with a zero-length payload still use a delivery slot of each receiver. A retained one removes the
retained message of its topic. There is no
unbounded offline queue. At capacity, subscriptions receive a failed SUBACK, new
connections and sessions are refused, or a publisher is disconnected without PUBACK. Clients that use
MQTT 5 stay connected, and get a PUBACK or PUBREC with an error instead. A publisher can
then send the message again, when the subscribers have taken some of theirs. Wills that
cannot be routed within capacity increment `stats["dropped-wills"]`. A message that a
full subscriber would get with QoS 0 is dropped for this subscriber, and increments
`stats["dropped-messages"]`. So do messages that are larger than the packets that an MQTT 5
client accepts.

Publishers don't wait for blocked subscribers. These are clients that are offline, or that haven't taken
or acknowledged any message for `--write-timeout`. If the queue of a blocked subscriber is full, then it
misses new messages, also those with QoS 1 and 2. If there is no more room for the
messages of all sessions together, then the blocked session with the most messages loses its
newest ones. `stats["dropped-messages"]` counts all of these. Increase `--queued-per-session`, `--deliveries`, and
`--payload-bytes` if clients have to get everything after being offline for a longer time.

A full session table keeps new clients away until a session expires. If
you don't trust all clients, use authentication, and a short `--session-expiry`.

A packet can subscribe to at most 64 filters, even if a session can have more, and only the first 64 user properties of a
packet are used. They need more memory than their encoding.

These are logical budgets, not a claim that the process fits in exactly
`payload-bytes`. RAM also includes bounded maps/strings, TCP/TLS buffers, one
packet being read and written per active connection, and temporary codec copies.
Start with the default four connections, 4 KiB packets, and 32 KiB payload store;
measure the complete application on the target ESP32 and lower the limits as needed.
In the broker for MQTT 3.1.1, disconnected sessions expire on the next connection or when
`expire-sessions` is called. The broker for MQTT 5 has a timer. A full table never silently evicts unexpired sessions.

For SD-backed storage, implement the four methods of `PayloadFiles` using the
chosen filesystem, scoped to a fresh directory owned by the broker. Construct:

```toit
files := FilePayloadStore sd-files
store := CachedPayloadStore files --ram-bytes=4096
broker := Broker listener --store=store
    --limits=(BrokerLimits --payload-bytes=1_048_576)
```

`FilePayloadStore` writes a temporary file and renames it after the write completes.
It retains only size and SHA-256 metadata in RAM. Reads are bounded by the recorded
size and checked against the hash. The optional cache keeps recently used bytes
within `ram-bytes`; evicting cache entries leaves their authoritative files intact.
With `ram-bytes=0`, payloads are loaded only when needed. The broker serializes
storage access; adapters must not call back into MQTT.

If an operation of the storage fails because there isn't enough memory, then only the
client that caused it is disconnected. The exception is removing a payload: the broker tries that again for a few
seconds, and then stops. Any other storage failure terminates the broker lifetime and wakes its waiters, because
continuing with uncertain payload ownership could silently lose acknowledged data.
The real-filesystem tests cover eviction/readback, failed rename, corruption,
quota enforcement, and cleanup. No particular SD hardware/filesystem is required
by the MQTT package.

This is a spill store for one running broker. It does not persist subscriptions,
packet IDs, session metadata, or delivery transactions across power loss. Give each
broker lifetime an empty directory; after a crash the application may reclaim its
old directory. Surviving reboot would require a journal for metadata and a defined
filesystem flush/durability contract, in addition to these payload files.
