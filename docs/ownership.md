# Ownership and failure boundaries

```mermaid
flowchart TD
  App[Application tasks] -->|bounded admission| Inbox[ClientState monitor]
  Inbox --> Owner[Client lifetime owner]
  Owner --> Session[Pending IDs and desired subscriptions]
  Owner --> Connection[One connection attempt]
  Reader[Reader task] -->|complete packet or failure plus generation| Inbox
  Connection --> Reader
  Owner -->|complete or fail| Receipts[Operation receipts]
  Owner -->|accept complete message then ACK| Delivery[Bounded application inbox]
  Delivery -.->|no room: stop reading| Reader
  App -->|receive| Delivery
```

The client owner alone opens connections, decides retries, allocates protocol IDs,
records pending operations, and processes acknowledgements. The reader reports
complete packets or errors tagged with its connection generation. It never retries
or invokes application code. Old-generation events cannot affect a new attempt.
The writer has an I/O deadline. Keepalive is a timestamp state object, driven by the
owner's event-loop deadline, with no separate pinger task.

`ClientState_` serializes bounded admission and notification. It does not perform
I/O. Each accepted operation remains charged until completion, across reconnects.
Payload copying happens after admission capacity is obtained. Pending QoS 1 state
and its packet ID exist before the first write, so ACK timing cannot lose a receipt.
The outgoing operation limit also reserves metadata for subscriptions and QoS 0.
Restored subscriptions are separately bounded by the subscription limit.

The reader charges a message to the application inbox before it hands the message to
the owner. If there is no room, it waits, and TCP slows the broker down. So there is
only one budget for incoming messages, plus the one message that the reader holds. The
owner never waits for the application: it moves the message into the inbox, and only
then writes the PUBACK. Other packets don't need room in the inbox. Closing and losing
the connection wake the reader. Its message is dropped without an acknowledgement, like
all packets of the old connection that weren't handled yet, and the broker sends it again.

A paused reader can't see a PINGRESP. Therefore any packet counts as a sign of life, and
so does the application taking a message. If neither happens for a keep-alive interval
while the reader is paused, then the consumer is stuck. The first time, this is a
connection failure like a missing PINGRESP. If the application hasn't taken a message by
the time that a later connection is stuck as well, then the failure is terminal. That
wakes a consumer that waits for an acknowledgement behind the unread messages.

A connection failure is an event; an operation failure is a result. Retriable
connection failures preserve accepted QoS 1 work. Invalid arguments fail the
caller, rejected subscriptions fail their receipt, and terminal lifecycle failure
completes every remaining receipt with the stored cause. A receipt wait timeout
does not imply non-delivery or cancel the operation. QoS 0 writes fail with uncertain
delivery when the transport breaks; they are not replayed.

The public `Receipt` interface is read-only. Its writable `Completion_` monitor
uses a public monitor method so updates wake existing waiters; private helper
methods do not provide that notification boundary in Toit. Late observers and
multiple observers see the same persistent result.

All blocking state predicates include terminal or closing state. Normal close
requests DISCONNECT when online; force-close cancels the attempt. Attempt cleanup
runs in a critical section, cancels the reader, closes its own link, and completes
lifetime observers. No user callback runs in cleanup. Incoming accepted messages
remain drainable after shutdown, within their configured budget.

The broker has a different natural owner: `BrokerState_` owns all routing metadata
and payload references. Its monitor serializes admission and storage, but never
reads or writes sockets. Each connection has a reader and writer. A generation
prevents a replaced connection from changing its successor's session. References
are registered before network writes; PUBACK releases ownership. A reconnect
replays the same IDs with DUP. The first packet on a connection is always CONNACK.

Storage must not reenter the broker. Filesystem latency can delay state operations;
choose an adapter with bounded/cancelable I/O for the target. Broker state is not a
power-loss journal. See [storage](storage.md) for the memory envelope and failure
policy at each resource limit.

## QoS 2

Both ends of a QoS 2 handshake survive a reconnect. The sender's state is the packet it
would send again: the PUBLISH, or after a PUBREC the PUBREL. The client keeps the PUBLISH until
the PUBCOMP, because a broker that lost the session might have lost the message as well. The
client then sends it again, and prefers a duplicate to a lost message. The receiver remembers the
identifiers of messages until their PUBREL, and answers a message with a known identifier
without delivering it again. An identifier is added together with delivering the message, and
both are undone if there isn't enough memory. The client and the broker limit how many
identifiers they remember. The broker releases a payload after the PUBREC.

None of this survives a restart of the program.

There is one more limit. If the broker loses its session, and the connection breaks between the next CONNECT and its
CONNACK, then the broker has a new session, and says so on the connection after that. The client can't know whether it
is the old one. It subscribes again, which does no harm. But it assumes that the state of QoS 2 is still valid, since
the opposite could deliver messages twice in the much more frequent case that nothing was lost. So a message whose
handshake was in progress can be lost.

## Libraries

Libraries whose name ends with an underscore, like `wire_`, are internal, and can change at any
time. Programs only need `mqtt`, `mqtt.v5`, `mqtt.broker`, `mqtt.v5-broker`,
`mqtt.file-payload-store`, and `mqtt.topics`.

## Protocol versions

Everything above is the same for MQTT 3.1.1 and MQTT 5. Packets are plain data. A `Wire`
knows how one version encodes them; `WireV5` only overrides what is different. The client
and the broker have a few methods for decisions that depend on the version, like
`accept-connack_` and `refusal_`. `v5.Client` and `v5-broker.Broker` override them. The
state monitors don't know the version.

Two rules keep the code for MQTT 5 out of programs that don't need it:

- The `properties` of a packet are null for MQTT 3.1.1, and never null in a packet that was
  read from an MQTT 5 connection. The shared code may call methods on them, but must not
  create a `Properties` object. The compiler then drops the whole class.
- The shared code must not use `reason.toit`, `wire_v5_.toit`, or the MQTT 5 libraries.

Some state of the broker only exists for MQTT 5, like the groups in `SharedSubscriptions`.
The `BrokerState_` has a field for it, which is null in a broker for MQTT 3.1.1.

`tests/tree-shaking.toit` compiles MQTT 3.1.1 programs, and fails if they contain a method
of these files.

Messages with QoS 1 and 2 wait in the queue, in order, while the broker doesn't accept more of
them (its receive maximum). Subscriptions, for example, can overtake them. After a reconnect,
the owner sends the pending operations again under the same limit.

Topic aliases belong to one connection, and only the codec knows them. Everybody else sees
packets with complete topics. In the client only the owner encodes messages, and in the broker
only the writer of the connection. So the messages are written in the order in which the
codec assigned the aliases.

A message for a shared subscription belongs to the session that was chosen for it. If this
session ends before the client has acknowledged the message, then another session of the
group gets it. The exception are messages with QoS 2 that were already sent, since the client
might have handled them.
