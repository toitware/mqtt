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
while the reader is paused, then the consumer is stalled. The owner closes the connection,
and waits until the inbox is empty before it connects again. With less room, the next
connection could get stuck immediately. The number of retries isn't touched, since the
connection was fine. A consumer that never continues costs nothing but its full queues.

The consumer might be waiting for an acknowledgement behind the unread messages. So all
receipts are interrupted as long as the client is stalled: `wait` throws, but the operation
stays pending and is replayed on the next connection. Admission throws instead of blocking.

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
