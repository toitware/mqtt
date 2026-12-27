# Migrating to the owned client

The three old clients are replaced by `mqtt.Client`. The minimum SDK is now
v2.0.1-pre.123, the first version with `defer`.

| Previous API | New API |
| --- | --- |
| `SimpleClient`, routing `Client`, `FullClient` | `Client --host --options`, or `Client --connector --options` |
| Already-open/reconnecting `Transport` | `Connector.open` creates a fresh owned `Link` |
| `TcpTransport --host` | `Client --host`, or `TcpConnector --host` |
| `TcpTransport.tls` | `Client.tls`, or `TcpConnector --secure` |
| `start --client-id` or `connect` plus `handle` | Construct `SessionOptions`, then `start` |
| `publish` success had different meanings | Receipt: QoS 1 and 2 acknowledged by the broker; QoS 0 completed write |
| `subscribe topic callback` | `(subscribe filter).wait`, then `receive` in application code |
| `on-error` | Persistent `wait-closed` result, failed receipts, and throwing `receive` |
| `ReconnectionStrategy` and connection callbacks | `RetryPolicy` decides a delay for a classified failure |
| `max-inflight` | `SessionOptions --max-pending`, plus client byte limits |
| Streamed packet payload in a handler | Complete bounded `Message` owned by the receiver |
| Client persistence hooks | Bounded in-memory pending operations for one client lifetime |
| Unbounded test broker | `mqtt.broker.Broker` with `BrokerLimits` and `PayloadStore` |

The old client persistence interface is deliberately removed. Neither client nor
broker currently recovers MQTT session metadata across process restart. QoS 1
reconnection within a client lifetime is supported; broker payload spill is a
separate storage concern. Applications requiring reboot durability must keep their
own application outbox until a receipt succeeds.

Process received messages in an application task. Route using your application's
logic or `mqtt.topics.matches`; overlapping subscriptions can produce duplicates
with some external brokers, so application logic should tolerate QoS 1 duplicates.
Incoming QoS 1 messages are acknowledged after the client accepts the complete
message into its bounded inbox, before the application processes it. This is not
an application-processing acknowledgement. If the inbox is full, the client stops
reading from the connection, and doesn't acknowledge further messages, until the
application receives one. Don't wait for the receipt of a QoS 1 publish or of a
subscription in the task that receives, since the acknowledgement can be behind
messages that only this task can take.

A packet can have at most 8 KB by default. Use `--max-packet-size` for larger ones.

To use MQTT 5, import `mqtt.v5` instead of `mqtt`, and `mqtt.v5-broker` instead of
`mqtt.broker`. The same program then works as before: without a `--session-expiry`, a
session is kept forever, or ends with the connection if it is clean.

A terminal error is persistent. Multiple callers can observe the same error object;
no caller consumes it. Cleanup and waiter completion never depend on a user error
callback. A callback you invoke while consuming `receive` is your task's exception;
use `defer` to close the client when that task ends.
