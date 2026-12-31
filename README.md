# mqtt

An MQTT 3.1.1 and MQTT 5 client and bounded embedded broker for Toit.
Requires Toit v2.0.1-pre.123 or newer, for `defer`. This is a breaking API redesign;
see [migration](docs/migration.md).

## Client

```toit
import mqtt

main:
  client := mqtt.Client --host="localhost"
      --options=(mqtt.SessionOptions --client-id="sensor" --clean-session)
  client.start
  defer: client.close
  with-timeout --ms=30_000:
    client.wait-connected
    delivery := client.publish "sensor/temperature" "21.5"
    delivery.wait
```

`publish`, `subscribe`, and `unsubscribe` return receipts. Admission is bounded by
operation count and bytes. A publish with QoS 1 or 2 completes when the
broker has acknowledged it completely; QoS 0 completes after writing. A subscription returns its granted QoS or throws on rejection.
Payloads are copied when admitted. An accepted operation with QoS 1 or 2 remains
pending across reconnection, including an uncertain write. A message with QoS 1 may be
delivered more than once. One with QoS 2 isn't, as long as the broker keeps the session. Timing out on `receipt.wait` does not cancel delivery.

`start` runs the protocol owner in the background. `wait-closed` observes the
client's lifetime: normal close returns, terminal failure throws its stored cause. `close` also waits
until everything is cleaned up, but never throws, so that it can be used in a `defer`.
All pending operations observe terminal failure too. `receive` drains complete
accepted messages, then returns null for normal closure or throws on failure.
It is safe to publish while processing an incoming message; application handlers
never run on the protocol reader. But don't wait for the receipt of a QoS 1 publish
or of a subscription in the task that receives; see below. Keep a foreground task
receiving, waiting on receipts, or waiting on the lifetime while the client is needed.

If the application is slower than the broker, then no message is dropped. When the
inbox is full, the client stops reading from the connection, and the broker has to
keep the remaining messages. A QoS 1 message is acknowledged once it is in the inbox.
While the client isn't reading, it also doesn't see acknowledgments that are behind
the unread messages. A task that waits for such an acknowledgment instead of calling
`receive` is stuck. Wait in a different task, or don't wait. If the application takes
no message from a full inbox for a whole keep-alive interval, then the client connects
again. If that doesn't help either, then it fails with a `CapacityError`.

By default, a packet has at most 8 KB. The pending operations and the inbox are limited
to 8 KB each. This leaves enough memory for TLS on an ESP32. `--max-packet-size` increases
all three; `--max-pending-bytes`, `--max-incoming-bytes`, and `--max-incoming` set the
limits of the queues. The client skips messages that are larger than a limit, and counts them in
`dropped-messages`. With MQTT 5, the broker already does that for the packet size.

The client and the broker log to the default logger. Use `--logger` for a different one. They never
log passwords or messages. `connection-state` and `last-connection-error` expose recovery diagnostics without
consuming failures or running callbacks. Transient connection failures retry with capped exponential delays. A stable
connection resets the delay history. Protocol errors and authentication refusal
are terminal; a broker's SERVER_UNAVAILABLE response can retry. Configure
`RetryPolicy --attempts=0` to disable retries. `wait-connected` waits for an online
connection but cannot promise the socket will remain alive afterwards.

The owner restores desired subscriptions when the broker loses its session and
replays pending messages with QoS 1 and 2. If the broker rejects a restored subscription, then the
client fails. Keepalive zero disables pings; otherwise the client
connects again if it receives nothing at all, not even PINGRESP, for an interval after a ping. There is no implicit PUBACK delivery deadline:
applications can bound receipt waits and explicitly close if their delivery policy
requires abandoning the client. `close` is a bounded graceful shutdown;
`close --force` aborts the attempt. Both wake blocked admission calls. Neither
promises to flush all unacknowledged messages before closing.

For TLS use `Client.tls --host`, supplying root certificates and,
when needed, a server name or client certificate. To change the limits of the client, use the
constructor with a `--connector`, for example a `TcpConnector --host --secure`. A custom `Connector` returns a
fresh `Link` on every attempt. Links never reopen and must unblock I/O on close.

## MQTT 5

The `mqtt.v5` library has the same classes for MQTT 5. To switch, change the import:

```toit
import mqtt.v5 as mqtt

main:
  client := mqtt.Client --host="localhost"
      --options=(mqtt.SessionOptions --client-id="sensor" --clean-session
          --session-expiry=(Duration --m=10))
  client.start
  defer: client.close
  properties := mqtt.Properties --content-type="text/plain" --expiry=(Duration --m=1)
  (client.publish "sensor/temperature" "21.5" --properties=properties).wait
```

Programs that only import `mqtt` don't contain any code for MQTT 5. A test checks that.

In addition to MQTT 3.1.1, the client supports:

- `Properties` of messages and wills: content type, expiry, response topic, correlation
  data, user properties, and whether the payload is text.
- Reasons for failures. Rejected operations and connections have a `ReasonError` with a
  `ReasonCode`. The client connects again if the reason is temporary. It doesn't if
  another client took over its session.
- `--session-expiry`. A client with a clean session and an expiry starts with a new session,
  but keeps it when it has to reconnect.
- The subscription options `--no-receive-own`, `--retain-as-published`,
  `--retain-handling`, and `--id`.
- Flow control in both directions, and packet size limits. An operation that the broker
  doesn't support fails, without closing the connection.
- Shared subscriptions. Clients that subscribe to `$share/<group>/<filter>` together receive
  each message once.
- `--max-topic-aliases`. The client and the broker then replace repeated topics with a number.
  Both have to keep these topics in memory, so the default is zero.
- An `Authenticator`, for methods that need more than a username and a password. It can
  exchange messages with the broker, also while the client is connected; see
  `reauthenticate`.

## Embedded broker

```toit
import net
import mqtt
import mqtt.broker as server

main:
  network := net.open
  defer: network.close
  broker := server.Broker (mqtt.TcpListener (network.tcp-listen 1883))
      --limits=(server.BrokerLimits --connections=4 --payload-bytes=32_768)
  broker.start
  defer: broker.close
  broker.wait-closed
```

The broker bounds connections, persistent sessions, subscriptions, queues, retained
messages, wills, and payload bytes. It disconnects an MQTT 3.1.1 publisher without PUBACK when
it cannot accept its message. It supports an optional authentication predicate,
per-connection handshake/write/idle timeouts, and session expiry. Invalid and slow
clients are isolated. With an authentication predicate, a session belongs to the username that created it. Storage failure terminates the broker lifetime. `stats`
reports resource usage, client failures, and wills and messages dropped because capacity was
exhausted. Messages with QoS 1 and 2 are only dropped for subscribers that are offline or stuck.

The broker in `mqtt.v5-broker` accepts MQTT 5 and MQTT 3.1.1 clients at the same time, and
they can exchange messages. It has the same constructor. The one in `mqtt.broker` only
accepts MQTT 3.1.1, and is smaller. The properties of messages use the budget for payloads.

The broker for MQTT 5 also supports shared subscriptions, topic aliases
(`--max-topic-aliases`), and authentication exchanges. `--authentication` is a map from the
name of a method to a lambda that creates an `Authentication` object for each exchange. It
doesn't come with any methods.

See [storage and memory budgets](docs/storage.md) for the RAM cache and file spill
store, including the filesystem interface for SD storage. Payload spill survives
network disconnects during a running broker; MQTT session recovery after power
loss is not implemented. Hardware-specific SD setup and ESP32 memory measurement
remain application integration work.

## Development

[Ownership](docs/ownership.md) explains the architecture and failure boundaries.
[Tests](tests/README.md) explains the short, scripted protocol scenarios.

Run `make test`. The deterministic tests need no broker. If `mosquitto`,
`mosquitto_pub`, and `mosquitto_sub` are installed, CMake also enables an
interoperability test. Disable it with `cmake -B build -DWITH_MOSQUITTO=OFF`.
