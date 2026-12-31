// Copyright (C) 2026 Toit contributors.
// Use of this source code is governed by a Zero-Clause BSD license that can
// be found in the tests/LICENSE file.

import expect show *
import log as logging  // The target has a method with the name "log".
import mqtt
import mqtt.broker show Broker BrokerLimits
import mqtt.link show Link
import mqtt.packets show *
import mqtt.payload-store show MemoryPayloadStore StorageError
import mqtt.topic-qos show TopicQos
import mqtt.v5 as v5
import mqtt.wire-v5_ show WireV5
import .support.peer

/** Collects the lines of the log. */
class Lines implements logging.Target:
  lines/List := []
  log level/int message/string names/List? keys/List? values/List? -> none:
    tags := []
    if keys: keys.size.repeat: tags.add "$keys[it]=$values[it]"
    lines.add "$(names.join "."): $message $(tags.join " ")"

  logger -> logging.Logger: return logging.Logger logging.DEBUG-LEVEL this

  wait-for text/string -> string:
    while true:
      lines.do: if it.contains text: return it
      sleep --ms=1

/** The other side of a $MemoryListener. */
class ListenerConnector implements mqtt.Connector:
  listener/MemoryListener
  constructor .listener:
  open -> Link:
    peer := Peer
    listener.add peer.client-link
    return peer.link

client-and-broker:
  lines := Lines
  listener := MemoryListener
  broker := Broker listener --logger=lines.logger --authenticate=:: it.password == "secret"
  broker.start
  ["secret", "wrong"].do: | password/string |
    client := mqtt.Client --connector=(ListenerConnector listener) --logger=lines.logger
        --options=(mqtt.SessionOptions --client-id="x-$password" --username="u" --password=password)
    client.start
    if password == "secret": (client.publish "topic" "payload").wait
    else: catch: client.wait-closed
    client.close
  broker.close
  lines.wait-for "mqtt: connected"
  lines.wait-for "mqtt.broker: client connected client=x-secret"
  lines.wait-for "mqtt.broker: client not authorized client=x-wrong"
  lines.wait-for "mqtt: client failed error=CONNECTION_REFUSED"
  expect-not (lines.lines.any: it.contains "payload")
  expect-not (lines.lines.any: it.contains "=secret")

clients-can-not-forge-lines:
  lines := Lines
  listener := MemoryListener
  broker := Broker listener --logger=lines.logger
  broker.start
  peer := Peer
  listener.add peer.client-link
  peer.send
      ConnectPacket "x\nforged" --clean-session --username=null --password=null
          --keep-alive=Duration.ZERO
          --last-will=null
  expect peer.receive is ConnAckPacket
  peer.send-bytes #[0xc1, 0]
  lines.wait-for "client failed client=(not printable) error=PROTOCOL_ERROR"
  expect-not (lines.lines.any: it.contains "forged")
  broker.close

/** A log that doesn't work must not end the client. */
class BrokenTarget implements logging.Target:
  log level/int message/string names/List? keys/List? values/List? -> none: throw "BROKEN"

broken-log:
  listener := MemoryListener
  logger := logging.Logger logging.DEBUG-LEVEL BrokenTarget
  broker := Broker listener --logger=logger
  broker.start
  client := mqtt.Client --connector=(ListenerConnector listener) --logger=logger
      --options=(mqtt.SessionOptions --client-id="x")
  client.start
  (client.publish "a" "b").wait
  client.close
  client.wait-closed
  broker.close
  broker.wait-closed

/** A log that is slow. The application can close the client in the meantime. */
class SlowTarget implements logging.Target:
  log level/int message/string names/List? keys/List? values/List? -> none:
    if level >= logging.WARN-LEVEL: sleep --ms=50

close-while-logging:
  peer := Peer
  connector := ScriptConnector
  connector.links.add peer.client-link
  client := mqtt.Client --connector=connector
      --options=(mqtt.SessionOptions --client-id="x" --clean-session)
      --logger=(logging.Logger logging.DEBUG-LEVEL SlowTarget)
  client.start
  peer.accept
  client.wait-connected
  peer.close
  sleep --ms=20
  with-timeout --ms=1_000: client.close
  client.wait-closed
  expect-equals 1 connector.attempts

class BrokenStore extends MemoryPayloadStore:
  put key/int bytes/ByteArray -> none: throw "DISK_FULL"

/** Closes the broker when it reports its failure. */
class ClosingTarget implements logging.Target:
  broker/Broker? := null
  is-closed/bool := false
  log level/int message/string names/List? keys/List? values/List? -> none:
    if message != "broker failed": return
    broker.close
    is-closed = true

close-while-the-broker-fails:
  target := ClosingTarget
  listener := MemoryListener
  broker := Broker listener --store=BrokenStore --logger=(logging.Logger logging.DEBUG-LEVEL target)
  target.broker = broker
  broker.start
  client := mqtt.Client --connector=(ListenerConnector listener)
      --options=(mqtt.SessionOptions --client-id="x")
  client.start
  client.publish "a" "b" --retain
  with-timeout --ms=1_000:
    catch: broker.wait-closed
    while not target.is-closed: sleep --ms=1
  client.close --force

/** Closes the client when the connection ends. */
class ClosingLink implements Link:
  link/Link
  on-end/Lambda
  constructor .link .on-end:
  read -> ByteArray?:
    result := link.read
    if not result: on-end.call
    return result
  write bytes/ByteArray -> int: return link.write bytes
  close -> none: link.close

close-by-the-reader:
  peer := Peer
  client/mqtt.Client? := null
  connector := ScriptConnector
  connector.links.add (ClosingLink peer.client-link (:: client.close))
  client = mqtt.Client --connector=connector
      --options=(mqtt.SessionOptions --client-id="x" --clean-session)
  client.start
  peer.accept
  client.wait-connected
  peer.close
  with-timeout --ms=1_000: client.wait-closed

broker-can-not-forge-lines:
  lines := Lines
  peer := Peer --wire=(WireV5 --max-packet-size=1024)
  connector := ScriptConnector
  connector.links.add peer.client-link
  client := v5.Client --connector=connector --options=(v5.SessionOptions --client-id="c")
      --logger=lines.logger
  client.start
  peer.receive
  peer.send
      ConnAckPacket --return-code=v5.ReasonCode.NOT-AUTHORIZED
          --properties=(v5.Properties.from-map {v5.Properties.REASON-STRING: "no\nforged"})
  failure := catch: client.wait-closed
  expect-equals "no\nforged" (failure as v5.ReasonError).message
  lines.wait-for "client failed"
  expect-not (lines.lines.any: it.contains "forged")

/** A store that fails after some time. */
class SlowBrokenStore extends MemoryPayloadStore:
  put key/int payload/ByteArray -> none:
    sleep --ms=50
    throw "DISK_ERROR"

// The broker must stop, even if the client whose message couldn't be stored has a newer connection.
storage-failure-during-takeover:
  lines := Lines
  listener := MemoryListener
  broker := Broker listener --logger=lines.logger --store=SlowBrokenStore
  broker.start
  2.repeat: | connection/int |
    peer := Peer
    listener.add peer.client-link
    peer.send
        ConnectPacket "same" --clean-session=false --username=null --password=null
            --keep-alive=Duration.ZERO
            --last-will=null
    if connection == 0:
      expect peer.receive is ConnAckPacket
      peer.send (SubscribePacket [TopicQos "a"] --packet-id=1)
      expect peer.receive is SubAckPacket
      peer.send (PublishPacket "a" #[1] --qos=1 --retain=false --packet-id=2)
      sleep --ms=10
  expect (catch: with-timeout --ms=2_000: broker.wait-closed) is StorageError

/** A link that can't write anymore after some packets. Closing it ends the reader normally. */
class StuckLink implements Link:
  link/Link
  remaining/int := 2
  constructor .link:
  read -> ByteArray?: return link.read
  write bytes/ByteArray -> int:
    if remaining == 0: sleep --ms=10_000
    remaining--
    return link.write bytes
  close -> none: link.close

writer-failure-is-reported:
  lines := Lines
  listener := MemoryListener
  broker := Broker listener --logger=lines.logger
      --limits=(BrokerLimits --write-timeout=(Duration --ms=50))
  broker.start
  peer := Peer
  listener.add (StuckLink peer.client-link)
  peer.send
      ConnectPacket "stuck" --clean-session --username=null --password=null
          --keep-alive=Duration.ZERO
          --last-will=null
  expect peer.receive is ConnAckPacket
  peer.send (SubscribePacket [TopicQos "a"] --packet-id=1)
  expect peer.receive is SubAckPacket
  broker.publish "a" #[1]
  lines.wait-for "client failed client=stuck error=WRITE_FAILED"
  broker.close

/** A log that is slow, and notes the state of the client when it's called. */
class StateTarget implements logging.Target:
  client/mqtt.Client? := null
  states/List := []
  log level/int message/string names/List? keys/List? values/List? -> none:
    if message != "not connected": return
    states.add client.connection-state
    sleep --ms=20
    states.add client.connection-state

state-while-logging:
  target := StateTarget
  peer := Peer
  connector := ScriptConnector
  connector.links.add peer.client-link
  client := mqtt.Client --connector=connector --options=(mqtt.SessionOptions --client-id="c")
      --logger=(logging.Logger logging.DEBUG-LEVEL target)
  target.client = client
  client.start
  peer.accept
  client.wait-connected
  peer.close
  while target.states.size < 2: sleep --ms=1
  expect-equals ["reconnecting", "reconnecting"] target.states
  // The connection was closed before that.
  expect peer.client-link.outgoing.closed
  client.close

main:
  with-timeout --ms=5_000:
    client-and-broker
    clients-can-not-forge-lines
    state-while-logging
    broker-can-not-forge-lines
    storage-failure-during-takeover
    writer-failure-is-reported
    broken-log
    close-while-logging
    close-while-the-broker-fails
    close-by-the-reader
