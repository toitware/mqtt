// Copyright (C) 2026 Toit contributors.
// Use of this source code is governed by a Zero-Clause BSD license that can
// be found in the tests/LICENSE file.

import expect show *
import log as logging  // The target has a method with the name "log".
import mqtt
import mqtt.broker show Broker
import mqtt.link show Link
import mqtt.packets show *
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

main:
  with-timeout --ms=5_000:
    client-and-broker
    clients-can-not-forge-lines
    broken-log
    close-while-logging
