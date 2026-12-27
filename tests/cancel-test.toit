// Copyright (C) 2026 Toit contributors.
// Use of this source code is governed by a Zero-Clause BSD license that can
// be found in the tests/LICENSE file.

import expect show *
import monitor
import mqtt
import mqtt.broker show Broker
import mqtt.link show Link
import mqtt.packets show *
import mqtt.v5 as v5
import .support.peer

client-closes-in-canceled-task:
  peer := Peer
  connector := ScriptConnector
  connector.links.add peer.client-link
  client := mqtt.Client --connector=connector
      --options=(mqtt.SessionOptions --client-id="test" --keep-alive=Duration.ZERO)
  application := task::
    client.start
    try:
      client.wait-connected
      client.receive  // Blocks until the task is canceled.
    finally:
      client.close --force
  peer.accept
  client.wait-connected
  application.cancel
  with-timeout --ms=1_000: client.wait-closed
  expect-null peer.receive
  expect-equals "closed" client.connection-state

client-closes-gracefully-in-canceled-task:
  peer := Peer
  connector := ScriptConnector
  connector.links.add peer.client-link
  client := mqtt.Client --connector=connector
      --options=(mqtt.SessionOptions --client-id="test" --keep-alive=Duration.ZERO)
  application := task::
    client.start
    try:
      client.receive
    finally:
      client.close
  peer.accept
  client.wait-connected
  application.cancel
  with-timeout --ms=1_000: client.wait-closed
  expect peer.receive is DisconnectPacket

broker-closes-in-canceled-task:
  listener := MemoryListener
  broker := Broker listener
  application := task::
    broker.start
    try:
      broker.wait-closed
    finally:
      broker.close
  yield
  application.cancel
  with-timeout --ms=1_000: broker.wait-closed
  expect listener.closed

/** A link whose writes block until it is closed. */
class StuckLink implements Link:
  wrapped/Link
  is-stuck := false
  latch/monitor.Latch := monitor.Latch
  constructor .wrapped:
  read -> ByteArray?: return wrapped.read
  write bytes/ByteArray -> int:
    if is-stuck: latch.get
    return wrapped.write bytes
  close -> none: wrapped.close

close-waits-but-not-forever:
  [false, true].do: | force/bool |
    peer := Peer
    link := StuckLink peer.client-link
    connector := ScriptConnector
    connector.links.add link
    client := mqtt.Client --connector=connector
        --options=(mqtt.SessionOptions --client-id="test" --keep-alive=Duration.ZERO)
        --io-timeout=(Duration --ms=50)
    client.start
    peer.accept
    client.wait-connected
    link.is-stuck = true
    client.close --force=force
    expect-equals "closed" client.connection-state
    expect peer.client-link.incoming.closed
    client.close

// Otherwise it would hide an exception of the application.
close-does-not-throw:
  client := mqtt.Client --connector=ScriptConnector
      --options=(mqtt.SessionOptions --client-id="test")
      --retry=(mqtt.RetryPolicy --attempts=0)
  client.start
  expect-equals "APPLICATION" (catch:
    try:
      client.wait-connected
    finally:
      client.close
      throw "APPLICATION")
  expect (catch: client.wait-closed) is mqtt.ConnectionError

// They must not wait for themselves.
broker-closes-in-its-own-tasks:
  listener := MemoryListener
  broker/Broker? := null
  broker = Broker listener --authenticate=::
    broker.close
    true
  broker.start
  peer := Peer
  listener.add peer.client-link
  peer.send
      ConnectPacket "x" --clean-session --username=null --password=null --keep-alive=Duration.ZERO
          --last-will=null
  broker.wait-closed

class ClosingAuthenticator implements v5.Authenticator:
  client/v5.Client? := null
  method -> string: return "x"
  start -> ByteArray?:
    client.close
    return null
  respond data/ByteArray? -> ByteArray?: return null
  finish data/ByteArray? -> none:

client-closes-in-its-own-task:
  authenticator := ClosingAuthenticator
  connector := ScriptConnector
  connector.links.add (Peer).client-link
  client := v5.Client --connector=connector
      --options=(v5.SessionOptions --client-id="test" --authenticator=authenticator)
  authenticator.client = client
  client.start
  client.wait-closed

main:
  with-timeout --ms=5_000:
    client-closes-in-canceled-task
    client-closes-gracefully-in-canceled-task
    broker-closes-in-canceled-task
    close-waits-but-not-forever
    close-does-not-throw
    broker-closes-in-its-own-tasks
    client-closes-in-its-own-task
