// Copyright (C) 2026 Toit contributors.
// Use of this source code is governed by a Zero-Clause BSD license that can
// be found in the tests/LICENSE file.

import expect show *
import mqtt
import mqtt.broker show Broker
import mqtt.packets show *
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

main:
  with-timeout --ms=5_000:
    client-closes-in-canceled-task
    client-closes-gracefully-in-canceled-task
    broker-closes-in-canceled-task
