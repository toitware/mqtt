// Copyright (C) 2026 Toit contributors.
// Use of this source code is governed by a Zero-Clause BSD license that can
// be found in the tests/LICENSE file.

import expect show *
import log
import mqtt
import mqtt.packets as mqtt

import .scripted-broker

/**
Tests that the routing client restores its subscriptions if the broker lost
  the session.
*/

LOGGER ::= log.default.with-level log.ERROR-LEVEL

main:
  test --session-present=false
  test --session-present=true

test --session-present/bool:
  // The subscriptions for each connection.
  subscriptions := [{:}, {:}]
  received := []
  broker := ScriptedBroker:: | connection/ScriptedConnection |
    connection.accept --session-present=session-present
    if connection.index == 1:
      connection.write
          mqtt.PublishPacket "b/c" "message".to-byte-array --qos=0 --retain=false --packet-id=null
    connection.serve:
      if it is mqtt.SubscribePacket:
        // Some brokers limit the number of topics in a packet.
        expect-equals 1 (it as mqtt.SubscribePacket).topics.size
        (it as mqtt.SubscribePacket).topics.do: | topic/mqtt.TopicQos |
          subscriptions[connection.index][topic.topic] = topic.max-qos
      if connection.index == 0 and it is mqtt.PublishPacket:
        throw "DISCONNECT"

  client := mqtt.Client --host="localhost" --port=broker.port --logger=LOGGER
      --routes={
        "a": :: null,
        "b/#": :: | topic/string _ | received.add topic,
      }
  strategy := mqtt.TenaciousReconnectionStrategy
      --logger=LOGGER
      --delay-lambda=:: Duration --ms=20
  client.start --client-id="client" --background --reconnection-strategy=strategy
  client.subscribe "/c" --max-qos=0:: null
  client.subscribe "d":: null
  client.unsubscribe "d"
  client.publish "disconnect" #[] --qos=0
  wait-until: not received.is-empty
  // Make sure the broker handled everything that was sent before.
  client.publish "topic" #[] --qos=1
  wait-until: client.client_.session_.pending-count == 0

  expect-equals 2 broker.connection-count
  expect-structural-equals {"a": 1, "b/#": 1, "/c": 0, "d": 1} subscriptions[0]
  expected := session-present ? {:} : {"a": 1, "b/#": 1, "/c": 0}
  expect-structural-equals expected subscriptions[1]
  client.close
  broker.close
