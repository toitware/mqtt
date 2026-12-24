// Copyright (C) 2026 Toit contributors.
// Use of this source code is governed by a Zero-Clause BSD license that can
// be found in the tests/LICENSE file.

import expect show *
import log
import mqtt
import mqtt.packets as mqtt

import .scripted-broker
import .transport

/**
Tests that the client notices when the broker doesn't respond anymore, although
  the connection isn't closed.
*/

LOGGER ::= log.default.with-level log.ERROR-LEVEL
KEEP-ALIVE ::= Duration --ms=200

main:
  test-silent-broker --publish=false
  test-silent-broker --publish=true
  test-blocked-write
  test-slow-handler
  test-idle
  test-slow-write

start broker/ScriptedBroker --routes/Map={:} -> mqtt.Client:
  client := mqtt.Client --host="localhost" --port=broker.port --logger=LOGGER --routes=routes
  options := mqtt.SessionOptions --client-id="client" --keep-alive=KEEP-ALIVE
  strategy := mqtt.TenaciousReconnectionStrategy
      --logger=LOGGER
      --delay-lambda=:: Duration --ms=10
  client.start --options=options --background --reconnection-strategy=strategy
  return client

/** The broker is silent, while the client is idle or sending. */
test-silent-broker --publish/bool:
  broker := ScriptedBroker:: | connection/ScriptedConnection |
    connection.accept
    if connection.index == 0:
      while true: connection.read
    connection.serve
  client := start broker
  publisher := task --background::
    while publish:
      client.publish "topic" "message" --qos=0
      sleep KEEP-ALIVE / 4
  start-us := Time.monotonic-us
  wait-until: broker.connection-count == 2
  duration := Duration --us=Time.monotonic-us - start-us
  expect duration >= KEEP-ALIVE
  expect duration < KEEP-ALIVE * 5
  publisher.cancel
  client.close
  broker.close

/** The broker doesn't read anymore. */
test-blocked-write:
  broker := ScriptedBroker:: | connection/ScriptedConnection |
    connection.accept
    if connection.index == 0: sleep --ms=10_000
    connection.serve
  client := start broker
  // Too big for the buffers of the network stack.
  client.publish "topic" (ByteArray 8_000_000) --qos=0
  expect-equals 2 broker.connection-count
  client.close
  broker.close

/** Handling a message takes longer than the keep-alive interval. */
test-slow-handler:
  broker := ScriptedBroker:: | connection/ScriptedConnection |
    connection.accept
    connection.write
        mqtt.PublishPacket "topic" #[] --qos=0 --retain=false --packet-id=null
    connection.serve
  is-done := false
  client := start broker --routes={
    "topic": ::
      sleep KEEP-ALIVE * 5
      is-done = true
  }
  wait-until: is-done
  sleep KEEP-ALIVE * 3
  expect-equals 1 broker.connection-count
  client.close
  broker.close

/** The connection is idle, but the broker responds to pings. */
test-idle:
  ping-count := 0
  broker := ScriptedBroker:: | connection/ScriptedConnection |
    connection.accept
    connection.serve: if it is mqtt.PingReqPacket: ping-count++
  client := start broker
  sleep KEEP-ALIVE * 10
  expect 6 <= ping-count <= 10
  expect-equals 1 broker.connection-count
  client.close
  broker.close

/** The write of a ping returns after the broker has already responded. */
test-slow-write:
  broker := ScriptedBroker:: | connection/ScriptedConnection |
    connection.accept
    connection.serve
  transport := CallbackTestTransport
      mqtt.TcpTransport --host="localhost" --port=broker.port
  transport.on-after-write = :: | _ _ | sleep --ms=20
  client := mqtt.Client --transport=transport --logger=LOGGER
  options := mqtt.SessionOptions --client-id="client" --keep-alive=KEEP-ALIVE
  strategy := mqtt.TenaciousReconnectionStrategy
      --logger=LOGGER
      --delay-lambda=:: Duration --ms=10
  client.start --options=options --background --reconnection-strategy=strategy
  sleep KEEP-ALIVE * 6
  expect-equals 1 broker.connection-count
  client.close
  broker.close
