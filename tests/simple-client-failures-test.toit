// Copyright (C) 2026 Toit contributors.
// Use of this source code is governed by a Zero-Clause BSD license that can
// be found in the tests/LICENSE file.

import expect show *
import log
import monitor
import mqtt
import mqtt.packets as mqtt

import .scripted-broker

/**
Tests that the simple client reports errors, and doesn't block forever.
*/

LOGGER ::= log.default.with-level log.FATAL-LEVEL
TIMEOUT ::= Duration --s=3

main:
  test-disconnect-while-waiting-for-ack
  test-failing-write
  test-on-error
  test-silent-broker
  test-no-pings
  test-close-without-response
  test-close-in-canceled-task
  test-close-while-receiving

start broker/ScriptedBroker --errors/List=[] --keep-alive/Duration=(Duration --s=60) -> mqtt.SimpleClient:
  client := mqtt.SimpleClient --host="localhost" --port=broker.port --logger=LOGGER
  client.start
      --options=(mqtt.SessionOptions --client-id="client" --keep-alive=keep-alive)
      --on-error=:: errors.add it
  return client

expect-closed client/mqtt.SimpleClient broker/ScriptedBroker -> none:
  expect-equals mqtt.SimpleClient.STATE-CLOSED_ client.state_
  expect-null client.transport_
  wait-until --timeout=TIMEOUT: broker.open-count == 0
  broker.close

/** The connection breaks before the message is acked. */
test-disconnect-while-waiting-for-ack:
  errors := []
  broker := ScriptedBroker:: | connection/ScriptedConnection |
    connection.accept
    connection.read
  client := start broker --errors=errors
  // The second call reports the same error.
  2.repeat:
    with-timeout TIMEOUT:
      expect-throw "CONNECTION_CLOSED": client.publish "topic" "message" --qos=1
  expect-null client.receive
  client.close
  // The error was already thrown.
  expect-equals [] errors
  expect-closed client broker

/** The connection is broken when the client writes to it. */
test-failing-write:
  [0, 1].do: | qos/int |
    broker := ScriptedBroker:: | connection/ScriptedConnection |
      connection.accept
      connection.serve
    client := start broker
    (client.transport_ as mqtt.TcpTransport).socket_.out.close
    exception := catch:
      with-timeout TIMEOUT: client.publish "topic" "message" --qos=qos
    expect-equals "WRITER_CLOSED" exception
    with-timeout TIMEOUT: client.close
    expect-closed client broker

/** The connection breaks while the client isn't doing anything. */
test-on-error:
  errors := []
  started := monitor.Latch
  broker := ScriptedBroker:: | connection/ScriptedConnection |
    connection.accept
    started.get
  client := start broker --errors=errors
  started.set true
  wait-until: not errors.is-empty
  expect-equals ["CONNECTION_CLOSED"] errors
  expect-throw "CONNECTION_CLOSED": client.publish "topic" "message"
  expect-closed client broker

/** The broker doesn't respond anymore, but the connection is still open. */
test-silent-broker:
  errors := []
  broker := ScriptedBroker:: | connection/ScriptedConnection |
    connection.accept
    while connection.read: null
  client := start broker --errors=errors --keep-alive=(Duration --ms=100)
  wait-until: not errors.is-empty
  expect-equals ["NO_RESPONSE_FROM_BROKER"] errors
  expect-closed client broker

/** With a keep-alive of 0 the client doesn't send pings. Otherwise the broker responds. */
test-no-pings:
  [0, 100].do: | keep-alive-ms/int |
    errors := []
    ping-count := 0
    broker := ScriptedBroker:: | connection/ScriptedConnection |
      connection.accept
      connection.serve: if it is mqtt.PingReqPacket: ping-count++
    client := start broker --errors=errors --keep-alive=(Duration --ms=keep-alive-ms)
    sleep --ms=450
    if keep-alive-ms == 0:
      expect-equals 0 ping-count
    else:
      expect 2 <= ping-count <= 5
    expect-equals [] errors
    client.close
    expect-closed client broker

/** The broker doesn't close the connection. */
test-close-without-response:
  broker := ScriptedBroker:: | connection/ScriptedConnection |
    connection.accept
    while connection.read: null
  client := start broker
  exception := catch: with-timeout --ms=100: client.close
  expect-equals DEADLINE-EXCEEDED-ERROR exception
  expect-closed client broker

/** Closes the client in a `finally` clause of a canceled task. */
test-close-in-canceled-task:
  has-received-disconnect := false
  broker := ScriptedBroker:: | connection/ScriptedConnection |
    connection.accept
    connection.serve: if it is mqtt.DisconnectPacket: has-received-disconnect = true
  client := start broker
  user := task --background::
    try:
      sleep --ms=10_000
    finally:
      client.close
  sleep --ms=10
  user.cancel
  wait-until --timeout=TIMEOUT: client.state_ == mqtt.SimpleClient.STATE-CLOSED_
  expect has-received-disconnect
  expect-closed client broker

/** The user closes the client while it receives messages. That's not an error. */
test-close-while-receiving:
  10.repeat: | i/int |
    errors := []
    broker := ScriptedBroker:: | connection/ScriptedConnection |
      connection.accept
      2_000.repeat:
        connection.write
            mqtt.PublishPacket "topic" (ByteArray 1000) --qos=1 --retain=false --packet-id=it + 1
    client := start broker --errors=errors
    sleep --ms=i
    client.close --force
    expect-closed client broker
    sleep --ms=10
    expect-equals [] errors
