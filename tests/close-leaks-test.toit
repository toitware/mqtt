// Copyright (C) 2026 Toit contributors.
// Use of this source code is governed by a Zero-Clause BSD license that can
// be found in the tests/LICENSE file.

import expect show *
import log
import monitor
import mqtt
import mqtt.packets as mqtt
import mqtt.transport as mqtt
import net
import net.tcp
import net.udp

import .scripted-broker
import .transport

/**
Tests that a closed client doesn't leave connections, networks, or blocked
  tasks behind.
*/

LOGGER ::= log.default.with-level log.ERROR-LEVEL

/** A network that counts how many instances are open. */
class CountingNetwork implements net.Interface:
  static open-count /int := 0

  network_ /net.Client := net.open
  is-closed /bool := false
  on-connected_ /Lambda?

  constructor --on-connected/Lambda?=null:
    on-connected_ = on-connected
    open-count++

  tcp-connect host/string port/int -> tcp.Socket:
    result := network_.tcp-connect host port
    if on-connected_: on-connected_.call
    return result

  tcp-connect address/net.SocketAddress -> tcp.Socket: unreachable

  close -> none:
    if is-closed: return
    // On a device, closing a network is a call to a different process.
    sleep --ms=1
    is-closed = true
    network_.close
    open-count--

  name -> string: return "counting"
  address -> net.IpAddress: return network_.address
  resolve host/string -> List: unreachable
  udp-open -> udp.Socket: unreachable
  udp-open --port/int? -> udp.Socket: unreachable
  tcp-listen port/int -> tcp.ServerSocket: unreachable
  on-closed lambda/Lambda? -> none: unreachable

main:
  test-close-while-connecting
  test-give-up --respond
  test-give-up --no-respond
  test-blocked-publisher
  test-close-in-canceled-task --no-force
  test-close-in-canceled-task --force
  test-close-with-timeout
  test-close-during-reconnect
  test-slow-disconnect

start broker/ScriptedBroker -> mqtt.Client
    --reconnection-strategy/mqtt.ReconnectionStrategy?=null
    --max-inflight/int=20
    --on-connected/Lambda?=null:
  if not reconnection-strategy:
    reconnection-strategy = mqtt.TenaciousReconnectionStrategy
        --logger=LOGGER
        --delay-lambda=:: Duration --ms=20
  client := mqtt.Client
      --host="localhost"
      --port=broker.port
      --logger=LOGGER
      --net-open=:: CountingNetwork --on-connected=on-connected
  client.start
      --options=(mqtt.SessionOptions --client-id="client" --max-inflight=max-inflight)
      --background
      --reconnection-strategy=reconnection-strategy
  return client

wait-until-released broker/ScriptedBroker client/mqtt.Client -> none:
  wait-until --timeout=(Duration --s=3):
    broker.open-count == 0 and CountingNetwork.open-count == 0 and
        client.client_.state_ == mqtt.FullClient.STATE-CLOSED_
  broker.close

/** Closes the client while the transport is connecting. */
test-close-while-connecting:
  broker := ScriptedBroker:: | connection/ScriptedConnection |
    connection.accept
    if connection.index > 0: connection.serve
  is-connecting := false
  connect-count := 0
  // Block the second connection attempt.
  client := start broker --on-connected=::
    if connect-count++ == 1:
      is-connecting = true
      sleep --ms=100
  wait-until: is-connecting
  client.close
  expect client.is-closed
  wait-until-released broker client

/** The client can't connect again, and gives up. */
test-give-up --respond/bool:
  started := monitor.Latch
  broker := ScriptedBroker:: | connection/ScriptedConnection |
    if connection.index == 0:
      connection.accept
      started.get
    else if not respond:
      connection.read
      connection.read
  strategy := mqtt.RetryReconnectionStrategy
      --logger=LOGGER
      --receive-connect-timeout=(Duration --ms=200)
      --attempt-delays=[Duration --ms=10]
  client := start broker --reconnection-strategy=strategy
  started.set true
  wait-until: client.is-closed
  wait-until-released broker client

/** A task waits for acks before it can publish, when the client is closed. */
test-blocked-publisher:
  broker := ScriptedBroker:: | connection/ScriptedConnection |
    connection.accept
    connection.serve --ack=false
  client := start broker --max-inflight=2
  result := monitor.Latch
  task --background::
    result.set (catch: 3.repeat: client.publish "topic" "message" --qos=1)
  sleep --ms=50
  expect-not result.has-value
  client.close
  with-timeout --ms=3_000: expect-equals mqtt.CLIENT-CLOSED-EXCEPTION result.get
  wait-until-released broker client

/** Closes the client in a canceled task. */
test-close-in-canceled-task --force/bool:
  has-received-disconnect := false
  broker := ScriptedBroker:: | connection/ScriptedConnection |
    connection.accept
    connection.serve: if it is mqtt.DisconnectPacket: has-received-disconnect = true
  client := start broker
  user := task --background::
    try:
      sleep --ms=10_000
    finally:
      client.close --force=force
  sleep --ms=10
  user.cancel
  wait-until-released broker client
  expect-equals (not force) has-received-disconnect

/** Closes the client when the deadline has already passed. */
test-close-with-timeout:
  broker := ScriptedBroker:: | connection/ScriptedConnection |
    connection.accept
    connection.serve
  client := start broker
  exception := catch:
    with-timeout --ms=10:
      // Another task is sending.
      client.client_.sending_.do:
        task:: catch: with-timeout --ms=10: client.close
        sleep --ms=100
  expect-equals DEADLINE-EXCEEDED-ERROR exception
  wait-until-released broker client

/** Closes the client at different times, while it connects again and again. */
test-close-during-reconnect:
  30.repeat: | delay/int |
    broker := ScriptedBroker:: | connection/ScriptedConnection |
      connection.accept
      sleep --ms=1
    client := start broker
    sleep --ms=10 + delay
    client.close
    wait-until-released broker client

/** The broker closes the connection before the write of the disconnect packet returns. */
test-slow-disconnect:
  broker := ScriptedBroker:: | connection/ScriptedConnection |
    connection.accept
    connection.serve
  transport := CallbackTestTransport (mqtt.TcpTransport --host="localhost" --port=broker.port)
  client := mqtt.Client --transport=transport --logger=LOGGER
  client.start --client-id="client" --background
  transport.on-after-write = :: sleep --ms=50
  client.close
  expect client.is-closed
  wait-until-released broker client
