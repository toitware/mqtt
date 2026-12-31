// Copyright (C) 2026 Toit contributors.
// Use of this source code is governed by a Zero-Clause BSD license that can
// be found in the tests/LICENSE file.

import expect show *
import log
import monitor
import mqtt
import mqtt.packets as mqtt
import system

import .scripted-broker
import .transport

/**
Tests that the client connects again, no matter when the connection breaks.
*/

LOGGER ::= log.default.with-level log.ERROR-LEVEL

main:
  test-break-in-payload
  test-break-in-payload --stream
  test-out-of-memory
  test-break-while-resending
  test-slow-handler-during-reconnect
  test-interrupted-publish
  test-interrupted-publish --cancel
  test-interrupted-resending
  test-publish-in-canceled-task
  test-close-while-connecting
  test-server-unavailable
  test-give-up-reports-error

publish-packet topic/string payload/ByteArray --qos/int -> mqtt.PublishPacket:
  return mqtt.PublishPacket topic payload --qos=qos --retain=false --packet-id=(qos == 0 ? null : 7)

start broker/ScriptedBroker -> mqtt.Client
    --routes/Map={:}
    --errors/List=[]
    --reconnection-strategy/mqtt.ReconnectionStrategy?=null
    --receive-connect-timeout/Duration=(Duration --s=5):
  if not reconnection-strategy:
    reconnection-strategy = mqtt.TenaciousReconnectionStrategy
        --logger=LOGGER
        --receive-connect-timeout=receive-connect-timeout
        --delay-lambda=:: Duration --ms=50
  client := mqtt.Client --host="localhost" --port=broker.port --routes=routes --logger=LOGGER
  client.start
      --client-id="client"
      --background
      --reconnection-strategy=reconnection-strategy
      --on-error=:: errors.add it
  return client

/**
The connection breaks after a part of the payload was received.
The client must connect again and must not ack the packet.
*/
test-break-in-payload:
  received := []
  errors := []
  acked := false
  broker := ScriptedBroker:: | connection/ScriptedConnection |
    connection.accept
    packet := publish-packet "topic" (ByteArray 5000: it) --qos=1
    if connection.index == 0:
      connection.write-bytes packet.serialize[..2000]
      // Give the client time to read the first part.
      sleep --ms=50
    else:
      connection.write packet
      connection.serve:
        if it is mqtt.PubAckPacket: acked = true
  client := start broker --errors=errors --routes={
    "topic": :: | _ payload/ByteArray | received.add payload
  }
  wait-until: acked
  expect-equals [ByteArray 5000: it] received
  expect-equals [] errors
  expect-not client.is-closed
  client.close
  broker.close

/** Variant of $test-break-in-payload that reads the payload as a stream. */
test-break-in-payload --stream/True:
  results := []
  broker := ScriptedBroker:: | connection/ScriptedConnection |
    connection.accept
    packet := publish-packet "topic" (ByteArray 5000: it) --qos=1
    if connection.index == 0:
      connection.write-bytes packet.serialize[..2000]
      sleep --ms=50
    else:
      connection.write packet
      connection.serve
  transport := mqtt.TcpTransport --host="localhost" --port=broker.port
  client := mqtt.FullClient --transport=transport --logger=LOGGER
  client.connect --options=(mqtt.SessionOptions --client-id="client")
  task --background::
    client.handle: | packet/mqtt.Packet |
      size := 0
      exception := catch:
        reader := (packet as mqtt.PublishPacket).payload-stream
        while data := reader.read: size += data.size
      results.add (exception ? "failed" : size)
  wait-until: results.size == 2
  // A stream that ends too early must not look as if it was complete.
  expect-equals ["failed", 5000] results
  client.close
  broker.close

/**
There is temporarily not enough memory for the payload.
This is handled like a broken connection.
*/
test-out-of-memory:
  received := []
  errors := []
  has-little-memory := false
  bytes := (publish-packet "topic" (ByteArray 400_000) --qos=1).serialize
  broker := ScriptedBroker:: | connection/ScriptedConnection |
    connection.accept
    if connection.index == 0: wait-until: has-little-memory
    connection.write-bytes bytes
    connection.serve
  client := start broker --errors=errors --routes={
    "topic": :: | _ payload/ByteArray | received.add payload.size
  }
  used := (system.process-stats --gc)[system.STATS-INDEX-ALLOCATED-MEMORY]
  set-max-heap-size_ used + 200_000
  try:
    has-little-memory = true
    wait-until: broker.connection-count > 1
  finally:
    set-max-heap-size_ 0
  wait-until: not received.is-empty
  expect-equals [400_000] received
  expect-equals [] errors
  client.close
  broker.close

/** The connection breaks again, while the client is resending pending messages. */
test-break-while-resending:
  errors := []
  has-published := false
  broker := ScriptedBroker:: | connection/ScriptedConnection |
    connection.accept
    if connection.index == 0:
      // Read the messages, but don't ack them.
      3.repeat: connection.read
      wait-until: has-published
    else:
      connection.serve
  transport := CallbackTestTransport
      mqtt.TcpTransport --host="localhost" --port=broker.port
  reconnect-count := 0
  write-count := 0
  transport.on-reconnect = ::
    reconnect-count++
    write-count = 0
  transport.on-write = ::
    write-count++
    // The connect packet and one message make it through.
    if reconnect-count == 1 and write-count == 3: throw "BROKEN"
  client := mqtt.Client --transport=transport --logger=LOGGER
  client.start --client-id="client" --background --on-error=:: errors.add it
  3.repeat: client.publish "topic" "message" --qos=1
  store := client.client_.session_.persistence-store_
  expect-equals 3 store.size
  has-published = true
  wait-until: store.size == 0
  expect-equals 2 reconnect-count
  expect-equals [] errors
  client.close
  broker.close

/**
A task notices that the connection is broken, while another one is still busy
  handling a message.
Once the message is handled, the second task must not read the response to the
  connect packet of the first one.
*/
test-slow-handler-during-reconnect:
  is-handling := false
  broker := ScriptedBroker:: | connection/ScriptedConnection |
    if connection.index == 0:
      connection.accept
      connection.write (publish-packet "topic" #[] --qos=0)
      wait-until: is-handling
    else:
      connection.read
      // Respond when the message is handled.
      sleep --ms=300
      connection.write mqtt.ConnAckPacket
      connection.serve
  client := start broker --routes={
    "topic": ::
      is-handling = true
      sleep --ms=200
  }
  wait-until: broker.connection-count == 1 and broker.open-count == 0
  // The first message might still be written to the broken connection.
  5.repeat:
    client.publish "other" "message" --qos=0
    sleep --ms=5
  sleep --ms=100
  expect-equals 2 broker.connection-count
  client.close
  broker.close

/**
A task that reconnects runs into a timeout, or is canceled. This must not
  close the client.
*/
test-interrupted-publish --cancel/bool=false:
  errors := []
  is-handling := false
  broker-is-down := true
  broker := ScriptedBroker:: | connection/ScriptedConnection |
    if connection.index == 0:
      connection.accept
      connection.write (publish-packet "topic" #[] --qos=0)
      wait-until: is-handling
    else if broker-is-down:
      // Doesn't respond.
      connection.read
      connection.read
    else:
      connection.accept
      connection.serve
  client := start broker --errors=errors --receive-connect-timeout=(Duration --ms=500) --routes={
    "topic": ::
      is-handling = true
      wait-until: not broker-is-down
  }
  wait-until: broker.connection-count == 1 and broker.open-count == 0
  if cancel:
    publisher := task --background::
      while true:
        client.publish "other" "message" --qos=0
        sleep --ms=5
    wait-until: broker.connection-count == 2
    publisher.cancel
  else:
    expect-throw DEADLINE-EXCEEDED-ERROR:
      with-timeout --ms=200:
        while true:
          client.publish "other" "message" --qos=0
          sleep --ms=5
  sleep --ms=10
  expect-not client.is-closed
  broker-is-down = false
  // The task that handles the messages connects again.
  client.publish "other" "message" --qos=1
  expect-equals [] errors
  client.close
  broker.close

/** A persistence store that can cancel the task that resends the messages. */
class CancelingStore extends mqtt.MemoryPersistenceStore:
  task-to-cancel/Task? := null

  do [block] -> none:
    super: | packet/mqtt.PersistedPacket |
      block.call packet
      if task-to-cancel: task-to-cancel.cancel

/**
A task that reconnects is canceled after it has connected, but before it has sent
  all pending messages. Another task must send them.
*/
test-interrupted-resending:
  received := {}
  is-handling := false
  is-interrupted := false
  broker := ScriptedBroker:: | connection/ScriptedConnection |
    connection.accept
    if connection.index == 0:
      // Never acks the messages.
      2.repeat: connection.read
      connection.write (publish-packet "topic" #[] --qos=0)
      wait-until: is-handling
    else:
      connection.serve:
        if it is mqtt.PublishPacket: received.add (it as mqtt.PublishPacket).topic
  store := CancelingStore
  client := mqtt.FullClient --logger=LOGGER
      --transport=(mqtt.TcpTransport --host="localhost" --port=broker.port)
  client.connect
      --options=(mqtt.SessionOptions --client-id="client")
      --persistence-store=store
      --reconnection-strategy=(mqtt.TenaciousReconnectionStrategy
          --logger=LOGGER
          --delay-lambda=:: Duration --ms=50)
  task --background::
    client.handle:
      is-handling = true
      wait-until: is-interrupted
  client.when-running:
    client.publish "pending-1" "message"
    client.publish "pending-2" "message"
  wait-until: broker.connection-count == 1 and broker.open-count == 0
  // The handler is busy, so this task connects again.
  store.task-to-cancel = task --background::
    while true:
      client.publish "other" "message" --qos=0
      sleep --ms=5
  wait-until: store.task-to-cancel.is-canceled
  store.task-to-cancel = null
  is-interrupted = true
  wait-until: store.is-empty
  expect (received.contains "pending-1")
  expect (received.contains "pending-2")
  expect-not client.is-closed
  client.close
  broker.close

/**
A canceled task can still send messages in a critical section. For example, to tell
  others that the device goes offline.
*/
test-publish-in-canceled-task:
  received := {}
  broker := ScriptedBroker:: | connection/ScriptedConnection |
    connection.accept
    connection.serve:
      if it is mqtt.PublishPacket: received.add (it as mqtt.PublishPacket).topic
  client := start broker
  is-done := false
  canceled := task::
    try:
      sleep --ms=10_000
    finally:
      critical-do:
        client.publish "offline-0" "message" --qos=0
        client.publish "offline-1" "message" --qos=1
        is-done = true
  sleep --ms=10
  canceled.cancel
  wait-until: is-done
  // Make sure the broker handled everything that was sent before.
  client.publish "other" "message" --qos=1
  wait-until: received.contains "other"
  expect (received.contains "offline-0")
  expect (received.contains "offline-1")
  client.close
  broker.close

/** Closing the client while it waits for the next attempt makes the connect fail. */
test-close-while-connecting:
  broker := ScriptedBroker:: | connection/ScriptedConnection |
    connection.accept --return-code=mqtt.ConnAckPacket.SERVER-UNAVAILABLE
  client := mqtt.FullClient --logger=LOGGER
      --transport=(mqtt.TcpTransport --host="localhost" --port=broker.port)
  task --background::
    wait-until: broker.connection-count == 1 and broker.open-count == 0
    sleep --ms=10
    client.close
  expect-throw mqtt.CLIENT-CLOSED-EXCEPTION:
    client.connect
        --options=(mqtt.SessionOptions --client-id="client")
        --reconnection-strategy=(mqtt.TenaciousReconnectionStrategy
            --logger=LOGGER
            --delay-lambda=:: Duration --ms=500)
  expect client.is-closed
  broker.close

/** Refusing a connection with "server unavailable" is a temporary problem. */
test-server-unavailable:
  errors := []
  broker := ScriptedBroker:: | connection/ScriptedConnection |
    if connection.index == 0:
      connection.accept
      sleep --ms=50
    else if connection.index == 1:
      connection.accept --no-session-present --return-code=mqtt.ConnAckPacket.SERVER-UNAVAILABLE
      sleep --ms=50
    else:
      connection.accept
      connection.serve
  client := start broker --errors=errors
  wait-until: broker.connection-count == 3
  client.publish "topic" "message" --qos=1
  expect-equals [] errors
  client.close
  broker.close

/** The user must be informed if the client doesn't try to connect anymore. */
test-give-up-reports-error:
  [mqtt.ConnAckPacket.SERVER-UNAVAILABLE, mqtt.ConnAckPacket.NOT-AUTHORIZED].do: | code/int |
    errors := []
    broker := ScriptedBroker:: | connection/ScriptedConnection |
      if connection.index == 0:
        connection.accept
        sleep --ms=50
      else:
        connection.accept --no-session-present --return-code=code
        sleep --ms=50
    strategy := mqtt.RetryReconnectionStrategy --logger=LOGGER --attempt-delays=[
      Duration --ms=10,
      Duration --ms=10,
    ]
    client := start broker --errors=errors --reconnection-strategy=strategy
    wait-until: not errors.is-empty
    name := code == mqtt.ConnAckPacket.NOT-AUTHORIZED ? "NOT_AUTHORIZED" : "SERVER_UNAVAILABLE"
    expect-equals [name] errors
    expect client.is-closed
    broker.close

  // Closing the client isn't an error.
  errors := []
  started := monitor.Latch
  broker := ScriptedBroker:: | connection/ScriptedConnection |
    if connection.index == 0:
      connection.accept
      started.get
  client := start broker --errors=errors
  started.set true
  wait-until: broker.connection-count == 2
  client.close --force
  sleep --ms=100
  expect-equals [] errors
  broker.close
