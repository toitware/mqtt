// Copyright (C) 2026 Toit contributors.
// Use of this source code is governed by a Zero-Clause BSD license that can
// be found in the tests/LICENSE file.

import expect show *
import monitor
import mqtt
import mqtt.packets show *
import .support.peer

KEEP-ALIVE ::= Duration --s=1

/** A client and the broker's side of all its connections. */
class Fixture:
  peers/List
  connector/ScriptConnector := ScriptConnector
  client/mqtt.Client? := null

  constructor connections/int --max-incoming/int=2 --max-pending/int=20 --attempts/int=-1:
    peers = List connections: Peer
    peers.do: | peer/Peer | connector.links.add peer.client-link
    client = mqtt.Client --connector=connector
        --options=(mqtt.SessionOptions --client-id="test" --keep-alive=KEEP-ALIVE --max-pending=max-pending)
        --retry=(mqtt.RetryPolicy --attempts=attempts --initial-delay=Duration.ZERO --maximum-delay=Duration.ZERO)
        --max-incoming=max-incoming
    client.start

  accept index/int -> Peer:
    peer/Peer := peers[index]
    peer.accept --session-present
    client.wait-connected
    return peer

  /** Connects, and sends more messages than the inbox can hold. */
  accept-and-fill index/int count/int -> Peer:
    peer := accept index
    count.repeat: peer.send (message it + 1)
    return peer

  wait-for-stall:
    while client.connection-state != "stalled": sleep --ms=5

  close:
    client.close --force
    client.wait-closed

message id/int --duplicate/bool=false -> PublishPacket:
  return PublishPacket "x" #[id] --qos=1 --retain=false --packet-id=id --duplicate=duplicate

expect-message client/mqtt.Client id/int:
  expect-equals #[id] client.receive.payload

/** Returns the identifiers of all acknowledgments until the end of the connection. */
acknowledged peer/Peer -> List:
  result := []
  while packet := peer.receive:
    if packet is PubAckPacket: result.add (packet as PubAckPacket).packet-id
  return result

expect-stalled failure/any:
  expect failure is mqtt.ConnectionError
  expect-equals "CONSUMER_STALLED" failure.kind

// For example a handler that writes to the flash.
slow-handler-gets-all-messages:
  fixture := Fixture 2
  client := fixture.client
  first := fixture.accept-and-fill 0 6
  expect-message client 1
  // Several keep-alive intervals.
  sleep --ms=3_500
  expect-equals "stalled" client.connection-state
  expect-stalled client.last-connection-error
  // The client didn't try to connect while there was no room.
  expect-equals 1 fixture.connector.attempts
  expect-equals [1, 2, 3] (acknowledged first)
  // One free slot isn't enough for a new connection.
  expect-message client 2
  sleep --ms=50
  expect-equals "stalled" client.connection-state
  expect-equals 1 fixture.connector.attempts
  expect-message client 3
  second := fixture.accept 1
  expect-equals "online" client.connection-state
  // The broker sends everything again that wasn't acknowledged.
  [4, 5, 6].do: second.send (message it --duplicate)
  [4, 5, 6].do: expect-message client it
  (client.publish "y" #[] --qos=0).wait
  fixture.close

// The application waits for an acknowledgment that is behind unread messages.
wait-in-the-receive-loop:
  fixture := Fixture 2
  client := fixture.client
  first := fixture.accept-and-fill 0 4
  expect-message client 1
  receipt := client.publish "y" #[9]
  expect-stalled (catch: receipt.wait)
  // Also if it only starts to wait now, or for something new.
  expect-stalled (catch: receipt.wait)
  subscription := client.subscribe "z"
  expect-stalled (catch: subscription.wait)
  // This is not the result of the operation.
  expect-not receipt.is-complete
  expect-message client 2
  expect-message client 3
  second := fixture.accept 1
  // The first operation might have reached the broker. The other one was never sent.
  replayed := second.receive as PublishPacket
  expect replayed.duplicate
  expect-equals #[9] replayed.payload
  subscribe := second.receive as SubscribePacket
  second.send (PubAckPacket --packet-id=replayed.packet-id)
  second.send (SubAckPacket --packet-id=subscribe.packet-id --qos=[1])
  receipt.wait
  expect-equals 1 subscription.wait
  // New operations work, too.
  receipt = client.publish "y" #[10]
  second.send (PubAckPacket --packet-id=(second.receive as PublishPacket).packet-id)
  receipt.wait
  fixture.close

// The application is blocked, since too many operations are pending.
publish-in-the-receive-loop:
  fixture := Fixture 2 --max-pending=1
  client := fixture.client
  first := fixture.accept-and-fill 0 4
  expect-message client 1
  receipt := client.publish "y" #[9]
  expect-stalled (catch: client.publish "y" #[10])
  // Now it doesn't block at all.
  with-timeout --ms=100:
    expect-stalled (catch: client.publish "y" #[10])
    expect-stalled (catch: client.subscribe "z")
    expect-stalled (catch: client.unsubscribe "z")
  expect-message client 2
  expect-message client 3
  second := fixture.accept 1
  second.send (PubAckPacket --packet-id=(second.receive as PublishPacket).packet-id)
  // Waits until there is room again.
  other := client.publish "y" #[11]
  expect receipt.is-complete
  packet := second.receive as PublishPacket
  // The refused messages were not sent.
  expect-equals #[11] packet.payload
  second.send (PubAckPacket --packet-id=packet.packet-id)
  other.wait
  fixture.close

close-while-stalled --force/bool:
  fixture := Fixture 1
  client := fixture.client
  peer := fixture.accept-and-fill 0 4
  receipt := client.publish "y" #[9]
  fixture.wait-for-stall
  connected := monitor.Latch
  task:: connected.set (catch: client.wait-connected)
  yield
  client.close --force=force
  with-timeout --ms=500: client.wait-closed
  expect-equals "closed" client.connection-state
  expect-equals "CLIENT_CLOSED" (catch: receipt.wait).kind
  expect-equals "CLIENT_CLOSED" connected.get.kind
  expect-equals 1 fixture.connector.attempts
  // The messages in the inbox are not lost.
  expect-message client 1
  expect-message client 2
  expect-null client.receive

consumer-never-returns:
  fixture := Fixture 2 --max-pending=3
  client := fixture.client
  fixture.accept-and-fill 0 4
  fixture.wait-for-stall
  accepted := 0
  rejected := 0
  // Another task that publishes for several keep-alive intervals.
  30.repeat:
    failure := catch: client.publish "y" #[9]
    if failure:
      expect-stalled failure
      rejected++
    else:
      accepted++
    sleep --ms=100
  expect-equals 3 accepted
  expect-equals 27 rejected
  expect-equals "stalled" client.connection-state
  expect-equals 1 fixture.connector.attempts
  expect-throw DEADLINE-EXCEEDED-ERROR: with-timeout --ms=20: client.wait-connected
  fixture.close

deadline-and-cancelation:
  fixture := Fixture 2
  client := fixture.client
  fixture.accept-and-fill 0 4
  receipt := client.publish "y" #[9]
  expect-throw DEADLINE-EXCEEDED-ERROR: with-timeout --ms=20: receipt.wait
  waiting := task:: receipt.wait
  yield
  waiting.cancel
  fixture.wait-for-stall
  // Neither of them has changed the operation.
  2.repeat: expect-message client it + 1
  second := fixture.accept 1
  second.send (PubAckPacket --packet-id=(second.receive as PublishPacket).packet-id)
  receipt.wait
  fixture.close

// Every connection was fine. The policy only limits failed attempts.
stalls-do-not-use-up-attempts:
  fixture := Fixture 4 --max-incoming=1 --attempts=1
  client := fixture.client
  3.repeat:
    fixture.accept-and-fill it 2
    fixture.wait-for-stall
    expect-message client 1
  fixture.accept 3
  fixture.close

// A client that never reconnects can't wait for the consumer.
stall-without-retries-ends-the-client:
  fixture := Fixture 1 --attempts=0
  client := fixture.client
  fixture.accept-and-fill 0 4
  receipt := client.publish "y" #[9]
  failure := catch: receipt.wait
  expect-stalled failure
  expect-identical failure (catch: client.wait-closed)
  expect receipt.is-complete
  expect-equals "failed" client.connection-state
  2.repeat: expect-message client it + 1
  expect-identical failure (catch: client.receive)

main:
  // At the same time, since all of them need some keep-alive intervals.
  tests := [
    :: slow-handler-gets-all-messages,
    :: wait-in-the-receive-loop,
    :: publish-in-the-receive-loop,
    :: close-while-stalled --no-force,
    :: close-while-stalled --force,
    :: consumer-never-returns,
    :: deadline-and-cancelation,
    :: stalls-do-not-use-up-attempts,
    :: stall-without-retries-ends-the-client,
  ]
  done := monitor.Semaphore
  tests.do: | test/Lambda |
    task::
      with-timeout --ms=10_000: test.call
      done.up
  tests.size.repeat: done.down
