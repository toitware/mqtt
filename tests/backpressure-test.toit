// Copyright (C) 2026 Toit contributors.
// Use of this source code is governed by a Zero-Clause BSD license that can
// be found in the tests/LICENSE file.

import expect show *
import monitor
import mqtt
import mqtt.packets show *
import mqtt.wire_ show Wire
import .support.peer

/** Fails the connection attempts after the first $peers. */
new-client peers/List -> mqtt.Client
    --keep-alive/Duration=Duration.ZERO
    --max-incoming/int=16
    --max-incoming-bytes/int=8_192
    --connector/ScriptConnector=ScriptConnector:
  peers.do: | peer/Peer | connector.links.add peer.client-link
  return mqtt.Client --connector=connector
      --options=(mqtt.SessionOptions --client-id="test" --keep-alive=keep-alive)
      --retry=(mqtt.RetryPolicy --attempts=0 --initial-delay=Duration.ZERO --maximum-delay=Duration.ZERO)
      --max-incoming=max-incoming
      --max-incoming-bytes=max-incoming-bytes

/** A client that connects again after a failure, as long as there are more $peers. */
new-reconnecting-client peers/List --keep-alive/Duration=Duration.ZERO --max-incoming/int -> mqtt.Client:
  connector := ScriptConnector
  peers.do: | peer/Peer | connector.links.add peer.client-link
  return mqtt.Client --connector=connector
      --options=(mqtt.SessionOptions --client-id="test" --keep-alive=keep-alive)
      --retry=(mqtt.RetryPolicy --initial-delay=Duration.ZERO --maximum-delay=Duration.ZERO)
      --max-incoming=max-incoming

message id/int --qos/int=1 --retain/bool=false --duplicate/bool=false -> PublishPacket:
  return PublishPacket "x" #[id] --qos=qos --retain=retain --duplicate=duplicate
      --packet-id=(qos == 1 ? id : null)

expect-ack peer/Peer id/int:
  ack := peer.receive as PubAckPacket
  expect-equals id ack.packet-id

wait-until [condition]:
  while not condition.call: sleep --ms=1

/** Waits until the reader of the client has left exactly $count packets on the connection. */
wait-for-unread peer/Peer count/int:
  unread := peer.client-link.incoming.chunks
  wait-until: unread.size == count
  // The reader must not take more.
  sleep --ms=10
  expect-equals count unread.size

burst-of-retained-messages:
  peer := Peer
  client := new-client [peer]
  client.start
  peer.accept
  client.wait-connected
  40.repeat: peer.send (message it + 1 --retain)
  40.repeat:
    received := client.receive
    expect-equals #[it + 1] received.payload
    expect received.retain
    sleep --ms=5
  // Every message is acknowledged exactly once, and in order.
  40.repeat: expect-ack peer it + 1
  client.close
  expect peer.receive is DisconnectPacket
  client.wait-closed

full-inbox-pauses-the-reader:
  peer := Peer
  client := new-client [peer] --max-incoming=2
  client.start
  peer.accept
  client.wait-connected
  10.repeat: peer.send (message it + 1)
  // Two messages are in the inbox. The reader waits with the third one.
  wait-for-unread peer 7
  expect-ack peer 1
  expect-ack peer 2
  // The third message isn't acknowledged, but the client can still send.
  (client.publish "y" #[] --qos=0).wait
  expect peer.receive is PublishPacket
  // Taking one message makes room for exactly one other message.
  expect-equals #[1] client.receive.payload
  expect-ack peer 3
  wait-for-unread peer 6
  client.close --force
  client.wait-closed

full-inbox-counts-bytes:
  peer := Peer
  client := new-client [peer] --max-incoming-bytes=10
  client.start
  peer.accept
  client.wait-connected
  3.repeat: peer.send (PublishPacket "x" (ByteArray 6: 7) --qos=1 --retain=false --packet-id=it + 1)
  wait-for-unread peer 1
  expect-ack peer 1
  expect-equals 6 client.receive.payload.size
  expect-ack peer 2
  2.repeat: expect-equals 6 client.receive.payload.size
  expect-ack peer 3
  client.close --force
  client.wait-closed

// Waiting for room would never end.
messages-larger-than-the-inbox-are-dropped:
  peer := Peer
  client := new-client [peer] --max-incoming-bytes=10
  client.start
  peer.accept
  client.wait-connected
  peer.send (message 1)
  peer.send (PublishPacket "x" (ByteArray 10) --qos=1 --retain=false --packet-id=2)
  peer.send (message 3)
  3.repeat: expect-ack peer it + 1
  expect-equals #[1] client.receive.payload
  expect-equals #[3] client.receive.payload
  expect-equals 1 client.dropped-messages
  client.close --force
  client.wait-closed

messages-larger-than-a-packet-are-dropped:
  peer := Peer --wire=(Wire --max-packet-size=100_000)
  client := new-client [peer]
  client.start
  peer.accept
  client.wait-connected
  3.repeat: | qos/int |
    peer.send (PublishPacket "x" (ByteArray 50_000) --qos=qos --retain=false --packet-id=(qos > 0 ? qos : null))
  expect-ack peer 1
  received := peer.receive as PubRecPacket
  peer.send (PubRelPacket --packet-id=received.packet-id)
  expect-equals 2 (peer.receive as PubCompPacket).packet-id
  peer.send (message 3)
  expect-equals #[3] client.receive.payload
  expect-equals 3 client.dropped-messages
  client.close --force
  client.wait-closed

// The client gets no complete packet for longer than its keep-alive.
slow-message-keeps-the-connection:
  peer := Peer --wire=(Wire --max-packet-size=100_000)
  client := new-client [peer] --keep-alive=(Duration --s=1)
  client.start
  peer.accept
  client.wait-connected
  bytes := (Wire).encode (PublishPacket "x" (ByteArray 10_000) --qos=1 --retain=false --packet-id=1)
  for i := 0; i < bytes.size; i += 2_000:
    peer.send-bytes bytes[i..min bytes.size i + 2_000]
    sleep --ms=500
  while true:
    packet := peer.receive
    if packet is PubAckPacket: break
    // The peer doesn't answer.
    expect packet is PingReqPacket
  expect-equals "online" client.connection-state
  client.close --force
  client.wait-closed

acknowledgments-around-a-full-inbox:
  peer := Peer
  client := new-client [peer] --max-incoming=1
  client.start
  peer.accept
  client.wait-connected
  first := client.publish "y" #[1]
  second := client.publish "y" #[2]
  first-id := (peer.receive as PublishPacket).packet-id
  second-id := (peer.receive as PublishPacket).packet-id
  // An acknowledgment doesn't need room in the inbox.
  peer.send (message 1)
  peer.send (PubAckPacket --packet-id=first-id)
  first.wait
  // It is only delayed if it is behind a message without room.
  peer.send (message 2)
  peer.send (message 3)
  peer.send (PubAckPacket --packet-id=second-id)
  wait-for-unread peer 2
  expect-not second.is-complete
  2.repeat: expect-equals #[it + 1] client.receive.payload
  second.wait
  client.close --force
  client.wait-closed

operations-while-receiving:
  peer := Peer
  client := new-client [peer] --max-incoming=2
  client.start
  peer.accept
  client.wait-connected
  20.repeat: peer.send (message it + 1)
  receipts := []
  20.repeat:
    received := client.receive
    // A QoS 0 publish doesn't need an answer.
    (client.publish "y" received.payload --qos=0).wait
    receipts.add (client.publish "z" received.payload)
  // The peer answers only now.
  60.repeat:
    packet := peer.receive
    if packet is PublishPacket and (packet as PublishPacket).qos == 1:
      peer.send (PubAckPacket --packet-id=(packet as PublishPacket).packet-id)
  receipts.do: it.wait
  client.close --force
  client.wait-closed

close-wakes-the-paused-reader --force/bool:
  peer := Peer
  client := new-client [peer] --max-incoming=1
  client.start
  peer.accept
  client.wait-connected
  4.repeat: peer.send (message it + 1)
  wait-for-unread peer 2
  // From the task that receives.
  expect-equals #[1] client.receive.payload
  wait-for-unread peer 1
  client.close --force=force
  client.wait-closed
  // Messages that are in the inbox can still be received.
  expect-equals #[2] client.receive.payload
  expect-null client.receive
  // The message that the reader waited with isn't acknowledged. The broker sends it again.
  expect-ack peer 1
  expect-ack peer 2
  if not force: expect peer.receive is DisconnectPacket
  expect-null peer.receive

canceled-consumer-loses-nothing:
  peer := Peer
  client := new-client [peer] --max-incoming=1
  client.start
  peer.accept
  client.wait-connected
  consumer := task:: client.receive
  yield
  consumer.cancel
  3.repeat: peer.send (message it + 1)
  3.repeat: expect-equals #[it + 1] client.receive.payload
  client.close --force
  client.wait-closed

lost-connection-wakes-the-paused-reader:
  first := Peer
  second := Peer
  client := new-reconnecting-client [first, second] --max-incoming=1
  client.start
  first.accept
  client.wait-connected
  3.repeat: first.send (message it + 1)
  wait-for-unread first 1
  expect-ack first 1
  first.close
  // The paused reader doesn't see that the connection is gone, but writing fails.
  receipt := client.publish "y" #[9]
  second.accept --session-present
  replayed := second.receive as PublishPacket
  expect replayed.duplicate
  // The broker sends the messages again that weren't acknowledged.
  second.send (message 2 --duplicate)
  second.send (message 3)
  second.send (PubAckPacket --packet-id=replayed.packet-id)
  // The message that the first reader waited with isn't delivered twice.
  3.repeat: expect-equals #[it + 1] client.receive.payload
  expect-ack second 2
  expect-ack second 3
  receipt.wait
  client.close --force
  client.wait-closed

end-of-connection-behind-unread-messages:
  first := Peer
  second := Peer
  client := new-reconnecting-client [first, second] --max-incoming=1
  client.start
  first.accept
  client.wait-connected
  4.repeat: first.send (message it + 1 --qos=0)
  first.close
  // The messages that arrived before the end are still delivered.
  4.repeat: expect-equals #[it + 1] client.receive.payload
  second.accept
  client.wait-connected
  second.send (message 5)
  expect-equals #[5] client.receive.payload
  client.close --force
  client.wait-closed

several-consumers:
  peer := Peer
  client := new-client [peer] --max-incoming=2
  client.start
  peer.accept
  client.wait-connected
  seen := {}
  counts := [0, 0, 0]
  done := monitor.Semaphore
  counts.size.repeat: | index/int |
    task::
      while received := client.receive:
        expect-not (seen.contains received.payload[0])
        seen.add received.payload[0]
        counts[index]++
        sleep --ms=2
      done.up
  60.repeat: peer.send (message it + 1)
  60.repeat: expect-ack peer it + 1
  client.close
  counts.size.repeat: done.down
  client.wait-closed
  // Every message goes to one consumer, and no consumer starves.
  expect-equals 60 seen.size
  counts.do: expect it >= 10

// The answer to a ping is behind messages that the application hasn't taken yet.
slow-consumer-keeps-the-connection:
  peer := Peer
  connector := ScriptConnector
  client := new-client [peer] --max-incoming=1 --keep-alive=(Duration --s=1) --connector=connector
  client.start
  peer.accept
  client.wait-connected
  pings := 0
  peer-task := task --background::
    while packet := peer.receive:
      if packet is PingReqPacket:
        pings++
        peer.send PingRespPacket
  12.repeat: peer.send (message it + 1 --qos=0)
  12.repeat:
    expect-equals #[it + 1] client.receive.payload
    sleep --ms=250
  expect pings > 0
  expect-equals "online" client.connection-state
  expect-null client.last-connection-error
  client.close --force
  client.wait-closed

// The application waits for an acknowledgment that is behind unread messages.
stuck-consumer-gets-an-error:
  peers := List 2: Peer
  client := new-reconnecting-client peers --max-incoming=1 --keep-alive=(Duration --s=1)
  client.start
  result := monitor.Latch
  task::
    client.receive
    receipt := client.publish "y" #[9]
    result.set (catch: receipt.wait)
  // Something else is still sent, so the client doesn't need to send any pings.
  task --background::
    catch:
      while true:
        client.publish "z" #[] --qos=0
        sleep --ms=200
  peers.do: | peer/Peer |
    peer.accept --session-present
    3.repeat: peer.send (message it + 1 --qos=0)
    while packet := peer.receive:
      if packet is PublishPacket and (packet as PublishPacket).qos == 1:
        peer.send (PubAckPacket --packet-id=(packet as PublishPacket).packet-id)
    if peer == peers.first:
      // The first time, the client only connects again.
      failure := client.last-connection-error
      expect failure is mqtt.ConnectionError
      expect-equals "CONSUMER_STALLED" failure.kind
      expect-not result.has-value
  failure := result.get
  expect failure is mqtt.CapacityError
  expect-identical failure (catch: client.wait-closed)
  expect-equals #[2] client.receive.payload
  expect-identical failure (catch: client.receive)

default-limits-fit-together:
  options := mqtt.SessionOptions --client-id="test" --keep-alive=Duration.ZERO
  // By default, a single number is enough to allow larger messages.
  [null, 12_000].do: | max-packet-size/int? |
    peer := Peer
    connector := ScriptConnector
    connector.links.add peer.client-link
    client/mqtt.Client := max-packet-size
        ? mqtt.Client --connector=connector --options=options --max-packet-size=max-packet-size
        : mqtt.Client --connector=connector --options=options
    client.start
    peer.accept
    client.wait-connected
    limit := max-packet-size or 8_192
    // The client reserves 10 bytes for the header, the topic, and the packet ID.
    largest := ByteArray limit - 10
    receipt := client.publish "x" largest
    // The queue is full now.
    expect-throw DEADLINE-EXCEEDED-ERROR: with-timeout --ms=20: client.publish "x" #[1]
    peer.send (PubAckPacket --packet-id=(peer.receive as PublishPacket).packet-id)
    receipt.wait
    2.repeat: peer.send (PublishPacket "x" largest --qos=1 --retain=false --packet-id=it + 1)
    expect-ack peer 1
    // The second message waits, and is received nevertheless.
    2.repeat: expect-equals largest client.receive.payload
    expect-ack peer 2
    failure := catch: client.publish "x" (ByteArray limit)
    expect failure is mqtt.CapacityError
    client.close --force
    client.wait-closed

main:
  with-timeout --ms=20_000:
    burst-of-retained-messages
    full-inbox-pauses-the-reader
    full-inbox-counts-bytes
    messages-larger-than-the-inbox-are-dropped
    messages-larger-than-a-packet-are-dropped
    slow-message-keeps-the-connection
    acknowledgments-around-a-full-inbox
    operations-while-receiving
    close-wakes-the-paused-reader --no-force
    close-wakes-the-paused-reader --force
    canceled-consumer-loses-nothing
    lost-connection-wakes-the-paused-reader
    end-of-connection-behind-unread-messages
    several-consumers
    default-limits-fit-together
    slow-consumer-keeps-the-connection
    stuck-consumer-gets-an-error
