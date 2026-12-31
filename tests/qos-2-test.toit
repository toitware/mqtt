// Copyright (C) 2026 Toit contributors.
// Use of this source code is governed by a Zero-Clause BSD license that can
// be found in the tests/LICENSE file.

import expect show *
import mqtt
import mqtt.broker show *
import mqtt.packets show *
import mqtt.topic-qos show *
import .support.peer

/** Starts a client with a scripted broker for each of its connections. */
start-client peers/List --clean/bool=false --max-pending/int=20 -> mqtt.Client:
  connector := ScriptConnector
  peers.do: connector.links.add it.client-link
  client := mqtt.Client --connector=connector
      --options=(mqtt.SessionOptions --client-id="test" --clean-session=clean
          --max-pending=max-pending
          --keep-alive=Duration.ZERO)
      --retry=(mqtt.RetryPolicy --initial-delay=Duration.ZERO --maximum-delay=Duration.ZERO)
  client.start
  return client

message id/int payload/ByteArray --duplicate/bool=false -> PublishPacket:
  return PublishPacket "a" payload --qos=2 --retain=false --packet-id=id --duplicate=duplicate

client-publishes:
  peers := List 3: Peer
  client := start-client peers
  defer:
    client.close --force
    client.wait-closed
  peers[0].accept
  receipt := client.publish "a" #[1] --qos=2
  original := peers[0].receive as PublishPacket
  expect-equals 2 original.qos
  peers[0].close
  // The broker might not have the message. Send it again.
  peers[1].accept --session-present
  replay := peers[1].receive as PublishPacket
  expect replay.duplicate
  expect-equals original.packet-id replay.packet-id
  peers[1].send (PubRecPacket --packet-id=replay.packet-id)
  expect-equals replay.packet-id (peers[1].receive as PubRelPacket).packet-id
  expect-not receipt.is-complete
  peers[1].close
  // The broker has the message. Sending it again would duplicate it.
  peers[2].accept --session-present
  expect-equals replay.packet-id (peers[2].receive as PubRelPacket).packet-id
  peers[2].send (PubCompPacket --packet-id=replay.packet-id)
  receipt.wait

// The broker might have lost the message together with the session.
client-publishes-again-after-losing-the-session:
  peers := List 2: Peer
  client := start-client peers --clean
  defer:
    client.close --force
    client.wait-closed
  peers[0].accept
  receipt := client.publish "a" #[1] --qos=2
  original := peers[0].receive as PublishPacket
  peers[0].send (PubRecPacket --packet-id=original.packet-id)
  expect peers[0].receive is PubRelPacket
  peers[0].close
  peers[1].accept
  replay := peers[1].receive as PublishPacket
  expect-equals #[1] replay.payload
  peers[1].send (PubRecPacket --packet-id=replay.packet-id)
  expect peers[1].receive is PubRelPacket
  expect-not receipt.is-complete
  peers[1].send (PubCompPacket --packet-id=replay.packet-id)
  receipt.wait

client-receives:
  peers := List 3: Peer
  client := start-client peers
  defer:
    client.close --force
    client.wait-closed
  peers[0].accept
  peers[0].send (message 7 #[1])
  expect-equals 7 (peers[0].receive as PubRecPacket).packet-id
  peers[0].close
  // The broker didn't get the answer.
  peers[1].accept --session-present
  peers[1].send (message 7 #[1] --duplicate)
  expect peers[1].receive is PubRecPacket
  peers[1].send (PubRelPacket --packet-id=7)
  expect-equals 7 (peers[1].receive as PubCompPacket).packet-id
  // The identifier now stands for a different message.
  peers[1].send (message 7 #[2])
  expect peers[1].receive is PubRecPacket
  peers[1].close
  // The same is true after losing the session.
  peers[2].accept
  peers[2].send (message 7 #[3])
  expect peers[2].receive is PubRecPacket
  3.repeat: expect-equals #[it + 1] client.receive.payload

  // Answer everything, so that the broker doesn't wait forever.
  peers[2].send (PubRelPacket --packet-id=99)
  expect peers[2].receive is PubCompPacket
  peers[2].send (PubRecPacket --packet-id=99)
  expect peers[2].receive is PubRelPacket

connect listener/MemoryListener id/string -> Peer:
  peer := Peer
  listener.add peer.client-link
  peer.send
      ConnectPacket id --clean-session=false --username=null --password=null
          --keep-alive=Duration.ZERO
          --last-will=null
  expect peer.receive is ConnAckPacket
  return peer

barrier peer/Peer:
  peer.send PingReqPacket
  expect peer.receive is PingRespPacket

with-broker --limits/BrokerLimits=BrokerLimits [block]:
  listener := MemoryListener
  broker := Broker listener --limits=limits
  broker.start
  defer:
    broker.close
    broker.wait-closed
  block.call listener broker

broker-receives:
  with-broker --limits=(BrokerLimits --unreleased-per-session=1): | listener broker/Broker |
    subscriber := connect listener "subscriber"
    subscriber.send (SubscribePacket [TopicQos "a" --max-qos=0] --packet-id=1)
    subscriber.receive
    publisher := connect listener "publisher"
    publisher.send (message 7 #[1])
    expect publisher.receive is PubRecPacket
    publisher.close
    publisher = connect listener "publisher"
    publisher.send (message 7 #[1] --duplicate)
    expect publisher.receive is PubRecPacket
    publisher.send (PubRelPacket --packet-id=7)
    expect publisher.receive is PubCompPacket
    publisher.send (message 7 #[2])
    expect publisher.receive is PubRecPacket
    [#[1], #[2]].do: expect-equals it (subscriber.receive as PublishPacket).payload
    // The number of open handshakes is limited.
    publisher.send (message 8 #[3])
    expect-null publisher.receive
    barrier subscriber

broker-sends:
  with-broker: | listener broker/Broker |
    peer := connect listener "x"
    peer.send (SubscribePacket [TopicQos "a" --max-qos=2] --packet-id=1)
    expect-equals [2] (peer.receive as SubAckPacket).qos
    broker.publish "a" #[1, 2, 3] --qos=2
    original := peer.receive as PublishPacket
    peer.close
    peer = connect listener "x"
    replay := peer.receive as PublishPacket
    expect replay.duplicate
    expect-equals original.packet-id replay.packet-id
    expect-equals 3 broker.stats["payload-bytes"]
    peer.send (PubRecPacket --packet-id=replay.packet-id)
    expect peer.receive is PubRelPacket
    // The payload isn't needed anymore, but the handshake continues.
    expect-equals 0 broker.stats["payload-bytes"]
    expect-equals 1 broker.stats["deliveries"]
    peer.close
    peer = connect listener "x"
    expect-equals replay.packet-id (peer.receive as PubRelPacket).packet-id
    peer.send (PubCompPacket --packet-id=replay.packet-id)
    barrier peer
    expect-equals 0 broker.stats["deliveries"]
    // An acknowledgment for an earlier step.
    broker.publish "a" #[1] --qos=2
    peer.send (PubCompPacket --packet-id=(peer.receive as PublishPacket).packet-id)
    expect-null peer.receive

client-handles-answers:
  peer := Peer
  client := start-client [peer]
  defer:
    client.close --force
    client.wait-closed
  peer.accept
  receipt := client.publish "a" #[1] --qos=2
  id := (peer.receive as PublishPacket).packet-id
  // The broker can repeat its answer.
  2.repeat:
    peer.send (PubRecPacket --packet-id=id)
    expect-equals id (peer.receive as PubRelPacket).packet-id
  peer.send (PubCompPacket --packet-id=id)
  receipt.wait

connect-refused:
  refused := : | listener/MemoryListener id/string clean/bool |
    peer := Peer
    listener.add peer.client-link
    // The client can't encode the invalid packet.
    flags := clean ? 2 : 0
    peer.send-bytes #[0x10, 12 + id.size, 0, 4, 'M', 'Q', 'T', 'T', 4, flags, 0, 0, 0, id.size] + id.to-byte-array
    code := (peer.receive as ConnAckPacket).return-code
    expect-null peer.receive
    code
  with-broker --limits=(BrokerLimits --client-id-bytes=5): | listener _ |
    expect-equals ConnAckPacket.IDENTIFIER-REJECTED (refused.call listener "" false)
    expect-equals ConnAckPacket.IDENTIFIER-REJECTED (refused.call listener "123456" true)

main:
  with-timeout --ms=10_000:
    client-publishes
    client-publishes-again-after-losing-the-session
    client-receives
    broker-receives
    broker-sends
    client-handles-answers
    connect-refused
