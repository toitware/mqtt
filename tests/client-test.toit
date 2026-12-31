// Copyright (C) 2026 Toit contributors.
// Use of this source code is governed by a Zero-Clause BSD license that can
// be found in the tests/LICENSE file.

import expect show *
import monitor
import mqtt.client show *
import mqtt.session-options show *
import mqtt.link show Link
import mqtt.packets show *
import mqtt.errors show *
import mqtt.retry show *
import .support.peer

new-client connector/ScriptConnector --limit/int=4 -> Client:
  return Client --connector=connector
      --options=(SessionOptions --client-id="test" --keep-alive=Duration.ZERO --max-pending=limit)
      --retry=(RetryPolicy --initial-delay=Duration.ZERO --maximum-delay=Duration.ZERO --attempts=2)

publish-completes-on-ack:
  peer := Peer --fragmented
  connector := ScriptConnector
  connector.links.add peer.client-link
  client := new-client connector
  client.start
  peer.accept
  client.wait-connected
  payload := #[1, 2, 3]
  receipt := client.publish "sensor" payload
  payload[0] = 99
  packet := peer.receive as PublishPacket
  expect-equals #[1, 2, 3] packet.payload
  expect-not receipt.is-complete
  peer.send (PubAckPacket --packet-id=packet.packet-id)
  receipt.wait
  client.close
  expect peer.receive is DisconnectPacket
  client.wait-closed

reconnect-replays-and-restores:
  first := Peer
  second := Peer
  connector := ScriptConnector
  connector.links.add first.client-link
  connector.links.add second.client-link
  client := new-client connector
  client.start
  first.accept
  client.wait-connected
  subscribed := client.subscribe "events/#"
  subscription := first.receive as SubscribePacket
  first.send (SubAckPacket --packet-id=subscription.packet-id --qos=[1])
  subscribed.wait
  receipt := client.publish "sensor" #[42]
  original := first.receive as PublishPacket
  first.close
  second.accept --no-session-present
  replay := second.receive as PublishPacket
  expect replay.duplicate
  expect-equals original.packet-id replay.packet-id
  expect-equals #[42] replay.payload
  restored := second.receive as SubscribePacket
  expect-equals "events/#" restored.topics.first.topic
  second.send (SubAckPacket --packet-id=restored.packet-id --qos=[1])
  second.send (PubAckPacket --packet-id=replay.packet-id)
  receipt.wait
  client.close --force
  client.wait-closed

close-wakes-producers-and-receivers:
  peer := Peer
  connector := ScriptConnector
  connector.links.add peer.client-link
  client := new-client connector --limit=1
  client.start
  peer.accept
  client.wait-connected
  first := client.publish "sensor" #[1]
  peer.receive
  blocked := Completion_
  entered := monitor.Latch
  task::
    entered.set true
    failure := catch: client.publish "sensor" #[2]
    blocked.complete --failure=failure
  entered.get
  client.close --force
  client.wait-closed
  expect-not-null (catch: first.wait)
  expect-not-null (catch: blocked.wait)
  expect-null client.receive

wrong-ack-fails-every-observer:
  peer := Peer
  connector := ScriptConnector
  connector.links.add peer.client-link
  client := new-client connector
  client.start
  peer.accept
  client.wait-connected
  receipt := client.publish "sensor" #[1]
  sent := peer.receive as PublishPacket
  peer.send (UnsubAckPacket --packet-id=sent.packet-id)
  failure := catch: client.wait-closed
  expect failure is ProtocolError
  expect-identical failure (catch: receipt.wait)
  expect-identical failure (catch: client.receive)
  expect-identical failure (catch: client.wait-closed)

// The broker still has the earlier subscription.
rejected-change-keeps-the-subscription:
  first := Peer
  second := Peer
  connector := ScriptConnector
  connector.links.add first.client-link
  connector.links.add second.client-link
  client := Client --connector=connector
      --options=(SessionOptions --client-id="test" --clean-session --keep-alive=Duration.ZERO)
      --retry=(RetryPolicy --initial-delay=Duration.ZERO --maximum-delay=Duration.ZERO)
  client.start
  first.accept
  subscribe := : | qos/int answer/int |
    receipt := client.subscribe "a" --max-qos=qos
    sent := first.receive as SubscribePacket
    first.send (SubAckPacket --packet-id=sent.packet-id --qos=[answer])
    catch: receipt.wait
  subscribe.call 1 1
  subscribe.call 2 0x80
  first.close
  second.accept
  restored := second.receive as SubscribePacket
  expect-equals "a" restored.topics.first.topic
  expect-equals 1 restored.topics.first.max-qos
  client.close --force

subscription-rejection-is-local:
  peer := Peer
  connector := ScriptConnector
  connector.links.add peer.client-link
  client := new-client connector
  client.start
  peer.accept
  client.wait-connected
  receipt := client.subscribe "forbidden"
  sent := peer.receive as SubscribePacket
  peer.send (SubAckPacket --packet-id=sent.packet-id --qos=[0x80])
  expect-not-null (catch: receipt.wait)
  still-alive := client.publish "sensor" #[] --qos=0
  expect peer.receive is PublishPacket
  still-alive.wait
  client.close --force
  client.wait-closed

partial-payload-is-not-delivered:
  first := Peer
  second := Peer
  connector := ScriptConnector
  connector.links.add first.client-link
  connector.links.add second.client-link
  client := new-client connector
  client.start
  first.accept
  client.wait-connected
  first.send-bytes #[0x32, 8, 0, 1, 'x', 0, 7, 42]
  first.close
  second.accept
  client.wait-connected
  // A complete message from the new connection is the first delivered message.
  second.send (PublishPacket "x" #[2] --qos=1 --retain=false --packet-id=8)
  message := client.receive
  expect-equals #[2] message.payload
  ack := second.receive as PubAckPacket
  expect-equals 8 ack.packet-id
  // The first connection never received an acknowledgement.
  expect-null first.receive
  client.close --force
  client.wait-closed

close-before-start:
  client := new-client ScriptConnector
  client.close
  client.wait-closed
  expect-null client.receive

/** Fails the write with the given number. */
class FailingLink implements Link:
  link/Link
  remaining/int := ?
  constructor .link --failing/int: remaining = failing
  read -> ByteArray?: return link.read
  write bytes/ByteArray -> int:
    remaining--
    if remaining == 0: throw "RESET"
    return link.write bytes
  close -> none: link.close

/**
The broker loses the session, and the connection ends before the client could restore all
  subscriptions. The broker then has a session, but an incomplete one.
*/
interrupted-restore-is-repeated:
  // Either the first SUBSCRIBE can't be sent, or CONNACK is lost.
  [true, false].do: | has-connack/bool |
    peers := List 3: Peer
    connector := ScriptConnector
    connector.links.add peers[0].client-link
    connector.links.add (has-connack ? (FailingLink peers[1].client-link --failing=2) : peers[1].client-link)
    connector.links.add peers[2].client-link
    client := new-client connector
    client.start
    first := peers[0]
    first.accept
    filters := ["events/#", "other/#"]
    filters.do: | filter/string |
      receipt := client.subscribe filter
      sent := first.receive as SubscribePacket
      first.send (SubAckPacket --packet-id=sent.packet-id --qos=[1])
      receipt.wait
    first.close
    if has-connack:
      peers[1].accept --no-session-present
    else:
      peers[1].receive
      peers[1].close
    third := peers[2]
    third.accept --session-present
    restored := {}
    2.repeat:
      packet := third.receive as SubscribePacket
      restored.add packet.topics.first.topic
      third.send (SubAckPacket --packet-id=packet.packet-id --qos=[1])
    filters.do: expect (restored.contains it)
    client.close --force
    client.wait-closed

/** Neither of the two requests may come back when the broker loses the session. */
rejected-requests-are-forgotten:
  first := Peer
  second := Peer
  connector := ScriptConnector
  connector.links.add first.client-link
  connector.links.add second.client-link
  client := new-client connector
  client.start
  first.accept
  receipts := List 2: client.subscribe "denied"
  packets := List 2: first.receive
  packets.do: first.send (SubAckPacket --packet-id=it.packet-id --qos=[0x80])
  receipts.do: | receipt | expect-not-null (catch: receipt.wait)
  first.close
  second.accept --no-session-present
  client.wait-connected
  receipt := client.publish "a" "b"
  sent := second.receive as PublishPacket
  second.send (PubAckPacket --packet-id=sent.packet-id)
  receipt.wait
  client.close --force
  client.wait-closed

/** An UNSUBSCRIBE that is sent again must not remove the subscription that came after it. */
subscribing-again-survives-reconnects:
  peers := List 3: Peer
  connector := ScriptConnector
  peers.do: connector.links.add it.client-link
  client := Client --connector=connector
      --retry=(RetryPolicy --initial-delay=Duration.ZERO)
      --options=(SessionOptions --client-id="c" --keep-alive=Duration.ZERO)
  client.start
  peers[0].accept
  receipts := [client.subscribe "a"]
  peers[0].send (SubAckPacket --packet-id=peers[0].receive.packet-id --qos=[1])
  receipts[0].wait
  receipts = [client.unsubscribe "a", client.subscribe "a"]
  2.repeat: peers[0].receive
  peers[0].close

  peers[1].accept --session-present
  peers[1].send (UnsubAckPacket --packet-id=(peers[1].receive as UnsubscribePacket).packet-id)
  peers[1].send (SubAckPacket --packet-id=(peers[1].receive as SubscribePacket).packet-id --qos=[1])
  receipts.do: it.wait
  peers[1].close

  peers[2].accept
  restored := with-timeout --ms=2_000: peers[2].receive as SubscribePacket
  expect-equals "a" restored.topics.first.topic
  client.close --force

main:
  with-timeout --ms=5_000:
    publish-completes-on-ack
    reconnect-replays-and-restores
    interrupted-restore-is-repeated
    subscribing-again-survives-reconnects
    rejected-requests-are-forgotten
    close-wakes-producers-and-receivers
    wrong-ack-fails-every-observer
    subscription-rejection-is-local
    rejected-change-keeps-the-subscription
    partial-payload-is-not-delivered
    close-before-start
