// Copyright (C) 2026 Toit contributors.
// Use of this source code is governed by a Zero-Clause BSD license that can
// be found in the tests/LICENSE file.

import expect show *
import mqtt.broker show *
import mqtt.broker-state_ show BrokerState_
import mqtt.errors show CapacityError
import mqtt.link show Link Listener PacketConnection_
import mqtt.packets show *
import mqtt.last-will show *
import mqtt.topic-qos show *
import mqtt.wire_ show Wire
import .support.peer

connect listener/MemoryListener id/string --clean/bool=false --will/LastWill?=null -> Peer:
  peer := Peer
  listener.add peer.client-link
  send-connect peer id --clean=clean --will=will
  expect peer.receive is ConnAckPacket
  return peer

send-connect peer/Peer id/string --clean/bool=false --will/LastWill?=null -> none:
  peer.send (ConnectPacket id --clean-session=clean --username=null --password=null
      --keep-alive=Duration.ZERO
      --last-will=will)

subscribe peer/Peer filter/string:
  peer.send (SubscribePacket [TopicQos filter] --packet-id=1)
  ack := peer.receive as SubAckPacket
  expect-equals [1] ack.qos

/** Uses a ping as a barrier after the peer's previous packet was processed. */
barrier peer/Peer:
  peer.send PingReqPacket
  expect peer.receive is PingRespPacket

bounded-offline-delivery:
  listener := MemoryListener
  broker := Broker listener --limits=(BrokerLimits --queued-per-session=1 --payload-bytes=16)
  broker.start
  subscriber := connect listener "subscriber"
  subscribe subscriber "events/#"
  subscriber.send DisconnectPacket
  expect-null subscriber.receive
  publisher := connect listener "publisher" --clean
  publisher.send (PublishPacket "events/one" #[1, 2, 3] --qos=1 --retain=false --packet-id=1)
  expect publisher.receive is PubAckPacket
  expect-equals 1 broker.stats["deliveries"]
  expect-equals 3 broker.stats["payload-bytes"]

  // An offline subscriber with a full queue doesn't stop the publisher.
  publisher.send (PublishPacket "events/two" #[4] --qos=1 --retain=false --packet-id=2)
  expect publisher.receive is PubAckPacket
  expect-equals 1 broker.stats["deliveries"]
  expect-equals 1 broker.stats["dropped-messages"]

  subscriber = connect listener "subscriber"
  message := subscriber.receive as PublishPacket
  expect-equals #[1, 2, 3] message.payload
  expect message.packet-id != 0
  subscriber.send (PubAckPacket --packet-id=message.packet-id)
  barrier subscriber
  expect-equals 0 broker.stats["payload-bytes"]
  broker.close
  broker.wait-closed

// Publishers have to wait for a subscriber that is only slow, but not for one that is stuck.
only-working-subscribers-stop-publishers:
  listener := MemoryListener
  broker := Broker listener
      --limits=(BrokerLimits --queued-per-session=2 --write-timeout=(Duration --ms=100))
  broker.start
  subscriber := connect listener "subscriber" --clean
  subscribe subscriber "a"
  // The time without messages doesn't count.
  sleep --ms=150
  2.repeat: broker.publish "a" #[it]
  expect (catch: broker.publish "a" #[2]) is CapacityError
  first := subscriber.receive as PublishPacket
  sleep --ms=60
  subscriber.send (PubAckPacket --packet-id=first.packet-id)
  subscriber.receive
  barrier subscriber
  broker.publish "a" #[2]
  sleep --ms=60
  expect (catch: broker.publish "a" #[3]) is CapacityError
  sleep --ms=60
  broker.publish "a" #[3]
  expect-equals 1 broker.stats["dropped-messages"]
  broker.close
  broker.wait-closed

// The budgets that all sessions share are also not only for offline clients.
offline-messages-make-room:
  [BrokerLimits --deliveries=3, BrokerLimits --payload-bytes=3].do: | limits/BrokerLimits |
    listener := MemoryListener
    broker := Broker listener --limits=limits
    broker.start
    ["offline", "other"].do:
      offline := connect listener it
      subscribe offline "$it/#"
      offline.send DisconnectPacket
      expect-null offline.receive
    broker.publish "other/a" #[9]
    2.repeat: broker.publish "offline/a" #[it]
    online := connect listener "online" --clean
    subscribe online "b"
    // No client gets a message with QoS 0 at the expense of others.
    broker.publish "b" #[7] --qos=0
    expect-equals 1 broker.stats["dropped-messages"]
    broker.publish "b" #[8]
    message := online.receive as PublishPacket
    expect-equals #[8] message.payload
    expect-equals 2 broker.stats["dropped-messages"]
    // An impossible message doesn't drop others.
    if limits.payload-bytes == 3:
      expect (catch: broker.publish "b" (ByteArray 4)) is CapacityError
    expect-equals 2 broker.stats["dropped-messages"]
    online.send (PubAckPacket --packet-id=message.packet-id)
    barrier online
    // The session with the most messages lost its newest one.
    ["offline", "other"].do:
      offline := connect listener it
      message = offline.receive as PublishPacket
      expect-equals (it == "other" ? #[9] : #[0]) message.payload
      offline.send (PubAckPacket --packet-id=message.packet-id)
      barrier offline
    expect-equals 0 broker.stats["deliveries"]
    broker.close
    broker.wait-closed

retained-filter-and-reference-counts:
  listener := MemoryListener
  broker := Broker listener
  broker.start
  broker.publish "a/b" #[42] --retain
  peer := connect listener "subscriber"
  // SUBACK and retained PUBLISH may arrive in either order.
  peer.send (SubscribePacket [TopicQos "a/#"] --packet-id=1)
  message/PublishPacket? := null
  2.repeat:
    packet := peer.receive
    if packet is PublishPacket: message = packet as PublishPacket
    else: expect packet is SubAckPacket
  expect-not-null message
  expect message.retain
  peer.send (PubAckPacket --packet-id=message.packet-id)
  barrier peer
  expect-equals 1 broker.stats["payload-bytes"]
  broker.publish "a/b" #[] --retain
  empty := peer.receive as PublishPacket
  peer.send (PubAckPacket --packet-id=empty.packet-id)
  barrier peer
  expect-equals 0 broker.stats["retained"]
  expect-equals 0 broker.stats["payload-bytes"]
  broker.close
  broker.wait-closed

malformed-client-does-not-stop-broker:
  listener := MemoryListener
  broker := Broker listener
  broker.start
  bad := connect listener "bad" --clean
  bad.send-bytes #[0xc1, 0]
  expect-null bad.receive
  good := connect listener "good" --clean
  barrier good
  expect-equals 1 broker.stats["client-errors"]
  broker.close
  broker.wait-closed

session-capacity-and-expiry:
  listener := MemoryListener
  broker := Broker listener --limits=(BrokerLimits --sessions=1)
  broker.start
  old := connect listener "old"
  old.send DisconnectPacket
  expect-null old.receive
  rejected := Peer
  listener.add rejected.client-link
  rejected.send (ConnectPacket "new" --clean-session=false --username=null --password=null
      --keep-alive=Duration.ZERO
      --last-will=null)
  expect-equals ConnAckPacket.SERVER-UNAVAILABLE (rejected.receive as ConnAckPacket).return-code
  expect-null rejected.receive
  expect-equals 1 broker.stats["sessions"]
  broker.expire-sessions --now=(Time.monotonic-us + (Duration --h=2).in-us)
  fresh := connect listener "new"
  barrier fresh
  broker.close
  broker.wait-closed

// A rejected reconnect must not make the session look like it expired long ago.
rejected-reconnect-keeps-session:
  state := BrokerState_ (BrokerLimits --payload-bytes=1 --session-expiry=(Duration --s=10))
      MemoryPayloadStore
  connection := PacketConnection_ (MemoryLink Pipe Pipe) Wire --write-timeout=(Duration --s=1)
  request := : | will/LastWill? |
    ConnectPacket "sensor" --clean-session=false --username=null --password=null
        --keep-alive=Duration.ZERO
        --last-will=will
  second := 1_000_000
  state.attach (request.call null) connection 0
  // The old connection is still open when the client connects again, but its will is too big.
  too-big := LastWill "status" #[1, 2] --qos=1
  failure := catch: state.attach (request.call too-big) connection 100 * second
  expect failure is CapacityError
  state.expire 109 * second
  expect-equals 1 state.stats["sessions"]
  attached := state.attach (request.call null) connection 109 * second
  expect attached.resumed
  // An unused session still expires.
  catch: state.attach (request.call too-big) connection 200 * second
  state.expire 210 * second
  expect-equals 0 state.stats["sessions"]

last-will-is-owned-and-released:
  listener := MemoryListener
  broker := Broker listener --limits=(BrokerLimits --payload-bytes=1)
  broker.start
  subscriber := connect listener "subscriber"
  subscribe subscriber "status"
  will := LastWill "status" #[9] --qos=1
  publisher := connect listener "publisher" --clean --will=will
  expect-equals 1 broker.stats["payload-bytes"]
  publisher.close
  message := subscriber.receive as PublishPacket
  expect-equals #[9] message.payload
  subscriber.send (PubAckPacket --packet-id=message.packet-id)
  barrier subscriber
  expect-equals 0 broker.stats["payload-bytes"]
  broker.close
  broker.wait-closed

connection-and-subscription-limits:
  listener := MemoryListener
  broker := Broker listener --limits=(BrokerLimits --connections=1 --subscriptions=1)
  broker.start
  peer := connect listener "owner" --clean
  subscribe peer "a/#"
  peer.send (SubscribePacket [TopicQos "b/#"] --packet-id=2)
  expect-equals [0x80] (peer.receive as SubAckPacket).qos
  rejected := Peer
  listener.add rejected.client-link
  send-connect rejected "other"
  expect-equals ConnAckPacket.SERVER-UNAVAILABLE (rejected.receive as ConnAckPacket).return-code
  expect-null rejected.receive
  // Only one connection can wait for its CONNECT packet.
  waiting := Peer
  listener.add waiting.client-link
  rejected = Peer
  listener.add rejected.client-link
  expect-null rejected.receive
  waiting.close
  broker.publish "a" #[7]
  publish := peer.receive as PublishPacket
  expect-equals #[7] publish.payload
  peer.send (PubAckPacket --packet-id=publish.packet-id)
  barrier peer
  broker.close
  broker.wait-closed

// Otherwise a client would have to wait until the broker notices that the old connection is gone.
full-broker-lets-a-client-replace-its-connection:
  listener := MemoryListener
  broker := Broker listener --limits=(BrokerLimits --connections=2)
  broker.start
  old := connect listener "a"
  connect listener "b"
  3.repeat:
    replacement := connect listener "a"
    expect-null old.receive
    barrier replacement
    old = replacement
  broker.close
  broker.wait-closed

replacement-connection-replays-unacknowledged-data:
  listener := MemoryListener
  broker := Broker listener
  broker.start
  old := connect listener "same-id"
  subscribe old "a"
  broker.publish "a" #[7]
  original := old.receive as PublishPacket
  replacement := connect listener "same-id"
  expect-null old.receive
  replay := replacement.receive as PublishPacket
  expect replay.duplicate
  expect-equals original.packet-id replay.packet-id
  replacement.send (PubAckPacket --packet-id=replay.packet-id)
  barrier replacement
  expect-equals 0 broker.stats["payload-bytes"]
  broker.close
  broker.wait-closed

// A subscriber that has nothing to acknowledge isn't stuck.
idle-subscriber-stops-publishers:
  listener := MemoryListener
  broker := Broker listener
      --limits=(BrokerLimits --deliveries=4 --write-timeout=(Duration --ms=500))
  broker.start
  idle := connect listener "idle" --clean
  subscribe idle "b"
  sleep --ms=600
  busy := connect listener "busy" --clean
  subscribe busy "a"
  4.repeat: broker.publish "a" #[it]
  expect (catch: broker.publish "b" #[9]) is CapacityError
  expect-equals 0 broker.stats["dropped-messages"]
  broker.close
  broker.wait-closed

// Dropping messages for others must help. Here retained messages need most of the room.
rejected-messages-do-not-drop-others:
  listener := MemoryListener
  broker := Broker listener --limits=(BrokerLimits --payload-bytes=1000 --packet-bytes=1000)
  broker.start
  broker.publish "retained" (ByteArray 700) --retain
  ["offline", "other"].do:
    offline := connect listener it
    subscribe offline "q"
    offline.send DisconnectPacket
    expect-null offline.receive
  2.repeat: broker.publish "q" (ByteArray 50)
  online := connect listener "online" --clean
  subscribe online "big"

  expect (catch: broker.publish "big" (ByteArray 500)) is CapacityError
  rejected := Peer
  listener.add rejected.client-link
  rejected.send
      ConnectPacket "will" --clean-session --username=null --password=null
          --keep-alive=Duration.ZERO
          --last-will=(LastWill "w" (ByteArray 500) --qos=1)
  expect-equals 3 (rejected.receive as ConnAckPacket).return-code
  expect-equals 4 broker.stats["deliveries"]
  expect-equals 0 broker.stats["dropped-messages"]

  // One payload has to go. It's gone when both sessions have lost it.
  broker.publish "big" (ByteArray 250)
  expect-equals (ByteArray 250) (online.receive as PublishPacket).payload
  expect-equals 2 broker.stats["dropped-messages"]
  expect-equals 1000 broker.stats["payload-bytes"]
  broker.close
  broker.wait-closed

/** Gets a client while the broker is closing. */
class LateListener implements Listener:
  peer/Peer
  is-closed/bool := false
  constructor .peer:
  accept -> Link?:
    if is-closed: return null
    // Doesn't react to a cancelation, only to $close.
    critical-do: while not is-closed: sleep --ms=1
    return peer.client-link
  close -> none: is-closed = true

closing-while-a-client-connects:
  peer := Peer
  broker := Broker (LateListener peer)
  broker.start
  sleep --ms=10
  broker.close
  expect peer.client-link.outgoing.closed

// The new message only needs the room of the old one.
retained-messages-can-be-replaced:
  broker := Broker MemoryListener --limits=(BrokerLimits --payload-bytes=10)
  broker.start
  [6, 10, 1, 10].do: | size/int |
    broker.publish "state" (ByteArray size) --retain
    expect-equals size broker.stats["payload-bytes"]
  expect (catch: broker.publish "other" #[1] --retain) is CapacityError
  expect (catch: broker.publish "state" (ByteArray 11) --retain) is CapacityError
  expect-equals 10 broker.stats["payload-bytes"]
  broker.publish "state" #[] --retain
  expect-equals 0 broker.stats["payload-bytes"]
  broker.close

class BreakingLink implements Link:
  wrapped/Link
  is-broken := false
  constructor .wrapped:
  read -> ByteArray?: return wrapped.read
  write bytes/ByteArray -> int:
    if is-broken: throw "BROKEN"
    return wrapped.write bytes
  close -> none: wrapped.close

/** A message for a client that is just disconnecting isn't a failure. */
disconnect-while-writing-fails:
  listener := MemoryListener
  broker := Broker listener
  broker.start
  peer := Peer
  link := BreakingLink peer.client-link
  listener.add link
  send-connect peer "a" --clean
  expect peer.receive is ConnAckPacket
  subscribe peer "x"
  link.is-broken = true
  broker.publish "x" #[1] --qos=0
  peer.send DisconnectPacket
  expect-null peer.receive
  sleep --ms=10
  expect-equals 0 broker.stats["client-errors"]
  broker.close

main:
  with-timeout --ms=5_000:
    disconnect-while-writing-fails
    bounded-offline-delivery
    only-working-subscribers-stop-publishers
    idle-subscriber-stops-publishers
    offline-messages-make-room
    retained-messages-can-be-replaced
    closing-while-a-client-connects
    rejected-messages-do-not-drop-others
    retained-filter-and-reference-counts
    malformed-client-does-not-stop-broker
    session-capacity-and-expiry
    rejected-reconnect-keeps-session
    last-will-is-owned-and-released
    connection-and-subscription-limits
    full-broker-lets-a-client-replace-its-connection
    replacement-connection-replays-unacknowledged-data
