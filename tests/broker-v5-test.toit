// Copyright (C) 2026 Toit contributors.
// Use of this source code is governed by a Zero-Clause BSD license that can
// be found in the tests/LICENSE file.

import expect show *
import mqtt.broker as v3
import mqtt.last-will show LastWill
import mqtt.packets show *
import mqtt.properties show *
import mqtt.reason show *
import mqtt.topic-qos show *
import mqtt.v5-broker show *
import mqtt.wire show Wire
import mqtt.wire-v5 show WireV5
import .support.peer

with-broker --limits/BrokerLimits=BrokerLimits --authenticate/Lambda?=null [block] -> none:
  listener := MemoryListener
  broker := Broker listener --limits=limits --authenticate=authenticate
  broker.start
  defer:
    broker.close
    broker.wait-closed
  block.call listener broker

/** Sends a CONNECT packet, without waiting for the answer. */
request listener/MemoryListener id/string --properties/Map={:} --clean/bool=false --will/LastWill?=null
    --keep-alive/Duration=Duration.ZERO -> Peer:
  peer := Peer --wire=(WireV5 --max-packet-size=16_384)
  listener.add peer.client-link
  peer.send
      ConnectPacket id --clean-session=clean --username=null --password=null
          --keep-alive=keep-alive
          --last-will=will
          --properties=(Properties.from-map properties)
  return peer

connect listener/MemoryListener id/string --properties/Map={:} --clean/bool=false --will/LastWill?=null -> Peer:
  peer := request listener id --properties=properties --clean=clean --will=will
  expect-equals 0 (peer.receive as ConnAckPacket).return-code
  return peer

connect-v3 listener/MemoryListener id/string -> Peer:
  peer := Peer
  listener.add peer.client-link
  peer.send
      ConnectPacket id --clean-session --username=null --password=null --keep-alive=Duration.ZERO
          --last-will=null
  expect-equals 0 (peer.receive as ConnAckPacket).return-code
  return peer

subscribe peer/Peer entry/TopicQos --id/int?=null -> int:
  peer.send
      SubscribePacket [entry] --packet-id=1
          --properties=(id and Properties.from-map {Properties.SUBSCRIPTION-ID: id})
  return (peer.receive as SubAckPacket).qos.first

/** Uses a ping as a barrier after the peer's previous packet was processed. */
barrier peer/Peer:
  peer.send PingReqPacket
  expect peer.receive is PingRespPacket

receive-publish peer/Peer --acknowledge/bool=true -> PublishPacket:
  result := peer.receive as PublishPacket
  if result.qos == 1 and acknowledge: peer.send (PubAckPacket --packet-id=result.packet-id)
  return result

connack-has-the-limits:
  with-broker --limits=(BrokerLimits --session-expiry=(Duration --s=100)): | listener _ |
    peer := request listener "" --properties={Properties.SESSION-EXPIRY: 0xffff_ffff}
    properties := (peer.receive as ConnAckPacket).properties
    expect-equals 100 properties[Properties.SESSION-EXPIRY]
    expect-equals 1 properties[Properties.MAXIMUM-QOS]
    expect-equals 0 properties[Properties.SHARED-AVAILABLE]
    expect-equals 4096 properties[Properties.MAXIMUM-PACKET-SIZE]
    expect-not-null properties[Properties.ASSIGNED-CLIENT-ID]

versions-exchange-messages:
  with-broker: | listener broker/Broker |
    old := connect-v3 listener "old"
    old.send (SubscribePacket [TopicQos "a"] --packet-id=1)
    old.receive
    new := connect listener "new"
    subscribe new (TopicQos "a") --id=9
    properties := Properties --content-type="text/plain" --user-properties=[UserProperty "k" "v"]
    new.send (PublishPacket "a" #[1] --qos=1 --retain=false --packet-id=5 --properties=properties)
    // The answer and the message can arrive in either order.
    message/PublishPacket? := null
    2.repeat:
      packet := new.receive
      if packet is PublishPacket: message = packet as PublishPacket
      else: expect-equals 0 (packet as PubAckPacket).reason-code
    new.send (PubAckPacket --packet-id=message.packet-id)
    expect-equals "text/plain" message.properties.content-type
    expect-equals [UserProperty "k" "v"] message.properties.user-properties
    expect-equals [9] message.properties[Properties.SUBSCRIPTION-ID]
    received := receive-publish old
    expect-equals #[1] received.payload
    expect-null received.properties
    barrier old

    old.send (PublishPacket "a" #[2] --qos=0 --retain=false --packet-id=null)
    message = receive-publish new
    expect-equals #[2] message.payload
    expect-equals [9] message.properties[Properties.SUBSCRIPTION-ID]
    receive-publish old
    // The properties are released together with the payload.
    barrier new
    barrier old
    expect-equals 0 broker.stats["payload-bytes"]

properties-use-the-payload-budget:
  with-broker --limits=(BrokerLimits --payload-bytes=20): | listener broker/Broker |
    peer := connect listener "x"
    big := Properties --content-type="0123456789012345"
    peer.send (PublishPacket "a" #[1, 2] --qos=1 --retain --packet-id=1 --properties=big)
    refused := peer.receive as PubAckPacket
    expect-equals ReasonCode.QUOTA-EXCEEDED refused.reason-code
    // The connection still works.
    peer.send (PublishPacket "a" #[1, 2] --qos=1 --retain --packet-id=2)
    expect-equals 0 (peer.receive as PubAckPacket).reason-code
    expect-equals 2 broker.stats["payload-bytes"]

subscription-options:
  with-broker: | listener broker/Broker |
    broker.publish "a" #[1] --retain
    peer := connect listener "x"
    // Never send retained messages, and don't send our own ones.
    options := 0b10_1100
    expect-equals 1 (subscribe peer (TopicQos "a" --max-qos=2 --options=options))
    peer.send (PublishPacket "a" #[2] --qos=0 --retain=false --packet-id=null)
    barrier peer
    // Retain as published.
    broker.publish "a" #[3] --retain
    message := receive-publish peer
    expect-equals #[3] message.payload
    expect message.retain
    // Retained messages, but only for a new subscription.
    subscribe peer (TopicQos "a" --options=0b1_0000)
    barrier peer
    broker.publish "a" #[4] --retain
    expect-not (receive-publish peer).retain
    peer.send (UnsubscribePacket ["a", "b"] --packet-id=2)
    expect-equals [0, 0x11] (peer.receive as UnsubAckPacket).reason-codes
    peer.send (SubscribePacket [TopicQos "a" --options=0b1_0000] --packet-id=1)
    kinds := List 2:
      packet := peer.receive
      if packet is PublishPacket: expect (packet as PublishPacket).retain
      packet.type
    expect (kinds.contains PublishPacket.TYPE)

receive-maximum-limits-deliveries:
  with-broker: | listener broker/Broker |
    peer := connect listener "x" --properties={Properties.RECEIVE-MAXIMUM: 1}
    subscribe peer (TopicQos "a")
    broker.publish "a" #[1]
    broker.publish "a" #[2]
    first := receive-publish peer --no-acknowledge
    barrier peer
    barrier peer
    peer.send (PubAckPacket --packet-id=first.packet-id)
    expect-equals #[2] (receive-publish peer).payload

large-messages-are-skipped:
  with-broker: | listener broker/Broker |
    peer := connect listener "x" --properties={Properties.MAXIMUM-PACKET-SIZE: 50}
    subscribe peer (TopicQos "a")
    broker.publish "a" (ByteArray 100)
    broker.publish "a" #[1]
    expect-equals #[1] (receive-publish peer).payload
    barrier peer
    expect-equals 0 broker.stats["deliveries"]

messages-expire:
  with-broker: | listener broker/Broker |
    peer := connect listener "x" --properties={Properties.SESSION-EXPIRY: 100}
    subscribe peer (TopicQos "a")
    peer.send DisconnectPacket
    expect-null peer.receive
    broker.publish "a" #[1] --retain --properties=(Properties --expiry=(Duration --s=1))
    broker.publish "a" #[2] --properties=(Properties --expiry=(Duration --s=100))
    sleep --ms=1_100
    // The timer has removed the retained message.
    expect-equals 0 broker.stats["retained"]
    peer = connect listener "x"
    message := receive-publish peer
    expect-equals #[2] message.payload
    // The time in the broker counts.
    expect 95 <= message.properties.expiry.in-s <= 99

sessions-expire:
  with-broker: | listener broker/Broker |
    // Without an expiry, the session ends with its connection.
    peer := connect listener "x"
    subscribe peer (TopicQos "a")
    peer.close
    peer = request listener "x"
    expect-not (peer.receive as ConnAckPacket).session-present
    peer.close

    peer = connect listener "y" --properties={Properties.SESSION-EXPIRY: 100}
    peer.close
    peer = request listener "y" --properties={Properties.SESSION-EXPIRY: 100}
    expect (peer.receive as ConnAckPacket).session-present
    // The client can change its mind when it disconnects.
    peer.send
        DisconnectPacket --properties=(Properties.from-map {Properties.SESSION-EXPIRY: 1})
    expect-null peer.receive
    sleep --ms=1_100
    expect-equals 0 broker.stats["sessions"]

wills-are-delayed:
  with-broker: | listener broker/Broker |
    subscriber := connect listener "subscriber"
    subscribe subscriber (TopicQos "status")
    delay := : Properties.from-map {Properties.WILL-DELAY: it, Properties.CONTENT-TYPE: "x"}
    expiry := {Properties.SESSION-EXPIRY: 100}
    will := LastWill "status" #[1] --qos=1 --properties=(delay.call 1)
    // The client is back in time.
    peer := connect listener "x" --properties=expiry --will=will
    peer.close
    peer = connect listener "x" --properties=expiry
    sleep --ms=1_100
    barrier subscriber
    peer.close
    // The client isn't back in time.
    peer = connect listener "x" --properties=expiry --will=will
    peer.close
    barrier subscriber
    message := receive-publish subscriber
    expect-equals #[1] message.payload
    expect-equals "x" message.properties.content-type
    expect-null message.properties[Properties.WILL-DELAY]
    // The end of the session is also the end of the delay.
    long := LastWill "status" #[2] --qos=1 --properties=(delay.call 100)
    peer = connect listener "x" --properties=expiry --will=long
    peer.close
    connect listener "x" --clean
    expect-equals #[2] (receive-publish subscriber).payload
    // A client can ask for its will.
    now := LastWill "status" #[3] --qos=1
    peer = connect listener "z" --will=now
    peer.send (DisconnectPacket --reason-code=ReasonCode.DISCONNECT-WITH-WILL)
    expect-equals #[3] (receive-publish subscriber).payload
    peer = connect listener "z" --will=now
    peer.send DisconnectPacket
    expect-null peer.receive
    barrier subscriber

clients-learn-why-they-are-disconnected:
  with-broker: | listener _ |
    farewell := : | peer/Peer |
      code := (peer.receive as DisconnectPacket).reason-code
      expect-null peer.receive
      code
    old := connect listener "x"
    connect listener "x"
    expect-equals ReasonCode.SESSION-TAKEN-OVER (farewell.call old)

    peer := connect listener "y"
    peer.send-bytes #[0x30, 6, 0, 0, 3, 0x23, 0, 1]
    expect-equals ReasonCode.TOPIC-ALIAS-INVALID (farewell.call peer)

    peer = connect listener "y"
    peer.send (SubscribePacket [TopicQos "\$share/group/a"] --packet-id=1)
    expect-equals ReasonCode.SHARED-SUBSCRIPTIONS-NOT-SUPPORTED (farewell.call peer)

    peer = request listener "y" --keep-alive=(Duration --s=1)
    peer.receive
    expect-equals ReasonCode.KEEP-ALIVE-TIMEOUT (farewell.call peer)

refused-clients-get-a-reason:
  refused := : | peer/Peer |
    code := (peer.receive as ConnAckPacket).return-code
    expect-null peer.receive
    code
  with-broker --authenticate=(:: it.client-id != "bad"): | listener _ |
    expect-equals ReasonCode.NOT-AUTHORIZED (refused.call (request listener "bad"))
    expect-equals ReasonCode.BAD-AUTHENTICATION-METHOD
        refused.call (request listener "x" --properties={Properties.AUTHENTICATION-METHOD: "SCRAM"})
    // A will with QoS 2.
    peer := Peer --wire=(WireV5 --max-packet-size=100)
    listener.add peer.client-link
    peer.send-bytes
        #[0x10, 21, 0, 4, 'M', 'Q', 'T', 'T', 5, 0x16, 0, 0, 0, 0, 1, 'c', 0, 0, 1, 'w', 0, 1, 9]
    expect-equals ReasonCode.QOS-NOT-SUPPORTED (refused.call peer)
    connect listener "good"
  with-broker --limits=(BrokerLimits --sessions=1): | listener _ |
    connect listener "x"
    expect-equals ReasonCode.QUOTA-EXCEEDED (refused.call (request listener "y"))

old-broker-refuses-mqtt-5:
  listener := MemoryListener
  broker := v3.Broker listener
  broker.start
  peer := request listener "x"
  expect-equals ReasonCode.UNSUPPORTED-PROTOCOL-VERSION (peer.receive as ConnAckPacket).return-code
  expect-null peer.receive
  broker.close
  broker.wait-closed

main:
  with-timeout --ms=20_000:
    connack-has-the-limits
    versions-exchange-messages
    properties-use-the-payload-budget
    subscription-options
    receive-maximum-limits-deliveries
    large-messages-are-skipped
    messages-expire
    sessions-expire
    wills-are-delayed
    clients-learn-why-they-are-disconnected
    refused-clients-get-a-reason
    old-broker-refuses-mqtt-5
