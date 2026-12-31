// Copyright (C) 2026 Toit contributors.
// Use of this source code is governed by a Zero-Clause BSD license that can
// be found in the tests/LICENSE file.

import expect show *
import mqtt.broker as v3
import mqtt.broker-state_ show BrokerState_
import mqtt.last-will show LastWill
import mqtt.packets show *
import mqtt.link show PacketConnection_
import mqtt.properties show *
import mqtt.reason show *
import mqtt.shared-subscriptions_ show SharedSubscriptions
import mqtt.topic-qos show *
import mqtt.v5-broker show *
import mqtt.wire_ show Wire
import mqtt.wire-v5_ show WireV5
import .support.peer

with-broker --limits/BrokerLimits=BrokerLimits --authenticate/Lambda?=null --authentication/Map={:}
    --max-topic-aliases/int=0 [block] -> none:
  listener := MemoryListener
  broker := Broker listener --limits=limits --authenticate=authenticate
      --authentication=authentication
      --max-topic-aliases=max-topic-aliases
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
    expect-null properties[Properties.MAXIMUM-QOS]
    expect-equals 64 properties[Properties.RECEIVE-MAXIMUM]
    expect-null properties[Properties.SHARED-AVAILABLE]
    expect-null properties[Properties.TOPIC-ALIAS-MAXIMUM]
    expect-null properties[Properties.AUTHENTICATION-METHOD]
    expect-equals 4096 properties[Properties.MAXIMUM-PACKET-SIZE]
    expect-not-null properties[Properties.ASSIGNED-CLIENT-ID]

// Even an authenticated client must not get the messages of another one.
sessions-belong-to-a-user:
  [false, true].do: | is-checked/bool |
    with-broker
        --authenticate=(is-checked ? (:: it.username != "mallory") : null)
        --authentication={"simple": :: AcceptAll}: | listener broker/Broker |
      code := : | username/string? method/string? |
        peer := Peer --wire=(WireV5 --max-packet-size=1000)
        listener.add peer.client-link
        peer.send
            ConnectPacket "x" --clean-session --username=username --password=null
                --keep-alive=Duration.ZERO
                --last-will=null
                --properties=(Properties.from-map {
                  Properties.SESSION-EXPIRY: 100,
                  Properties.AUTHENTICATION-METHOD: method,
                })
        (peer.receive as ConnAckPacket).return-code
      if is-checked:
        expect-equals 0 (code.call "alice" null)
        expect-equals ReasonCode.CLIENT-ID-NOT-VALID (code.call "bob" null)
        expect-equals ReasonCode.CLIENT-ID-NOT-VALID (code.call null null)
        // The username isn't checked.
        expect-equals ReasonCode.CLIENT-ID-NOT-VALID (code.call "alice" "simple")
        expect-equals ReasonCode.NOT-AUTHORIZED (code.call "mallory" null)
        expect-equals 0 (code.call "alice" null)
        broker.expire-sessions --now=(Time.monotonic-us + (Duration --h=2).in-us)
      else:
        // Nobody has checked who the clients are.
        expect-equals 0 (code.call "alice" "simple")
        expect-equals 0 (code.call "bob" "simple")

class AcceptAll implements Authentication:
  respond data/ByteArray? -> ByteArray?: return null
  result -> ByteArray?: return null

// A client must not be able to keep its connection longer than the broker wants.
idle-timeout-limits-the-keep-alive:
  with-broker --limits=(BrokerLimits --idle-timeout=(Duration --s=3)): | listener _ |
    [[0, 2], [1, null], [2, null], [3, 2], [0xffff, 2]].do: | entry/List |
      peer := request listener "x" --keep-alive=(Duration --s=entry[0])
      expect-equals entry[1] (peer.receive as ConnAckPacket).properties[Properties.SERVER-KEEP-ALIVE]
  with-broker --limits=(BrokerLimits --idle-timeout=(Duration --ms=50)): | listener _ |
    peer := request listener "x" --keep-alive=(Duration --s=0xffff)
    expect peer.receive is ConnAckPacket
    expect-equals ReasonCode.KEEP-ALIVE-TIMEOUT (peer.receive as DisconnectPacket).reason-code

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
    expect-equals 2 (subscribe peer (TopicQos "a" --max-qos=2 --options=options))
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

    ["\$share/a", "\$share//a", "\$share/a/", "\$share/+/a", "\$share/"].do: | filter/string |
      peer = connect listener "y"
      peer.send (SubscribePacket [TopicQos filter] --packet-id=1)
      expect-equals ReasonCode.PROTOCOL-ERROR (farewell.call peer)
    peer = connect listener "y"
    peer.send (SubscribePacket [TopicQos "\$share/group/a" --options=4] --packet-id=1)
    expect-equals ReasonCode.PROTOCOL-ERROR (farewell.call peer)

    peer = connect listener "y"
    peer.send (AuthPacket --reason-code=AuthPacket.REAUTHENTICATE --properties=Properties)
    expect-equals ReasonCode.PROTOCOL-ERROR (farewell.call peer)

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
    connect listener "good"
  with-broker --limits=(BrokerLimits --sessions=1): | listener _ |
    connect listener "x"
    expect-equals ReasonCode.QUOTA-EXCEEDED (refused.call (request listener "y"))

shared-subscriptions-take-turns:
  with-broker: | listener broker/Broker |
    broker.publish "a/x" #[0] --retain
    first := connect listener "first"
    second := connect listener "second"
    [first, second].do:
      expect-equals 1 (subscribe it (TopicQos "\$share/group/a/+") --id=3)
      barrier it  // There is no retained message.
    single := connect listener "single"
    subscribe single (TopicQos "\$share/other/a/#")
    // An old client doesn't know about shared subscriptions. It's a normal filter.
    old := connect-v3 listener "old"
    old.send (SubscribePacket [TopicQos "\$share/group/a/+"] --packet-id=1)
    old.receive
    4.repeat: broker.publish "a/x" #[it]
    messages := List 2: receive-publish first
    messages.add-all (List 2: receive-publish second)
    messages.do: expect-equals [3] it.properties[Properties.SUBSCRIPTION-ID]
    payloads := messages.map: it.payload[0]
    payloads.sort --in-place
    expect-equals [0, 1, 2, 3] payloads
    4.repeat: expect-equals #[it] (receive-publish single).payload
    [first, second, single, old].do: barrier it

    second.send (UnsubscribePacket ["\$share/group/a/+"] --packet-id=2)
    expect-equals [0] (second.receive as UnsubAckPacket).reason-codes
    2.repeat: broker.publish "a/x" #[it]
    2.repeat: expect-equals #[it] (receive-publish first).payload
    barrier second
    2.repeat: receive-publish single
    [first, single].do: barrier it
    expect-equals 0 broker.stats["deliveries"]

shared-messages-prefer-connected-clients:
  with-broker --limits=(BrokerLimits --queued-per-session=2): | listener broker/Broker |
    filter := TopicQos "\$share/group/a"
    expiry := {Properties.SESSION-EXPIRY: 100}
    offline := connect listener "offline" --properties=expiry
    subscribe offline filter
    offline.send DisconnectPacket
    expect-null offline.receive
    online := connect listener "online" --properties=expiry
    subscribe online filter
    2.repeat: broker.publish "a" #[it]
    received := List 2: receive-publish online --no-acknowledge
    // The connected client can't take more messages.
    2.repeat: broker.publish "a" #[2 + it]
    expect (catch: broker.publish "a" #[4]) is CapacityError
    received.do: online.send (PubAckPacket --packet-id=it.packet-id)
    barrier online
    offline = connect listener "offline" --properties=expiry
    2.repeat: expect-equals #[2 + it] (receive-publish offline).payload
    // If all members are offline, then nobody waits for them.
    [offline, online].do:
      it.send DisconnectPacket
      expect-null it.receive
    before := broker.stats["dropped-messages"]
    5.repeat: broker.publish "a" #[it]
    expect-equals 4 broker.stats["deliveries"]
    expect-equals before + 1 broker.stats["dropped-messages"]

shared-messages-survive-their-session:
  with-broker: | listener broker/Broker |
    filter := TopicQos "\$share/group/a" --max-qos=2
    first := connect listener "first"
    subscribe first filter
    broker.publish "a" #[1]
    broker.publish "a" #[2] --qos=2
    broker.publish "a" #[3] --qos=0
    3.repeat: receive-publish first --no-acknowledge
    second := connect listener "second"
    subscribe second filter
    first.close
    // The other client must not get the message with QoS 2, since it was sent already.
    message := receive-publish second
    expect-equals #[1] message.payload
    expect-not message.duplicate
    barrier second
    expect-equals 0 broker.stats["deliveries"]
    expect-equals 0 broker.stats["payload-bytes"]

topic-aliases:
  with-broker --max-topic-aliases=2: | listener broker/Broker |
    peer := request listener "x" --properties={Properties.TOPIC-ALIAS-MAXIMUM: 1}
    expect-equals 2 (peer.receive as ConnAckPacket).properties[Properties.TOPIC-ALIAS-MAXIMUM]
    subscribe peer (TopicQos "long/#" --max-qos=0)
    // Introduces the alias 2 and uses it.
    peer.send-bytes #[0x30, 13, 0, 6, 'l', 'o', 'n', 'g', '/', 'a', 3, 0x23, 0, 2, 1]
    peer.send-bytes #[0x30, 7, 0, 0, 3, 0x23, 0, 2, 2]
    peer.accept-aliases 1
    [1, 2].do:
      message := receive-publish peer
      expect-equals "long/a" message.topic
      expect-equals #[it] message.payload
    // Aliases belong to a connection.
    other := connect listener "y"
    other.send-bytes #[0x30, 7, 0, 0, 3, 0x23, 0, 2, 2]
    expect-equals ReasonCode.PROTOCOL-ERROR (other.receive as DisconnectPacket).reason-code

/** Asks for the double of a number. */
class DoubleAuthentication implements Authentication:
  challenge_/int? := null
  respond data/ByteArray? -> ByteArray?:
    if not challenge_:
      challenge_ = data[0]
      return data
    if data[0] != 2 * challenge_: throw "wrong answer"
    return null
  result -> ByteArray?: return #[0xff]

auth reason-code/int data/int --method/string="double" -> AuthPacket:
  return AuthPacket --reason-code=reason-code --properties=(auth-properties data --method=method)

auth-properties data/int --method/string="double" -> Properties:
  return Properties.from-map {
    Properties.AUTHENTICATION-METHOD: method,
    Properties.AUTHENTICATION-DATA: #[data],
  }

authentication-exchange:
  data := : | packet/Packet | packet.properties[Properties.AUTHENTICATION-DATA]
  with-broker --authentication={"double": :: DoubleAuthentication}: | listener broker/Broker |
    start := : request listener "x" --properties=(auth-properties it).values_
    peer/Peer := start.call 4
    challenge := peer.receive as AuthPacket
    expect-equals AuthPacket.CONTINUE challenge.reason-code
    expect-equals #[4] (data.call challenge)
    expect-equals 0 broker.stats["sessions"]
    peer.send (auth AuthPacket.CONTINUE 8)
    accepted := peer.receive as ConnAckPacket
    expect-equals 0 accepted.return-code
    expect-equals "double" accepted.properties[Properties.AUTHENTICATION-METHOD]
    expect-equals #[0xff] (data.call accepted)

    // Other packets are handled while the client authenticates again.
    peer.send (auth AuthPacket.REAUTHENTICATE 5)
    expect-equals #[5] (data.call peer.receive)
    barrier peer
    peer.send (auth AuthPacket.CONTINUE 10)
    success := peer.receive as AuthPacket
    expect-equals AuthPacket.SUCCESS success.reason-code
    expect-equals #[0xff] (data.call success)
    // There is no exchange anymore.
    peer.send (auth AuthPacket.CONTINUE 10)
    expect-equals ReasonCode.PROTOCOL-ERROR (peer.receive as DisconnectPacket).reason-code

    // Wrong answers.
    peer = start.call 4
    peer.receive
    peer.send (auth AuthPacket.CONTINUE 9)
    expect-equals ReasonCode.NOT-AUTHORIZED (peer.receive as ConnAckPacket).return-code
    expect-null peer.receive
    peer = start.call 4
    peer.receive
    peer.send (auth AuthPacket.CONTINUE 8)
    peer.receive
    peer.send (auth AuthPacket.REAUTHENTICATE 4)
    peer.receive
    peer.send (auth AuthPacket.CONTINUE 9)
    expect-equals ReasonCode.NOT-AUTHORIZED (peer.receive as DisconnectPacket).reason-code

    // The method can't change, and other packets are not allowed.
    [auth AuthPacket.CONTINUE 8 --method="other", PingReqPacket].do: | packet/Packet |
      peer = start.call 4
      peer.receive
      peer.send packet
      expect-equals ReasonCode.PROTOCOL-ERROR (peer.receive as ConnAckPacket).return-code
      expect-null peer.receive

    // Nobody can connect without the authentication.
    peer = request listener "y"
    expect-equals ReasonCode.NOT-AUTHORIZED (peer.receive as ConnAckPacket).return-code
    old := Peer
    listener.add old.client-link
    old.send
        ConnectPacket "old" --clean-session --username=null --password=null --keep-alive=Duration.ZERO
            --last-will=null
    expect-equals ConnAckPacket.NOT-AUTHORIZED (old.receive as ConnAckPacket).return-code

old-broker-refuses-mqtt-5:
  listener := MemoryListener
  broker := v3.Broker listener
  broker.start
  peer := request listener "x"
  expect-equals ReasonCode.UNSUPPORTED-PROTOCOL-VERSION (peer.receive as ConnAckPacket).return-code
  expect-null peer.receive
  broker.close
  broker.wait-closed

// Only the subscriber without room misses the message.
full-queues-drop-messages-with-qos-0:
  with-broker --limits=(BrokerLimits --queued-per-session=2): | listener broker/Broker |
    slow := connect listener "slow" --properties={Properties.RECEIVE-MAXIMUM: 1}
    slow.send
        SubscribePacket [TopicQos "a", TopicQos "b" --max-qos=0] --packet-id=1
    slow.receive
    2.repeat: broker.publish "a" #[it]
    receive-publish slow --no-acknowledge
    other := connect listener "other"
    subscribe other (TopicQos "b")
    broker.publish "b" #[1]
    expect-equals #[1] (receive-publish other).payload
    expect-equals 1 broker.stats["dropped-messages"]
    // This one must not be lost silently.
    expect (catch: broker.publish "a" #[2]) is CapacityError

expired-messages-free-their-memory:
  with-broker: | listener broker/Broker |
    peer := connect listener "x" --properties={Properties.SESSION-EXPIRY: 100}
    subscribe peer (TopicQos "a")
    peer.send DisconnectPacket
    expect-null peer.receive
    broker.publish "a" #[1, 2] --properties=(Properties --expiry=(Duration --s=1))
    broker.publish "a" #[3]
    expect-equals 2 broker.stats["deliveries"]
    sleep --ms=1_100
    expect-equals 1 broker.stats["deliveries"]
    expect-equals 1 broker.stats["payload-bytes"]

// A user of the broker might be able to guess a counter.
assigned-identifiers-are-random:
  with-broker: | listener _ |
    ids := List 2:
      peer := request listener ""
      (peer.receive as ConnAckPacket).properties[Properties.ASSIGNED-CLIENT-ID]
    expect ids[0].size > 30
    expect-not-equals ids[0][..30] ids[1][..30]

/** A store that sometimes doesn't have enough memory. */
class LowMemoryStore extends MemoryPayloadStore:
  fail-put := false
  fail-get := false
  put key/int bytes/ByteArray -> none:
    if fail-put: throw "ALLOCATION_FAILED"
    super key bytes
  get key/int -> ByteArray:
    if fail-get:
      fail-get = false
      throw "ALLOCATION_FAILED"
    return super key

low-memory-does-not-stop-the-broker:
  listener := MemoryListener
  store := LowMemoryStore
  broker := Broker listener --store=store
  broker.start
  defer:
    broker.close
    broker.wait-closed
  expiry := {Properties.SESSION-EXPIRY: 100}
  peer := connect listener "x" --properties=expiry
  subscribe peer (TopicQos "a")
  store.fail-put = true
  expect-equals "ALLOCATION_FAILED" (catch: broker.publish "a" #[1])
  store.fail-put = false
  expect-equals 0 broker.stats["payload-bytes"]
  store.fail-get = true
  broker.publish "a" #[2]
  // The message is still there for the next connection.
  while peer.receive: null
  peer = connect listener "x" --properties=expiry
  expect-equals #[2] (receive-publish peer).payload
  barrier peer
  expect-equals 0 broker.stats["payload-bytes"]

class FailingListener extends MemoryListener:
  failures := 3
  accept -> Link?:
    if failures > 0:
      failures--
      throw "Too many open files"
    return super

listener-can-recover:
  listener := FailingListener
  broker := Broker listener
  broker.start
  connect listener "x"
  expect-equals "Too many open files" broker.stats["last-client-error"]
  broker.close
  broker.wait-closed

first-packet-must-be-connect:
  with-broker: | listener broker/Broker |
    peer := Peer
    listener.add peer.client-link
    // The broker must not wait for the rest of the packet.
    peer.send-bytes #[0x82, 0x7f]
    expect-null peer.receive
    expect (broker.stats["last-client-error"]) is ProtocolError

// Packets get larger when the broker forwards them.
forwarded-messages-can-exceed-the-packet-limit:
  with-broker --limits=(BrokerLimits --packet-bytes=100): | listener broker/Broker |
    peer := connect listener "x"
    subscribe peer (TopicQos "a") --id=5
    old := connect-v3 listener "old"
    payload := ByteArray 93
    packet := PublishPacket "a" payload --qos=1 --retain=false --packet-id=1
    expect-equals 100 ((Wire --max-packet-size=100).encode packet).size
    old.send packet
    expect old.receive is PubAckPacket
    expect-equals payload (receive-publish peer).payload
    small := connect listener "small" --properties={Properties.MAXIMUM-PACKET-SIZE: 50}
    subscribe small (TopicQos "a")
    broker.publish "a" payload[..60]
    barrier small
    expect-equals 1 broker.stats["dropped-messages"]

overlapping-subscriptions:
  with-broker: | listener broker/Broker |
    peer := connect listener "x"
    subscribe peer (TopicQos "a/#" --max-qos=0) --id=1
    subscribe peer (TopicQos "a/b" --max-qos=1) --id=2
    broker.publish "a/b" #[1]
    message := receive-publish peer
    expect-equals 1 message.qos
    ids := message.properties[Properties.SUBSCRIPTION-ID]
    expect (ids.size == 2 and ids.contains 1 and ids.contains 2)
    barrier peer

shared-messages-with-qos-0:
  with-broker --limits=(BrokerLimits --queued-per-session=1): | listener broker/Broker |
    expiry := {Properties.SESSION-EXPIRY: 100}
    filter := TopicQos "\$share/group/a" --max-qos=0
    peer := connect listener "x" --properties=expiry
    peer.send (SubscribePacket [filter, TopicQos "b"] --packet-id=1)
    peer.receive
    broker.publish "b" #[1]
    receive-publish peer --no-acknowledge
    // The only member is full.
    broker.publish "a" #[2]
    expect-equals 1 broker.stats["dropped-messages"]
    peer.send DisconnectPacket
    expect-null peer.receive
    // Nobody stores messages with QoS 0 for clients that are offline.
    broker.publish "a" #[3]
    expect-equals 1 broker.stats["deliveries"]

shared-message-moves-before-it-was-sent:
  with-broker: | listener broker/Broker |
    filter := TopicQos "\$share/group/a" --max-qos=2 --options=0b1000
    first := connect listener "first" --properties={Properties.RECEIVE-MAXIMUM: 1}
    subscribe first filter
    broker.publish "a" #[1]
    receive-publish first --no-acknowledge
    broker.publish "a" #[2] --qos=2 --retain
    second := connect listener "second"
    subscribe second filter
    first.close
    payloads := List 2:
      message := receive-publish second
      expect-equals (message.payload == #[2]) message.retain
      if message.qos == 2:
        second.send (PubRecPacket --packet-id=message.packet-id)
      message.payload[0]
    payloads.sort --in-place
    expect-equals [1, 2] payloads

// A client that comes back with MQTT 3.1.1 has normal filters.
old-client-leaves-the-group:
  with-broker: | listener broker/Broker |
    filter := "\$share/group/a"
    peer := connect listener "x" --properties={Properties.SESSION-EXPIRY: 100}
    subscribe peer (TopicQos filter)
    peer.close
    old := Peer
    listener.add old.client-link
    old.send
        ConnectPacket "x" --clean-session=false --username=null --password=null --keep-alive=Duration.ZERO
            --last-will=null
    expect (old.receive as ConnAckPacket).session-present
    old.send (SubscribePacket [TopicQos filter] --packet-id=1)
    old.receive
    broker.publish "a" #[1]
    barrier old

sent-messages-do-not-expire:
  with-broker: | listener broker/Broker |
    peer := connect listener "x" --properties={Properties.SESSION-EXPIRY: 100}
    subscribe peer (TopicQos "a")
    broker.publish "a" #[1] --properties=(Properties --expiry=(Duration --s=1))
    first := receive-publish peer --no-acknowledge
    sleep --ms=1_100
    peer.close
    peer = connect listener "x" --properties={Properties.SESSION-EXPIRY: 100}
    again := receive-publish peer
    expect-equals first.packet-id again.packet-id
    expect again.duplicate

wills-follow-the-rules:
  with-broker: | listener broker/Broker |
    subscriber := connect listener "subscriber"
    subscribe subscriber (TopicQos "status")
    expiry := {Properties.SESSION-EXPIRY: 100}
    will := LastWill "status" #[1] --qos=1
    // A client can ask not to get its own messages.
    peer := connect listener "x" --properties=expiry --will=will
    subscribe peer (TopicQos "status" --options=0b100)
    peer.close
    receive-publish subscriber
    peer = connect listener "x" --properties=expiry
    barrier peer
    // A protocol error publishes the will, even if it is in a DISCONNECT packet.
    peer = connect listener "y" --will=will
    peer.send (DisconnectPacket --properties=(Properties.from-map {Properties.SESSION-EXPIRY: 10}))
    expect-equals ReasonCode.PROTOCOL-ERROR (peer.receive as DisconnectPacket).reason-code
    receive-publish subscriber

invalid-packets-of-clients:
  with-broker --limits=(BrokerLimits --client-id-bytes=5): | listener _ |
    peer := connect listener "x"
    peer.send
        PublishPacket "a" #[] --qos=0 --retain=false --packet-id=null
            --properties=(Properties.from-map {Properties.SUBSCRIPTION-ID: [1]})
    expect-equals ReasonCode.PROTOCOL-ERROR (peer.receive as DisconnectPacket).reason-code
    peer = request listener "x" --properties={Properties.AUTHENTICATION-DATA: #[1]}
    expect-equals ReasonCode.PROTOCOL-ERROR (peer.receive as ConnAckPacket).return-code
    peer = request listener "123456"
    expect-equals ReasonCode.CLIENT-ID-NOT-VALID (peer.receive as ConnAckPacket).return-code
    // Not even the CONNACK packet fits. Nothing else may be the first packet.
    peer = request listener "x" --properties={Properties.MAXIMUM-PACKET-SIZE: 5}
    expect-null peer.receive

/** A store that needs time to remove a payload, and sometimes doesn't have enough memory. */
class SlowStore extends MemoryPayloadStore:
  failures := 0
  delay := Duration.ZERO
  remove key/int -> none:
    if failures > 0:
      failures--
      throw "OUT_OF_MEMORY"
    sleep delay
    super key

interrupted-removal-leaks-nothing:
  store := SlowStore
  broker := Broker MemoryListener --store=store
  broker.start
  defer:
    broker.close
    broker.wait-closed
  broker.publish "a" #[1] --retain
  store.failures = 3
  broker.publish "a" #[] --retain
  expect-equals 0 broker.stats["payload-bytes"]
  // The deadline of the application doesn't interrupt the store.
  broker.publish "a" #[1] --retain
  store.delay = Duration --ms=20
  catch: with-timeout --ms=5: broker.publish "a" #[2, 3] --retain
  store.delay = Duration.ZERO
  broker.publish "a" #[] --retain
  expect-equals 0 broker.stats["payload-bytes"]
  expect-null broker.stats["failure"]

/** Runs out of memory after leaving a group. */
class FailingShares extends SharedSubscriptions:
  failures := 0
  remove session filter/string -> none:
    super session filter
    if failures-- > 0: throw "OUT_OF_MEMORY"

// The session must not continue without its shared subscription.
interrupted-end-of-session-is-finished-later:
  shares := FailingShares
  state := BrokerState_ BrokerLimits MemoryPayloadStore shares
  connection := PacketConnection_ (MemoryLink Pipe Pipe) (WireV5 --max-packet-size=1000)
      --write-timeout=(Duration --s=1)
  request := : | clean/bool |
    ConnectPacket "x" --clean-session=clean --username=null --password=null
        --keep-alive=Duration.ZERO
        --last-will=null
        --properties=(Properties.from-map {Properties.SESSION-EXPIRY: 100})
  filter := TopicQos "\$share/group/a"
  attached := state.attach (request.call false) connection 0
  state.subscribe attached.session attached.generation
      SubscribePacket [filter] --packet-id=1 --properties=Properties
      0
  shares.failures = 1
  expect-equals "OUT_OF_MEMORY" (catch: state.attach (request.call true) connection 1)
  attached = state.attach (request.call false) connection 2
  expect-not attached.resumed
  expect attached.session.subscriptions.is-empty

// The session must not look connected, since it would then never expire.
interrupted-connect-does-not-keep-the-session:
  state := BrokerState_ BrokerLimits MemoryPayloadStore SharedSubscriptions
  connection := PacketConnection_ (MemoryLink Pipe Pipe) (WireV5 --max-packet-size=1000)
      --write-timeout=(Duration --s=1)
  request := : | receive-maximum |
    ConnectPacket "x" --clean-session=false --username=null --password=null
        --keep-alive=Duration.ZERO
        --last-will=null
        --properties=(Properties.from-map {Properties.SESSION-EXPIRY: 100, Properties.RECEIVE-MAXIMUM: receive-maximum})
  attached := state.attach (request.call 1) connection 0
  state.detach attached.session attached.generation 0 --graceful
  // The wrong type stands for any failure near the end.
  expect-not-null (catch: state.attach (request.call "invalid") connection 1)
  expect-equals 1 state.stats["sessions"]
  state.expire 101_000_000
  expect-equals 0 state.stats["sessions"]

// The properties of messages need room in the store, too.
dropping-messages-with-properties:
  listener := MemoryListener
  broker := Broker listener --limits=(BrokerLimits --payload-bytes=100)
  broker.start
  offline := connect listener "offline" --properties={Properties.SESSION-EXPIRY: 100}
  subscribe offline (TopicQos "q")
  offline.send DisconnectPacket
  expect-null offline.receive
  broker.publish "q" #[1] --properties=(Properties --content-type=("x" * 60))
  online := connect listener "online" --clean
  subscribe online (TopicQos "big")
  broker.publish "big" (ByteArray 50)
  expect-equals 50 (online.receive as PublishPacket).payload.size
  expect-equals 1 broker.stats["dropped-messages"]
  broker.close

/** The client must not lose its connection, since it would send the message again on the next one. */
long-topic-with-an-alias:
  with-broker --max-topic-aliases=2: | listener broker/Broker |
    peer := connect listener "x"
    end := #[0, 7, 3, 0x23, 0, 1, 1]  // The packet identifier, the alias, and the payload.
    peer.send-bytes #[0x32, 0xb5, 2, 1, 44] + (ByteArray 300: 'x') + end
    expect-equals ReasonCode.QUOTA-EXCEEDED (peer.receive as PubAckPacket).reason-code
    // This one only has the alias.
    peer.send-bytes #[0x32, 9, 0, 0] + end
    expect-equals ReasonCode.QUOTA-EXCEEDED (peer.receive as PubAckPacket).reason-code
    peer.send-bytes #[0x32, 10, 0, 1, 'a'] + end
    expect-equals 0 (peer.receive as PubAckPacket).reason-code

puback-for-qos-2:
  with-broker: | listener broker/Broker |
    peer := connect listener "x"
    subscribe peer (TopicQos "a" --max-qos=2)
    broker.publish "a" #[1] --qos=2
    message := receive-publish peer --no-acknowledge
    peer.send (PubAckPacket --packet-id=message.packet-id)
    expect-equals ReasonCode.PROTOCOL-ERROR (peer.receive as DisconnectPacket).reason-code

main:
  with-timeout --ms=50_000:
    connack-has-the-limits
    sessions-belong-to-a-user
    idle-timeout-limits-the-keep-alive
    versions-exchange-messages
    properties-use-the-payload-budget
    subscription-options
    receive-maximum-limits-deliveries
    dropping-messages-with-properties
    large-messages-are-skipped
    messages-expire
    sessions-expire
    wills-are-delayed
    clients-learn-why-they-are-disconnected
    refused-clients-get-a-reason
    shared-subscriptions-take-turns
    shared-messages-prefer-connected-clients
    shared-messages-survive-their-session
    topic-aliases
    long-topic-with-an-alias
    puback-for-qos-2
    authentication-exchange
    old-broker-refuses-mqtt-5
    full-queues-drop-messages-with-qos-0
    expired-messages-free-their-memory
    assigned-identifiers-are-random
    low-memory-does-not-stop-the-broker
    listener-can-recover
    first-packet-must-be-connect
    forwarded-messages-can-exceed-the-packet-limit
    overlapping-subscriptions
    shared-messages-with-qos-0
    shared-message-moves-before-it-was-sent
    old-client-leaves-the-group
    sent-messages-do-not-expire
    wills-follow-the-rules
    invalid-packets-of-clients
    interrupted-removal-leaks-nothing
    interrupted-end-of-session-is-finished-later
    interrupted-connect-does-not-keep-the-session
