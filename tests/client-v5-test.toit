// Copyright (C) 2026 Toit contributors.
// Use of this source code is governed by a Zero-Clause BSD license that can
// be found in the tests/LICENSE file.

import expect show *
import mqtt.packets show *
import mqtt.topic-qos show TopicQos
import mqtt.v5 as mqtt
import mqtt.v5 show Properties ReasonCode ReasonError
import mqtt.wire_ show Wire
import mqtt.wire-v5_ show WireV5
import .support.peer

/** A client, and the scripted brokers for its connections. */
class Scenario:
  client/mqtt.Client
  peers/List

  constructor --connections/int=1 --options/mqtt.SessionOptions?=null --max-incoming/int=16
      --max-topic-aliases/int=0:
    peers = List connections: Peer --wire=(WireV5 --max-packet-size=16_384)
    connector := ScriptConnector
    peers.do: connector.links.add it.client-link
    client = mqtt.Client --connector=connector
        --options=(options or (mqtt.SessionOptions --client-id="test" --keep-alive=Duration.ZERO))
        --retry=(mqtt.RetryPolicy --attempts=2 --initial-delay=Duration.ZERO --maximum-delay=Duration.ZERO)
        --max-incoming=max-incoming
        --max-topic-aliases=max-topic-aliases
    client.start

  peer -> Peer: return peers.first

  accept --properties/Map={:} -> ConnectPacket:
    request := peer.accept --properties=(Properties.from-map properties)
    client.wait-connected
    return request

  close -> none:
    client.close --force
    client.wait-closed

messages-have-properties:
  scenario := Scenario
  defer: scenario.close
  peer := scenario.peer
  scenario.accept
  receipt := scenario.client.publish "a" "x" --properties=(Properties --content-type="text/plain")
  sent := peer.receive as PublishPacket
  expect-equals "text/plain" sent.properties.content-type
  peer.send (PubAckPacket --packet-id=sent.packet-id)
  receipt.wait

  peer.send
      PublishPacket "b" #[1] --qos=0 --retain=false --packet-id=null
          --properties=(Properties.from-map {
            Properties.RESPONSE-TOPIC: "answers",
            Properties.SUBSCRIPTION-ID: [3, 4],
          })
  message := scenario.client.receive
  expect-equals "answers" message.properties.response-topic
  expect-equals [3, 4] message.subscription-ids

// Applications can forward messages with their properties.
properties-of-received-messages-can-be-sent:
  scenario := Scenario
  defer: scenario.close
  peer := scenario.peer
  scenario.accept
  peer.send
      PublishPacket "a" #[1] --qos=0 --retain=false --packet-id=null
          --properties=(Properties.from-map {
            Properties.CONTENT-TYPE: "text/plain",
            Properties.SUBSCRIPTION-ID: [3],
          })
  message := scenario.client.receive
  scenario.client.publish "b" message.payload --qos=0 --properties=message.properties
  forwarded := peer.receive as PublishPacket
  expect-equals "text/plain" forwarded.properties.content-type
  expect-null forwarded.properties[Properties.SUBSCRIPTION-ID]
  // Topic aliases are chosen by the client.
  expect-equals "INVALID_ARGUMENT"
      catch: scenario.client.publish "b" #[] --properties=(Properties.from-map {Properties.TOPIC-ALIAS: 1})

// The broker chooses how many unacknowledged messages it accepts.
receive-maximum-is-respected:
  scenario := Scenario --connections=2
  defer: scenario.close
  peer := scenario.peer
  scenario.accept --properties={Properties.RECEIVE-MAXIMUM: 2}
  receipts := List 4: scenario.client.publish "a" #[it]
  first := peer.receive as PublishPacket
  second := peer.receive as PublishPacket
  // The client still handles packets, but doesn't send more messages.
  peer.send (PublishPacket "b" #[] --qos=1 --retain=false --packet-id=9)
  expect peer.receive is PubAckPacket
  peer.send (PubAckPacket --packet-id=second.packet-id)
  receipts[1].wait
  third := peer.receive as PublishPacket
  expect-equals #[2] third.payload

  // After reconnecting, the limit also applies to the messages that are sent again.
  peer.close
  replacement/Peer := scenario.peers[1]
  replacement.accept --session-present --properties=(Properties.from-map {Properties.RECEIVE-MAXIMUM: 1})
  [first, third].do: | expected/PublishPacket |
    replay := replacement.receive as PublishPacket
    expect-equals expected.payload replay.payload
    expect-equals expected.packet-id replay.packet-id
    expect replay.duplicate
    replacement.send (PublishPacket "b" #[] --qos=1 --retain=false --packet-id=9)
    expect replacement.receive is PubAckPacket
    replacement.send (PubAckPacket --packet-id=replay.packet-id)
  last := replacement.receive as PublishPacket
  expect-equals #[3] last.payload
  expect-not last.duplicate
  replacement.send (PubAckPacket --packet-id=last.packet-id)
  receipts.do: it.wait

rejections-have-a-reason:
  scenario := Scenario
  defer: scenario.close
  peer := scenario.peer
  scenario.accept
  receipt := scenario.client.publish "a" #[]
  peer.send
      PubAckPacket --packet-id=peer.receive.packet-id
          --reason-code=ReasonCode.NOT-AUTHORIZED
          --properties=(Properties.from-map {Properties.REASON-STRING: "read only"})
  failure := catch: receipt.wait
  expect failure is ReasonError
  expect-equals ReasonCode.NOT-AUTHORIZED failure.code
  expect-equals "read only" failure.message

  receipt = scenario.client.subscribe "a"
  peer.send (SubAckPacket --packet-id=peer.receive.packet-id --qos=[ReasonCode.QUOTA-EXCEEDED])
  failure = catch: receipt.wait
  expect-equals ReasonCode.QUOTA-EXCEEDED failure.code

  receipt = scenario.client.unsubscribe "a"
  peer.send
      UnsubAckPacket --packet-id=peer.receive.packet-id --reason-codes=[ReasonCode.NOT-AUTHORIZED]
  failure = catch: receipt.wait
  expect-equals ReasonCode.NOT-AUTHORIZED failure.code
  expect-equals "online" scenario.client.connection-state

// The broker still has the subscription. So the client has to restore it.
rejected-unsubscribe-keeps-the-subscription:
  scenario := Scenario --connections=2
  defer: scenario.close
  peer := scenario.peer
  scenario.accept
  subscription := scenario.client.subscribe "a"
  peer.send (SubAckPacket --packet-id=peer.receive.packet-id --qos=[1])
  subscription.wait
  receipt := scenario.client.unsubscribe "a"
  peer.send
      UnsubAckPacket --packet-id=peer.receive.packet-id --reason-codes=[ReasonCode.NOT-AUTHORIZED]
  expect-equals ReasonCode.NOT-AUTHORIZED (catch: receipt.wait).code
  peer.close
  scenario.peers[1].accept
  expect-equals "a" (scenario.peers[1].receive as SubscribePacket).topics.first.topic

subscription-options-survive-a-lost-session:
  scenario := Scenario --connections=2
  defer: scenario.close
  peer := scenario.peer
  scenario.accept
  receipt := scenario.client.subscribe "a/#" --id=5 --no-receive-own --retain-as-published
      --retain-handling=2
  check := : | packet/SubscribePacket |
    entry/TopicQos := packet.topics.first
    expect entry.no-local
    expect entry.retain-as-published
    expect-equals 2 entry.retain-handling
    expect-equals 5 packet.properties[Properties.SUBSCRIPTION-ID]
  sent := peer.receive as SubscribePacket
  check.call sent
  peer.send (SubAckPacket --packet-id=sent.packet-id --qos=[0])
  expect-equals 0 receipt.wait
  peer.close
  scenario.peers[1].accept
  check.call (scenario.peers[1].receive as SubscribePacket)

temporary-disconnect-is-retried:
  scenario := Scenario --connections=2
  defer: scenario.close
  scenario.accept
  scenario.peer.send (DisconnectPacket --reason-code=ReasonCode.SERVER-SHUTTING-DOWN)
  scenario.peers[1].accept
  scenario.client.wait-connected
  failure := scenario.client.last-connection-error
  expect failure is mqtt.ConnectionError
  expect-equals ReasonCode.SERVER-SHUTTING-DOWN failure.cause.code

// Otherwise, two clients with the same ID would fight forever.
taken-over-session-ends-the-client:
  scenario := Scenario --connections=2
  scenario.accept
  scenario.peer.send (DisconnectPacket --reason-code=ReasonCode.SESSION-TAKEN-OVER)
  failure := catch: scenario.client.wait-closed
  expect failure is ReasonError
  expect-equals ReasonCode.SESSION-TAKEN-OVER failure.code

refused-connection:
  scenario := Scenario --connections=2
  expect scenario.peer.receive is ConnectPacket
  scenario.peer.send (ConnAckPacket --return-code=ReasonCode.SERVER-BUSY)
  expect scenario.peers[1].receive is ConnectPacket
  scenario.peers[1].send
      ConnAckPacket --return-code=ReasonCode.SERVER-MOVED
          --properties=(Properties.from-map {Properties.SERVER-REFERENCE: "other:1883"})
  failure := catch: scenario.client.wait-closed
  expect-equals ReasonCode.SERVER-MOVED failure.code
  expect-equals "other:1883" failure.server-reference

broker-without-mqtt-5:
  scenario := Scenario
  expect scenario.peer.receive is ConnectPacket
  scenario.peer.send-bytes #[0x20, 2, 0, 1]
  failure := catch: scenario.client.wait-closed
  expect-equals ReasonCode.UNSUPPORTED-PROTOCOL-VERSION failure.code

connect-has-the-limits-of-the-client:
  scenario := Scenario --max-incoming=7
  defer: scenario.close
  request := scenario.accept
  expect-equals 7 request.properties[Properties.RECEIVE-MAXIMUM]
  expect-equals 8192 request.properties[Properties.MAXIMUM-PACKET-SIZE]
  // Like a session of MQTT 3.1.1.
  expect-equals 0xffff_ffff request.properties[Properties.SESSION-EXPIRY]
  expect-not request.clean-session

clean-session-is-resumed-after-reconnecting:
  options := mqtt.SessionOptions --client-id="" --clean-session --keep-alive=Duration.ZERO
      --session-expiry=(Duration --s=60)
  scenario := Scenario --connections=2 --options=options
  defer: scenario.close
  request := scenario.accept --properties={Properties.ASSIGNED-CLIENT-ID: "chosen"}
  expect request.clean-session
  expect-equals 60 request.properties[Properties.SESSION-EXPIRY]
  expect-equals "chosen" scenario.client.client-id
  scenario.peer.close
  request = scenario.peers[1].accept --session-present
  expect-not request.clean-session
  expect-equals "chosen" request.client-id
  scenario.client.wait-connected

clean-session-without-expiry-stays-clean:
  options := mqtt.SessionOptions --client-id="x" --clean-session --keep-alive=Duration.ZERO
  scenario := Scenario --connections=2 --options=options
  defer: scenario.close
  expect-null scenario.accept.properties[Properties.SESSION-EXPIRY]
  scenario.peer.close
  expect scenario.peers[1].accept.clean-session

unsupported-operations-fail-locally:
  scenario := Scenario
  defer: scenario.close
  scenario.accept --properties={
    Properties.MAXIMUM-QOS: 0,
    Properties.RETAIN-AVAILABLE: 0,
    Properties.SUBSCRIPTION-ID-AVAILABLE: 0,
    Properties.WILDCARD-AVAILABLE: 0,
    Properties.SHARED-AVAILABLE: 0,
    Properties.MAXIMUM-PACKET-SIZE: 100,
  }
  client := scenario.client
  check := : | expected/int receipt/mqtt.Receipt |
    failure := catch: receipt.wait
    expect failure is ReasonError
    expect-equals expected failure.code
  check.call ReasonCode.QOS-NOT-SUPPORTED (client.publish "a" #[])
  check.call ReasonCode.RETAIN-NOT-SUPPORTED (client.publish "a" #[] --qos=0 --retain)
  check.call ReasonCode.SUBSCRIPTION-IDS-NOT-SUPPORTED (client.subscribe "a" --id=1)
  check.call ReasonCode.WILDCARDS-NOT-SUPPORTED (client.subscribe "a/#")
  check.call ReasonCode.SHARED-SUBSCRIPTIONS-NOT-SUPPORTED (client.subscribe "\$share/g/a")
  expect (catch: (client.publish "a" (ByteArray 100) --qos=0).wait) is mqtt.CapacityError
  // Nothing was sent, and the connection still works.
  (client.publish "a" #[42] --qos=0).wait
  expect-equals #[42] (scenario.peer.receive as PublishPacket).payload

// An operation can be too large for the broker of the next connection.
large-pending-publish-fails-after-reconnecting:
  scenario := Scenario --connections=2
  defer: scenario.close
  scenario.accept
  large := scenario.client.publish "a" (ByteArray 100)
  small := scenario.client.publish "a" #[1]
  2.repeat: scenario.peer.receive
  scenario.peer.close
  scenario.peers[1].accept --properties=(Properties.from-map {Properties.MAXIMUM-PACKET-SIZE: 50})
  expect (catch: large.wait) is mqtt.CapacityError
  replay := scenario.peers[1].receive as PublishPacket
  expect-equals #[1] replay.payload
  scenario.peers[1].send (PubAckPacket --packet-id=replay.packet-id)
  small.wait

server-keep-alive-is-used:
  scenario := Scenario
  scenario.accept --properties={Properties.SERVER-KEEP-ALIVE: 1}
  // The options don't ask for pings.
  expect scenario.peer.receive is PingReqPacket
  scenario.close

violations-are-reported:
  scenario := Scenario
  scenario.accept
  scenario.peer.send-bytes #[0x30, 6, 0, 0, 3, 0x23, 0, 1]  // A topic alias.
  farewell := scenario.peer.receive as DisconnectPacket
  expect-equals ReasonCode.TOPIC-ALIAS-INVALID farewell.reason-code
  expect-null scenario.peer.receive
  expect-not-null (catch: scenario.client.wait-closed)

will-has-properties:
  will := mqtt.LastWill "status" #[1] --qos=1 --delay=(Duration --s=5)
      --properties=(Properties --content-type="x")
  options := mqtt.SessionOptions --client-id="x" --last-will=will
  scenario := Scenario --options=options
  defer: scenario.close
  received := scenario.accept.last-will
  expect-equals 5 received.properties[Properties.WILL-DELAY]
  expect-equals "x" received.properties.content-type

topic-aliases:
  scenario := Scenario --connections=2 --max-topic-aliases=5
  defer: scenario.close
  2.repeat: | index/int |
    peer/Peer := scenario.peers[index]
    request := peer.accept --properties=(Properties.from-map {Properties.TOPIC-ALIAS-MAXIMUM: 1})
    expect-equals 5 request.properties[Properties.TOPIC-ALIAS-MAXIMUM]
    scenario.client.wait-connected
    // The peer only accepts one alias, and forgets it with the connection.
    peer.accept-aliases 1
    ["sensors/a", "sensors/a", "sensors/b"].do:
      receipt := scenario.client.publish it "x"
      sent := peer.receive as PublishPacket
      expect-equals it sent.topic
      peer.send (PubAckPacket --packet-id=sent.packet-id)
      receipt.wait
    peer.send-bytes #[0x30, 7, 0, 1, 'a', 3, 0x23, 0, 5]
    peer.send-bytes #[0x30, 6, 0, 0, 3, 0x23, 0, 5]
    2.repeat: expect-equals "a" scenario.client.receive.topic
    if index == 0: peer.close

class TestAuthenticator implements mqtt.Authenticator:
  results/List := []
  method -> string: return "test"
  start -> ByteArray?: return #[1]
  respond challenge/ByteArray? -> ByteArray?:
    if challenge == #[0]: throw "bad challenge"
    return challenge + #[2]
  finish data/ByteArray? -> none: results.add data

auth reason-code/int data/ByteArray -> AuthPacket:
  return AuthPacket --reason-code=reason-code --properties=(auth-properties data)

auth-properties data/ByteArray -> Properties:
  return Properties.from-map {
    Properties.AUTHENTICATION-METHOD: "test",
    Properties.AUTHENTICATION-DATA: data,
  }

class SlowAuthenticator extends TestAuthenticator:
  start -> ByteArray?:
    sleep --ms=5_000
    return super

slow-authentication-runs-into-the-timeout:
  peer := Peer
  connector := ScriptConnector
  connector.links.add peer.client-link
  client := mqtt.Client --connector=connector --io-timeout=(Duration --ms=20)
      --options=(mqtt.SessionOptions --client-id="x" --authenticator=SlowAuthenticator)
      --retry=(mqtt.RetryPolicy --attempts=0)
  client.start
  failure := catch: with-timeout --ms=1_000: client.wait-closed
  expect-equals "HANDSHAKE_FAILED" failure.kind

authentication-exchange:
  authenticator := TestAuthenticator
  options := mqtt.SessionOptions --client-id="x" --keep-alive=Duration.ZERO --authenticator=authenticator
  scenario := Scenario --connections=2 --options=options
  client := scenario.client
  data := : | packet/Packet |
    expect-equals "test" packet.properties[Properties.AUTHENTICATION-METHOD]
    packet.properties[Properties.AUTHENTICATION-DATA]
  peer := scenario.peer
  expect-equals #[1] (data.call peer.receive)
  [5, 6].do:
    peer.send (auth AuthPacket.CONTINUE #[it])
    expect-equals #[it, 2] (data.call (peer.receive as AuthPacket))
  peer.send (ConnAckPacket --properties=(auth-properties #[9]))
  client.wait-connected
  expect-equals [#[9]] authenticator.results

  receipt := client.reauthenticate
  again := peer.receive as AuthPacket
  expect-equals AuthPacket.REAUTHENTICATE again.reason-code
  expect-equals #[1] (data.call again)
  expect-equals "ALREADY_AUTHENTICATING" (catch: client.reauthenticate.wait).kind
  peer.send (auth AuthPacket.CONTINUE #[7])
  expect-equals #[7, 2] (data.call peer.receive)
  expect-not receipt.is-complete
  peer.send (auth AuthPacket.SUCCESS #[8])
  receipt.wait
  expect-equals [#[9], #[8]] authenticator.results

  // A new connection also authenticates the client.
  receipt = client.reauthenticate
  peer.receive
  peer.close
  peer = scenario.peers[1]
  peer.receive
  expect-not receipt.is-complete
  peer.send (ConnAckPacket --session-present --properties=(auth-properties #[3]))
  receipt.wait

  // The client doesn't try again if the authenticator fails.
  receipt = client.reauthenticate
  peer.receive
  peer.send (auth AuthPacket.CONTINUE #[0])
  failure := catch: client.wait-closed
  expect-equals "AUTHENTICATION_FAILED" failure.kind
  expect-equals failure (catch: receipt.wait)

// Only messages have to wait for the broker.
other-operations-overtake-waiting-messages:
  scenario := Scenario --connections=2
  defer: scenario.close
  peer := scenario.peer
  scenario.accept --properties={Properties.RECEIVE-MAXIMUM: 1}
  client := scenario.client
  receipts := List 2: client.publish "a" #[it]
  client.publish "a" #[9] --qos=0
  subscription := client.subscribe "f"
  first := peer.receive as PublishPacket
  request := peer.receive as SubscribePacket
  peer.send (SubAckPacket --packet-id=request.packet-id --qos=[1])
  subscription.wait
  // The same after reconnecting, when the client has to send operations again.
  subscription = client.subscribe "g"
  peer.receive
  peer.close
  peer = scenario.peers[1]
  peer.accept --session-present --properties=(Properties.from-map {Properties.RECEIVE-MAXIMUM: 1})
  expect-equals first.packet-id (peer.receive as PublishPacket).packet-id
  request = peer.receive as SubscribePacket
  peer.send (SubAckPacket --packet-id=request.packet-id --qos=[1])
  subscription.wait
  peer.send (PubAckPacket --packet-id=first.packet-id)
  // Messages stay in order.
  second := peer.receive as PublishPacket
  expect-equals #[1] second.payload
  peer.send (PubAckPacket --packet-id=second.packet-id)
  expect-equals #[9] (peer.receive as PublishPacket).payload
  receipts.do: it.wait

rejected-message-with-qos-2:
  scenario := Scenario
  defer: scenario.close
  peer := scenario.peer
  scenario.accept --properties={Properties.RECEIVE-MAXIMUM: 1}
  rejected := scenario.client.publish "a" #[1] --qos=2
  accepted := scenario.client.publish "a" #[2] --qos=2
  last := scenario.client.publish "a" #[3] --qos=2
  peer.send (PubRecPacket --packet-id=peer.receive.packet-id --reason-code=ReasonCode.QUOTA-EXCEEDED)
  expect-equals ReasonCode.QUOTA-EXCEEDED (catch: rejected.wait).code
  // The message counts as unacknowledged until the end of the handshake.
  id := (peer.receive as PublishPacket).packet-id
  peer.send (PubRecPacket --packet-id=id)
  expect peer.receive is PubRelPacket
  peer.send (PublishPacket "b" #[] --qos=1 --retain=false --packet-id=9)
  expect peer.receive is PubAckPacket
  peer.send (PubCompPacket --packet-id=id)
  accepted.wait
  expect-equals #[3] (peer.receive as PublishPacket).payload
  expect-not last.is-complete

invalid-shared-filter-only-fails-the-caller:
  scenario := Scenario
  defer: scenario.close
  scenario.accept
  ["\$share/g", "\$share//a", "\$share/+/a"].do: | filter/string |
    expect-equals "INVALID_ARGUMENT" (catch: scenario.client.subscribe filter)
  expect-equals "online" scenario.client.connection-state

/** A message with QoS 2 counts until PUBCOMP, also if only PUBREL is sent again. */
released-messages-count-after-reconnecting:
  scenario := Scenario --connections=2
  defer: scenario.close
  peer := scenario.peer
  properties := Properties.from-map {Properties.RECEIVE-MAXIMUM: 2}
  peer.accept --properties=properties
  receipts := List 4: scenario.client.publish "a" #[it] --qos=2
  ids := List 2: peer.receive.packet-id
  ids.do: peer.send (PubRecPacket --packet-id=it)
  ids.do: expect peer.receive is PubRelPacket

  peer.close
  replacement/Peer := scenario.peers[1]
  replacement.accept --session-present --properties=properties
  ids.do:
    release := replacement.receive
    expect release is PubRelPacket
    expect-equals it release.packet-id
  // The client is still handling packets, but doesn't send another message.
  replacement.send (PublishPacket "b" #[] --qos=1 --retain=false --packet-id=9)
  expect replacement.receive is PubAckPacket
  replacement.send (PubCompPacket --packet-id=ids[0])
  third := replacement.receive as PublishPacket
  expect-equals #[2] third.payload

/** Messages stay in order, even if the ones that must be sent again have to wait. */
qos-0-waits-for-older-messages:
  scenario := Scenario --connections=2
  defer: scenario.close
  scenario.accept --properties={Properties.RECEIVE-MAXIMUM: 2}
  2.repeat: scenario.client.publish "a" #[it]
  2.repeat: scenario.peer.receive
  scenario.peer.close
  second/Peer := scenario.peers[1]
  second.accept --session-present --properties=(Properties.from-map {Properties.RECEIVE-MAXIMUM: 1})
  first := second.receive as PublishPacket
  scenario.client.publish "a" #[2] --qos=0
  sleep --ms=20
  second.send (PubAckPacket --packet-id=first.packet-id)
  [1, 2].do: expect-equals #[it] (second.receive as PublishPacket).payload

main:
  with-timeout --ms=10_000:
    messages-have-properties
    properties-of-received-messages-can-be-sent
    receive-maximum-is-respected
    released-messages-count-after-reconnecting
    rejections-have-a-reason
    rejected-unsubscribe-keeps-the-subscription
    subscription-options-survive-a-lost-session
    temporary-disconnect-is-retried
    taken-over-session-ends-the-client
    refused-connection
    broker-without-mqtt-5
    connect-has-the-limits-of-the-client
    clean-session-is-resumed-after-reconnecting
    clean-session-without-expiry-stays-clean
    unsupported-operations-fail-locally
    large-pending-publish-fails-after-reconnecting
    server-keep-alive-is-used
    violations-are-reported
    will-has-properties
    topic-aliases
    qos-0-waits-for-older-messages
    slow-authentication-runs-into-the-timeout
    authentication-exchange
    other-operations-overtake-waiting-messages
    rejected-message-with-qos-2
    invalid-shared-filter-only-fails-the-caller
