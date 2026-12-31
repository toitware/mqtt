// Copyright (C) 2026 Toit contributors.
// Use of this source code is governed by a Zero-Clause BSD license that can
// be found in the tests/LICENSE file.

import expect show *
import io
import mqtt.errors show *
import mqtt.last-will show LastWill
import mqtt.packets show *
import mqtt.properties show *
import mqtt.reason show *
import mqtt.topic-aliases_ show *
import mqtt.topic-qos show *
import mqtt.wire_ show *
import mqtt.wire-v5_ show *

wire ::= WireV5 --max-packet-size=1024

decode bytes/ByteArray -> Packet: return wire.read (io.Reader bytes)

/** Checks the encoding of a packet, and that decoding it gives the same packet again. */
check-encoding expected/ByteArray packet/Packet -> none:
  expect-equals expected (wire.encode packet)
  expect-equals expected (wire.encode (decode expected))

// The expected bytes are written by hand, following the specification.
test-encodings:
  check-encoding
      #[0x10, 16, 0, 4, 'M', 'Q', 'T', 'T', 5, 0x02, 0, 60, 3, 0x21, 0, 10, 0, 0]
      ConnectPacket "" --clean-session --username=null --password=null
          --keep-alive=(Duration --s=60)
          --last-will=null
          --properties=(Properties.from-map {Properties.RECEIVE-MAXIMUM: 10})
  // A will with its own properties, and a password without a username.
  check-encoding
      #[0x10, 29, 0, 4, 'M', 'Q', 'T', 'T', 5, 0x4c, 0, 0, 0,
        0, 1, 'c',
        5, 0x18, 0, 0, 0, 7, 0, 1, 'w', 0, 1, 9,
        0, 1, 'p']
      ConnectPacket "c" --clean-session=false --username=null --password="p"
          --keep-alive=Duration.ZERO
          --last-will=(LastWill "w" #[9] --qos=1
              --properties=(Properties.from-map {Properties.WILL-DELAY: 7}))
  check-encoding
      #[0x20, 5, 1, 0, 2, 0x24, 1]
      ConnAckPacket --session-present --properties=(Properties.from-map {Properties.MAXIMUM-QOS: 1})
  check-encoding
      #[0x33, 13, 0, 1, 't', 0, 5, 5, 0x02, 0, 0, 1, 0, 'h', 'i']
      PublishPacket "t" "hi".to-byte-array --qos=1 --retain --packet-id=5
          --properties=(Properties --expiry=(Duration --s=256))
  check-encoding
      #[0x30, 11, 0, 1, 't', 7, 0x26, 0, 1, 'a', 0, 1, 'b']
      PublishPacket "t" #[] --qos=0 --retain=false --packet-id=null
          --properties=(Properties --user-properties=[UserProperty "a" "b"])
  // Success without properties has a short form.
  check-encoding #[0x40, 2, 0, 5] (PubAckPacket --packet-id=5)
  check-encoding #[0x40, 4, 0, 5, 0x97, 0] (PubAckPacket --packet-id=5 --reason-code=0x97)
  check-encoding #[0x50, 2, 0, 5] (PubRecPacket --packet-id=5)
  check-encoding #[0x62, 4, 0, 5, 0x92, 0] (PubRelPacket --packet-id=5 --reason-code=0x92)
  check-encoding #[0x70, 2, 0, 5] (PubCompPacket --packet-id=5)
  check-encoding
      #[0x82, 9, 0, 1, 2, 0x0b, 3, 0, 1, 'f', 0x2d]
      SubscribePacket [TopicQos "f" --max-qos=1 --options=0x2c] --packet-id=1
          --properties=(Properties.from-map {Properties.SUBSCRIPTION-ID: 3})
  check-encoding #[0x90, 5, 0, 1, 0, 1, 0x87] (SubAckPacket --packet-id=1 --qos=[1, 0x87])
  check-encoding #[0xa2, 6, 0, 1, 0, 0, 1, 'f'] (UnsubscribePacket ["f"] --packet-id=1)
  check-encoding #[0xb0, 4, 0, 1, 0, 0x11] (UnsubAckPacket --packet-id=1 --reason-codes=[0x11])
  check-encoding #[0xe0, 0] DisconnectPacket
  check-encoding #[0xf0, 0] (AuthPacket --reason-code=0 --properties=Properties)
  check-encoding #[0xf0, 10, 0x18, 8, 0x15, 0, 1, 'm', 0x16, 0, 1, 7]
      AuthPacket --reason-code=AuthPacket.CONTINUE
          --properties=(Properties.from-map {
            Properties.AUTHENTICATION-METHOD: "m",
            Properties.AUTHENTICATION-DATA: #[7],
          })
  check-encoding #[0xe0, 2, 0x8e, 0] (DisconnectPacket --reason-code=0x8e)

test-short-forms:
  // The properties are optional after the reason code.
  ack := (decode #[0x40, 3, 0, 5, 0x10]) as PubAckPacket
  expect-equals 0x10 ack.reason-code
  disconnect := (decode #[0xe0, 1, 0x8b]) as DisconnectPacket
  expect-equals 0x8b disconnect.reason-code
  expect-not-null disconnect.properties
  // The answer of a broker that only knows MQTT 3.1.1.
  refused := (decode #[0x20, 2, 0, 1]) as ConnAckPacket
  expect-equals ReasonCode.UNSUPPORTED-PROTOCOL-VERSION refused.return-code

test-malformed:
  [
    #[0x20, 2, 0, 0],                               // No properties.
    #[0x20, 3, 0, 1, 0],                            // Not a reason code of MQTT 5.
    #[0x30, 4, 0, 1, 't', 1],                       // Truncated properties.
    #[0x30, 5, 0, 1, 't', 1, 0x7f],                 // Unknown property.
    #[0x30, 7, 0, 1, 't', 3, 0x21, 0, 1],           // Property of a different packet.
    #[0x30, 8, 0, 1, 't', 4, 0x01, 1, 0x01, 1],     // Duplicate property.
    #[0x30, 6, 0, 1, 't', 2, 0x01, 2],              // Invalid boolean.
    #[0x30, 6, 0, 1, 't', 2, 0x0b, 0],              // The subscription ID is zero.
    #[0x30, 6, 0, 1, 't', 0x80, 0x00, 0],           // Non-minimal length.
    #[0x30, 8, 0, 1, 't', 4, 0x08, 0, 1, '#'],      // Wildcard in the response topic.
    #[0x82, 7, 0, 1, 0, 0, 1, 'f', 0x31],           // Retain handling is 3.
    #[0x82, 7, 0, 1, 0, 0, 1, 'f', 0x03],           // QoS is 3.
    #[0x36, 6, 0, 1, 't', 0, 1, 0],                 // QoS is 3.
    #[0x60, 2, 0, 1],                               // PUBREL without its flag.
    #[0x82, 7, 0, 1, 0, 0, 1, 'f', 0x41],           // Reserved option.
    #[0xb0, 3, 0, 1, 0],                            // No reason code.
    #[0xf0, 1, 0x01],                               // Not a reason code of AUTH.
    #[0xf0, 5, 0x18, 3, 0x21, 0, 1],                // Property of a different packet.
    #[0x30, 3, 0, 0, 0],                            // No topic.
  ].do: | bytes/ByteArray |
    expect (catch: decode bytes) is ProtocolError

  // These can't be decoded at all.
  [
    #[0x30, 4, 0, 1, 't', 1],
    #[0x30, 4, 0, 1, 0xff, 0],
    #[0x60, 2, 0, 1],
    #[0xd0, 1, 0],
    #[0x30, 5, 0, 1, 't', 1, 0x7f],                 // Unknown property.
    #[0x30, 7, 0, 1, 't', 3, 0x21, 0, 1],           // Property of a different packet.
    #[0x36, 6, 0, 1, 't', 0, 1, 0],                 // QoS is 3.
    #[0x00, 0],                                     // Not a packet type.
    #[0x10, 14, 0, 4, 'M', 'Q', 'T', 'T', 5, 1, 0, 0, 0, 0, 1, 'a'],  // Reserved flag.
    // The QoS of the last will is 3.
    #[0x10, 21, 0, 4, 'M', 'Q', 'T', 'T', 5, 0x1c, 0, 0, 0, 0, 1, 'a', 0, 0, 1, 't', 0, 1, 1],
  ].do: | bytes/ByteArray |
    expect-equals ReasonCode.MALFORMED-PACKET (ReasonCode.from-failure (catch: decode bytes))

  // These have their own reason codes.
  failure := catch: decode #[0x30, 6, 0, 0, 3, 0x23, 0, 1]
  expect failure is ProtocolError
  expect-equals ReasonCode.TOPIC-ALIAS-INVALID (ReasonCode.from-failure failure)
  expect-equals ReasonCode.PACKET-TOO-LARGE
      ReasonCode.from-failure (catch: decode #[0x30, 0xff, 0x7f])

  // Every truncation is detected.
  valid := #[0x33, 13, 0, 1, 't', 0, 5, 5, 0x02, 0, 0, 1, 0, 'h', 'i']
  for size := 1; size < 13; size++:
    truncated := #[0x33, size] + valid[2..2 + size]
    if size >= 11: continue  // Only the payload is shorter.
    expect-not-null (catch: decode truncated)

test-properties:
  user-properties := [UserProperty "a" "1", UserProperty "a" "2"]
  properties := Properties
      --is-text
      --expiry=(Duration --m=1)
      --content-type="text/plain"
      --response-topic="answers"
      --correlation-data=#[1, 2]
      --user-properties=user-properties
  bytes := wire.encode
      PublishPacket "t" #[1] --qos=0 --retain=false --packet-id=null --properties=properties
  received := (decode bytes).properties
  expect received.is-text
  expect-equals (Duration --m=1) received.expiry
  expect-equals "text/plain" received.content-type
  expect-equals "answers" received.response-topic
  expect-equals #[1, 2] received.correlation-data
  expect-equals user-properties received.user-properties

  empty := Properties
  expect-not empty.is-text
  expect-null empty.expiry
  expect-null empty.content-type
  expect-equals [] empty.user-properties
  expect-equals 1 empty.byte-size

  // A small packet must not need a lot of memory.
  many := List 100: UserProperty "$it" ""
  expect (catch: wire.encode
      PublishPacket "t" #[] --qos=0 --retain=false --packet-id=null
          --properties=(Properties --user-properties=many)) is ProtocolError
  fields := #[]
  70.repeat: fields += #[0x26, 0, 0, 0, 0]
  received = (decode #[0x30, 0xe3, 2, 0, 1, 't', 0xde, 2] + fields).properties
  expect-equals 64 received.user-properties.size
  filters := #[]
  65.repeat: filters += #[0, 1, 'f', 0]
  expect (catch: decode #[0x82, 0x87, 2, 0, 1, 0] + filters) is ProtocolError
  expect-equals 64 ((decode #[0x82, 0x83, 2, 0, 1, 0] + filters[4..]) as SubscribePacket).topics.size

  // Numbers must fit into their representation.
  [
    {Properties.TOPIC-ALIAS: 0x1_0000},
    {Properties.MESSAGE-EXPIRY: 0x1_0000_0000},
    {Properties.MESSAGE-EXPIRY: -1},
    {Properties.SUBSCRIPTION-ID: 0x1000_0000},
  ].do: | values/Map |
    expect-not-null (catch: (Properties.from-map values).validate --kind=PublishPacket.TYPE)

  secret := Properties.from-map {Properties.AUTHENTICATION-DATA: #[0xaa], Properties.AUTHENTICATION-METHOD: "x"}
  expect-equals "{$Properties.AUTHENTICATION-METHOD: x}" secret.stringify

  // The application can use its buffer for the next message.
  buffer := #[1]
  copied := Properties --correlation-data=buffer
  buffer[0] = 2
  expect-equals #[1] copied.correlation-data
  // Nor does it change the packet by accident.
  copied.correlation-data[0] = 2
  expect-equals #[1] copied.correlation-data
  received.user-properties.clear
  expect-equals 64 received.user-properties.size

  expect-not-null (catch: Properties --expiry=(Duration --ms=1_500))
  expect-equals "INVALID_ARGUMENT" (catch: Properties --user-properties=["x"])
  expect-not-null (catch: Properties --expiry=(Duration --s=-1))

test-limits:
  small := WireV5 --max-packet-size=1024 --max-outgoing-size=8
  packet := PublishPacket "topic" #[1, 2, 3] --qos=0 --retain=false --packet-id=null
  expect (catch: small.encode packet) is CapacityError
  // The limit is the one of the peer.
  expect (small.read (io.Reader (wire.encode packet))) is PublishPacket

test-topic-aliases:
  new-wire := : | incoming/int outgoing/int |
    result := WireV5 --max-packet-size=100 --max-outgoing-size=30
    result.aliases = TopicAliases --max-incoming=incoming --max-topic-size=20
    result.aliases.max-outgoing = outgoing
    result
  sender/WireV5 := new-wire.call 0 2
  receiver/WireV5 := new-wire.call 2 0
  publish := : | topic/string payload/ByteArray |
    PublishPacket topic payload --qos=0 --retain=false --packet-id=null
  // Returns the size of the packet.
  exchange := : | topic/string payload/ByteArray |
    bytes := sender.encode (publish.call topic payload)
    received := receiver.read (io.Reader bytes)
    expect-equals topic (received as PublishPacket).topic
    expect-equals payload (received as PublishPacket).payload
    expect-null received.properties[Properties.TOPIC-ALIAS]
    bytes.size
  // There is only room for the message without the alias. The topic must not get one.
  expect-equals 30 (exchange.call "sensors/a" (ByteArray 16))
  expect-equals 19 (exchange.call "sensors/a" #[1, 2])
  expect-equals 10 (exchange.call "sensors/a" #[1, 2])
  // An alias would not make this one smaller.
  expect-equals 8 (exchange.call "s" #[1, 2])
  expect-equals 19 (exchange.call "sensors/b" #[1, 2])
  // There are only two aliases.
  2.repeat: expect-equals 16 (exchange.call "sensors/c" #[1, 2])
  expect-equals 10 (exchange.call "sensors/a" #[1, 2])

  check := : | expected/int bytes/ByteArray |
    receiver = new-wire.call 2 0
    failure := catch: receiver.read (io.Reader bytes)
    expect-equals expected (ReasonCode.from-failure failure)
  // Unknown, zero, and too large.
  check.call ReasonCode.PROTOCOL-ERROR #[0x30, 6, 0, 0, 3, 0x23, 0, 1]
  check.call ReasonCode.TOPIC-ALIAS-INVALID #[0x30, 6, 0, 0, 3, 0x23, 0, 3]
  check.call ReasonCode.TOPIC-ALIAS-INVALID #[0x30, 6, 0, 0, 3, 0x23, 0, 0]
  // An alias isn't a way around the checks of a topic.
  check.call ReasonCode.PROTOCOL-ERROR #[0x30, 7, 0, 1, '#', 3, 0x23, 0, 1]
  long := #[0x30, 27, 0, 21] + (ByteArray 21: 'a') + #[3, 0x23, 0, 1]
  // The receiver of the packet has to reject the topic. That must also work for the next message.
  long-topic := ((receiver.read (io.Reader long)) as PublishPacket).topic
  expect-equals 21 long-topic.size
  very-long := #[0x30, 56, 0, 50] + (ByteArray 50: 'a') + #[3, 0x23, 0, 1]
  expect-equals 50 ((receiver.read (io.Reader very-long)) as PublishPacket).topic.size
  expect-equals 24 ((receiver.read (io.Reader #[0x30, 6, 0, 0, 3, 0x23, 0, 1])) as PublishPacket).topic.size

test-invalid-properties:
  [
    {0x7f: 1},
    {Properties.CONTENT-TYPE: 5},
    {Properties.CORRELATION-DATA: "text"},
    {Properties.MESSAGE-EXPIRY: "1"},
    {Properties.SUBSCRIPTION-ID: ["1"]},
    {Properties.USER-PROPERTY: ["a"]},
    {Properties.USER-PROPERTY: UserProperty "a" "b"},
  ].do: | values/Map |
    expect-throw "INVALID_ARGUMENT": Properties.from-map values
  expect-null (Properties.from-map {Properties.CONTENT-TYPE: null})[Properties.CONTENT-TYPE]

test-printable-reasons:
  ["a\nb", "a\u{85}b", "a\u{9b}b", "a\u{2028}b", "a\x7fb"].do:
    expect-equals "K: reason 0x80 (not printable)" "$(ReasonError "K" 0x80 --message=it)"
  expect-equals "K: reason 0x80 (für dich)" "$(ReasonError "K" 0x80 --message="für dich")"

test-text-and-counts:
  // The payload can contain anything, but strings can't.
  expect-equals #[0] ((decode #[0x30, 5, 0, 1, 'a', 0, 0]) as PublishPacket).payload
  expect (catch: decode #[0x30, 4, 0, 1, 0, 0]) is MalformedError
  // The encoder doesn't produce what the decoder rejects.
  [64, 65].do: | count/int |
    subscribe := SubscribePacket (List count: TopicQos "a$it") --packet-id=1
    unsubscribe := UnsubscribePacket (List count: "a$it") --packet-id=1
    [subscribe, unsubscribe].do: | packet/Packet |
      failure := catch: decode (wire.encode packet)
      expect-equals (count == 64) (failure == null)

main:
  test-encodings
  test-short-forms
  test-malformed
  test-properties
  test-limits
  test-topic-aliases
  test-text-and-counts
  test-invalid-properties
  test-printable-reasons
