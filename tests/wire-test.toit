// Copyright (C) 2026 Toit contributors.
// Use of this source code is governed by a Zero-Clause BSD license that can
// be found in the tests/LICENSE file.

import expect show *
import io
import mqtt.wire_ show *
import mqtt.packets show *
import mqtt.errors show *
import mqtt.topics show *
import mqtt.topic-qos show *
import mqtt.last-will show *

/** A reader that makes every byte a separate transport read. */
class Fragments extends io.Reader:
  bytes/ByteArray
  offset := 0
  constructor .bytes:
  read_ -> ByteArray?:
    if offset == bytes.size: return null
    return bytes[offset++..offset]

main:
  wire := Wire
  packet := PublishPacket "room/temp" #[1, 2, 3] --qos=1 --retain=false --packet-id=42
  encoded := wire.encode packet
  received := (wire.read (Fragments encoded)) as PublishPacket
  expect-equals #[1, 2, 3] received.payload
  expect-null (wire.read (io.Reader #[]))

  // The payload has its own memory. A view on the data of the reader would keep the whole
  // network packet alive.
  chunk := encoded + encoded
  received = (wire.read (io.Reader chunk)) as PublishPacket
  chunk.fill 0
  expect-equals #[1, 2, 3] received.payload

  // Invalid framing, flags, IDs, and unsupported QoS must fail at the boundary.
  [
    #[0xd0, 2, 0xc0, 0],
    #[0xd1, 0],
    #[0x40, 2, 0, 0],
    #[0xd0, 0x80, 0x80, 0x80, 0x80],
    #[0xd0, 0x80, 0],
    #[0x20, 2, 1, 4],
    #[0x36, 5, 0, 1, 'x', 0, 1],
    #[0x30, 4, 0, 2, 0xc0, 0xaf],
    #[0x30, 3, 0, 1, 0],
    #[0x82, 7, 0, 1, 0, 2, 'a', '+', 1],
    #[0x90, 3, 0, 1, 3],
    #[0xe0, 1, 0],
    #[0x20, 1, 0],
  ].do: | bytes |
    failure := catch: wire.read (io.Reader bytes)
    expect failure is ProtocolError

  // The size limit is enforced without waiting for an oversized body.
  failure := catch: (Wire --max-packet-size=8).read (io.Reader #[0x30, 127])
  expect failure is CapacityError

  // Unless that's not wanted, only the beginning of a large message is interpreted.
  skipping := Wire --max-packet-size=8 --skips-large-messages
  3.repeat: | qos/int |
    large := (Wire).encode (PublishPacket "topic" (ByteArray 1000) --qos=qos --retain=false --packet-id=(qos > 0 ? 7 : null))
    reader := Fragments large + ((Wire).encode PingRespPacket)
    skipped := (skipping.read reader) as SkippedMessagePacket
    expect-equals qos skipped.qos
    expect-equals (qos > 0 ? 7 : null) skipped.packet-id
    expect (skipping.read reader) is PingRespPacket
    expect-not-null (catch: skipping.read (Fragments large[..900]))
  [
    #[0x36, 7, 0, 1, 'x', 0, 1, 0, 0],
    #[0x32, 7, 0, 1, 'x', 0, 0, 0, 0],
    #[0x32, 7, 0, 4, 'x', 0, 0, 0, 0],
  ].do: | bytes/ByteArray |
    expect (catch: skipping.read (io.Reader bytes)) is ProtocolError
  expect (catch: skipping.read (io.Reader #[0x90, 127])) is CapacityError

  // Truncation is never mistaken for a complete, acknowledged message.
  encoded.size.repeat: | length |
    if length == 0: continue.repeat
    expect-not-null (catch: wire.read (Fragments encoded[..length]))

  // Every supported packet kind crosses the same codec boundary.
  [
    ConnectPacket "client" --clean-session=false --username="user" --password="secret"
        --keep-alive=(Duration --s=60)
        --last-will=(LastWill "status" #[0] --qos=1),
    ConnAckPacket --session-present,
    PubAckPacket --packet-id=65535,
    SubscribePacket [TopicQos "a/+"] --packet-id=1,
    SubAckPacket --packet-id=1 --qos=[0, 1, 0x80],
    UnsubscribePacket ["a/#"] --packet-id=1,
    UnsubAckPacket --packet-id=1,
    PingReqPacket,
    PingRespPacket,
    DisconnectPacket,
    PublishPacket "temperatur/ø" (ByteArray 200 --initial=42) --qos=0 --retain=false --packet-id=null,
  ].do: | original/Packet |
    bytes := wire.encode original
    roundtrip := wire.read (Fragments bytes)
    expect-equals bytes (wire.encode roundtrip)

  expect (matches "a/#" "a")
  expect (matches "a/+/c" "a/b/c")
  expect (matches "a/+" "a/")
  expect-not (matches "#" "\$SYS/status")
  expect (matches "\$SYS/#" "\$SYS/status")
  ["", "a+", "a/#/b", "a/b#"].do:
    expect-not-null (catch: validate-filter it)

  // Packets that can't be represented are rejected before they are sent.
  large := Wire --max-packet-size=200_000
  [
    ConnectPacket "client" --clean-session --username="user" --password=("x" * 0x10000)
        --keep-alive=Duration.ZERO
        --last-will=null,
    ConnectPacket "client" --clean-session --username=null --password=null
        --keep-alive=Duration.ZERO
        --last-will=(LastWill "status" (ByteArray 0x10000) --qos=0),
    ConnectPacket "client" --clean-session --username=null --password="secret"
        --keep-alive=Duration.ZERO
        --last-will=null,
    PublishPacket "a/+" #[] --qos=0 --retain=false --packet-id=null,
    PublishPacket "a" #[] --qos=1 --retain=false --packet-id=0,
    PublishPacket "a" #[] --qos=0 --retain=false --packet-id=1,
    SubscribePacket [TopicQos "a#"] --packet-id=1,
    UnsubscribePacket [] --packet-id=1,
  ].do: | packet/Packet |
    encode-failure := catch: large.encode packet
    expect encode-failure is ProtocolError

  // A password is binary data, but usually a string.
  ["secret", #[0xff, 0xfe]].do: | password |
    connect := ConnectPacket "client" --clean-session --username="user" --password=password
        --keep-alive=Duration.ZERO
        --last-will=null
    expect-equals password ((wire.read (Fragments (wire.encode connect))) as ConnectPacket).password

  // Compare the matcher with a simple one, for all short filters and topics.
  filters := (all-strings ["a", "b", "/", "+", "#", "\$"] 3).filter: | filter/string |
    (catch: validate-filter filter) == null
  topics := all-strings ["a", "b", "/", "\$"] 4
  // Checks the validation with a simple one as well.
  (all-strings ["a", "/", "+", "#"] 4).do: | filter/string |
    levels := filter.split "/"
    is-valid := levels.every: it == "+" or it == "#" or not (it.contains "+" or it.contains "#")
    if (levels.index-of "#") != -1 and (levels.index-of "#") != levels.size - 1: is-valid = false
    if is-valid != ((catch: validate-filter filter) == null): throw "wrong validation: '$filter'"
  filters.do: | filter/string |
    topics.do: | topic/string |
      if (matches-levels filter topic) != (matches filter topic):
        throw "wrong match: '$filter' '$topic'"

// All non-empty strings with up to $max-size of the given $parts.
all-strings parts/List max-size/int -> List:
  result := []
  current := [""]
  max-size.repeat:
    next := []
    current.do: | prefix/string | parts.do: next.add "$prefix$it"
    result.add-all next
    current = next
  return result

matches-levels filter/string topic/string -> bool:
  if topic.starts-with "\$" and not filter.starts-with "\$": return false
  filters := filter.split "/"
  levels := topic.split "/"
  filters.size.repeat: | index |
    level := filters[index]
    if level == "#": return true
    if index >= levels.size: return false
    if level != "+" and level != levels[index]: return false
  return filters.size == levels.size
