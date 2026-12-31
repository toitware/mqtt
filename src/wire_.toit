// Copyright (C) 2026 Toit contributors.
// Use of this source code is governed by an MIT-style license that can be
// found in the LICENSE file.

import io
import .bytes_
import .errors
import .last-will
import .packets
import .properties
import .topic-qos
import .topics

/**
A bounded MQTT 3.1.1 codec.

Decoding consumes the entire frame before returning, including publish payloads. If it throws, then
  the connection can't be used anymore.
  The limit applies to the entire encoded packet and is checked before allocating
  its body. Transport errors propagate unchanged; malformed bodies are protocol errors.

The layout of most packets is the same in all versions of the protocol, except that
  MQTT 5 packets contain properties. A subclass for another version overrides the methods
  that deal with these, and with the other differences.
*/
class Wire:
  /**
  The largest number of filters in one packet.

  Each of them needs much more memory than its encoding.
  */
  static MAX-TOPICS ::= 64

  /** The size of the largest packet that is possible: the largest body, and its header. */
  static UNLIMITED ::= MAX-VARINT + 5

  /** The largest packet that this codec accepts. */
  max-packet-size/int

  /**
  The largest packet that the peer accepts.

  The same as $max-packet-size, unless the peer told us otherwise.
  */
  max-outgoing-size/int := ?

  /** Whether $read returns a $SkippedMessagePacket for a message that is too large, instead of throwing. */
  skips-large-messages/bool

  constructor --.max-packet-size=16_384 --.skips-large-messages=false:
    if max-packet-size < 2: throw "INVALID_ARGUMENT"
    max-outgoing-size = max-packet-size

  /** The version, as it is written in CONNECT packets. */
  protocol-level -> int: return 4

  /**
  Reads a packet. Returns null at the end of the $reader.

  If there is an $expected-kind, then throws before reading the body of any other packet.
  */
  read reader/io.Reader --expected-kind/int?=null -> Packet?:
    if not reader.try-ensure-buffered 1: return null
    first := reader.read-byte
    header-size := 1
    size := 0
    terminated := false
    for index := 0; index < 4; index++:
      byte := reader.read-byte
      header-size++
      size |= (byte & 0x7f) << (7 * index)
      if byte & 0x80 == 0:
        if index > 0 and byte == 0: throw (MalformedError "non-minimal length")
        terminated = true
        break
    if not terminated: throw (MalformedError "remaining length exceeds four bytes")
    kind := first >> 4
    if size + header-size > max-packet-size:
      if skips-large-messages and kind == PublishPacket.TYPE: return skip-message_ reader size --flags=(first & 15)
      throw (CapacityError "packet bytes")
    if expected-kind and kind != expected-kind: throw (ProtocolError "expected packet kind $expected-kind")
    flags := first & 15
    if kind != PublishPacket.TYPE and flags != (fixed-flags_ kind): throw (MalformedError "reserved flags")
    // Even a malformed body can't consume bytes of the next frame.
    body := Bytes (read-body_ reader size)
    result/Packet? := null
    failure := catch --unwind=(: it is MqttError or is-memory-error_ it):
      result = decode_ kind flags body
      if not body.is-empty: throw (MalformedError "trailing packet bytes")
      validate_ result
    if failure == "ILLEGAL_UTF_8": throw (MalformedError failure)
    if failure: throw (ProtocolError failure)
    return result

  /** Skips the $size bytes of a message, without keeping them in memory. */
  skip-message_ reader/io.Reader size/int --flags/int -> SkippedMessagePacket:
    qos := (flags >> 1) & 3
    if qos == 3: throw (MalformedError "invalid QoS")
    id-size := qos > 0 ? 2 : 0
    topic-size := size >= 2 ? reader.big-endian.read-uint16 : 0
    payload-size := size - 2 - topic-size - id-size
    if payload-size < 0: throw (MalformedError "truncated message")
    reader.skip topic-size
    id := qos > 0 ? reader.big-endian.read-uint16 : null
    if id == 0: throw (ProtocolError "invalid packet identifier")
    reader.skip payload-size
    return SkippedMessagePacket --qos=qos --packet-id=id

  /**
  Reads $size bytes into a new byte array.

  The payload of a publish packet is a view on this array. Therefore it must not be a view
    on the data of the $reader: a few bytes would keep a whole network packet in memory.
  Copying the data while it arrives needs less memory than buffering all of it first.
  */
  read-body_ reader/io.Reader size/int -> ByteArray:
    body := ByteArray size
    offset := 0
    while offset < size:
      chunk := reader.read --max-size=(size - offset)
      if not chunk: throw io.Reader.UNEXPECTED-END-OF-READER
      body.replace offset chunk
      offset += chunk.size
    return body

  encode packet/Packet -> ByteArray:
    // The same rules apply to locally constructed and received packets.
    result/ByteArray? := null
    failure := catch --unwind=(: it is MqttError or is-memory-error_ it):
      validate_ packet
      result = encode-frame_ packet
    if failure: throw (ProtocolError failure)
    if result.size > max-outgoing-size: throw (CapacityError "packet bytes")
    return result

  encode-frame_ packet/Packet -> ByteArray:
    // The size of the body has a variable length. Reserving the space for the longest one
    // makes it unnecessary to copy the body.
    max-header-size := 5
    capacity := max-header-size + 32
    if packet is PublishPacket: capacity += (packet as PublishPacket).content-size
    buffer := io.Buffer.with-capacity capacity
    buffer.grow-by max-header-size
    encode_ packet buffer
    header := io.Buffer.with-capacity max-header-size
    flags := packet is PublishPacket ? (publish-flags_ (packet as PublishPacket)) : (fixed-flags_ packet.type)
    header.write-byte packet.type << 4 | flags
    body-size := buffer.size - max-header-size
    if body-size > MAX-VARINT: throw (CapacityError "packet bytes")
    write-varint header body-size
    start := max-header-size - header.size
    buffer.put --at=start header.bytes
    return buffer.bytes[start..]

  static fixed-flags_ kind/int -> int:
    has-flag := kind == SubscribePacket.TYPE or kind == UnsubscribePacket.TYPE or kind == PubRelPacket.TYPE
    return has-flag ? 0b0010 : 0

  static publish-flags_ packet/PublishPacket -> int:
    return (packet.duplicate ? 0b1000 : 0) | (packet.qos << 1) | (packet.retain ? 1 : 0)

  // MQTT 3.1.1 doesn't have properties.
  read-properties_ body/Bytes --kind/int -> Properties?: return null
  write-properties_ buffer/io.Buffer properties/Properties? --kind/int -> none:

  /**
  Returns the properties for a message that the broker has stored, and now sends to the client.

  See $Properties.forwarded-bytes for the format of $forwarded.
  */
  message-properties forwarded/ByteArray --expiry-us/int? --subscription-ids/List -> Properties?:
    return null

  /** Decodes the bytes after the fixed header. */
  decode_ kind/int flags/int body/Bytes -> Packet:
    if kind == ConnectPacket.TYPE:
      if body.text != "MQTT": throw "unknown protocol"
      return decode-connect_ --level=body.uint8 body
    if kind == ConnAckPacket.TYPE:
      session-flags := body.uint8
      if session-flags & 0xfe != 0: throw (MalformedError "reserved connack flags")
      return-code := body.uint8
      properties := read-properties_ body --kind=kind
      return ConnAckPacket --return-code=return-code --session-present=(session-flags == 1)
          --properties=properties
    if kind == PublishPacket.TYPE:
      qos := (flags >> 1) & 0b11
      topic := body.text
      id := qos > 0 ? body.uint16 : null
      properties := read-properties_ body --kind=kind
      return PublishPacket topic body.rest
          --qos=qos
          --retain=(flags & 1 != 0)
          --duplicate=(flags & 0b1000 != 0)
          --packet-id=id
          --properties=properties
    if kind == PubAckPacket.TYPE:
      return PubAckPacket --packet-id=body.uint16
    if kind == PubRecPacket.TYPE:
      return PubRecPacket --packet-id=body.uint16
    if kind == PubRelPacket.TYPE:
      return PubRelPacket --packet-id=body.uint16
    if kind == PubCompPacket.TYPE:
      return PubCompPacket --packet-id=body.uint16
    if kind == SubscribePacket.TYPE:
      id := body.uint16
      properties := read-properties_ body --kind=kind
      topics := []
      while not body.is-empty:
        topic := body.text
        options := body.uint8
        if topics.size == MAX-TOPICS: throw "too many topics"
        topics.add (TopicQos topic --max-qos=(options & 0b11) --options=(options & ~0b11))
      return SubscribePacket topics --packet-id=id --properties=properties
    if kind == SubAckPacket.TYPE:
      id := body.uint16
      properties := read-properties_ body --kind=kind
      return SubAckPacket --packet-id=id --qos=(byte-list_ body) --properties=properties
    if kind == UnsubscribePacket.TYPE:
      id := body.uint16
      properties := read-properties_ body --kind=kind
      topics := []
      while not body.is-empty:
        if topics.size == MAX-TOPICS: throw "too many topics"
        topics.add body.text
      return UnsubscribePacket topics --packet-id=id --properties=properties
    if kind == UnsubAckPacket.TYPE:
      return UnsubAckPacket --packet-id=body.uint16
    if kind == PingRespPacket.TYPE:
      return PingRespPacket
    if kind == PingReqPacket.TYPE:
      return PingReqPacket
    if kind == DisconnectPacket.TYPE:
      return DisconnectPacket
    throw (MalformedError "invalid packet kind: $kind")

  /** Decodes the part of the CONNECT packet that follows the protocol level. */
  decode-connect_ --level/int body/Bytes -> ConnectPacket:
    if level != protocol-level: throw (UnsupportedVersionError level)
    flags := body.uint8
    if flags & 1 != 0: throw (MalformedError "reserved connect flag")
    has-will := flags & 0b0000_0100 != 0
    if not has-will and flags & 0b0011_1000 != 0: throw (MalformedError "will flags without will")
    will-qos := (flags >> 3) & 0b11
    validate-qos_ will-qos
    keep-alive := Duration --s=body.uint16
    properties := read-properties_ body --kind=ConnectPacket.TYPE
    client-id := body.text
    will/LastWill? := null
    if has-will:
      will-properties := read-properties_ body --kind=Properties.WILL
      topic := body.text
      will = LastWill topic body.data
          --qos=will-qos
          --retain=(flags & 0b0010_0000 != 0)
          --properties=will-properties
    username := flags & 0b1000_0000 != 0 ? body.text : null
    password := flags & 0b0100_0000 != 0 ? (decode-password_ body.data) : null
    return ConnectPacket client-id
        --clean-session=(flags & 0b0000_0010 != 0)
        --username=username
        --password=password
        --keep-alive=keep-alive
        --last-will=will
        --properties=properties

  static decode-password_ data/ByteArray -> io.Data:
    catch --unwind=(: is-memory-error_ it): return data.to-string
    return data

  /** Encodes everything after the fixed header. */
  encode_ packet/Packet buffer/io.Buffer -> none:
    kind := packet.type
    // All packets that can be acknowledged, and all acknowledgments, start with the
    // identifier. The only exception is PUBLISH.
    if kind == PublishPacket.TYPE:
      p := packet as PublishPacket
      write-data buffer p.topic
      if p.packet-id: buffer.big-endian.write-uint16 p.packet-id
      write-properties_ buffer p.properties --kind=kind
      buffer.write p.payload
      return
    if packet.packet-id: buffer.big-endian.write-uint16 packet.packet-id
    if kind == ConnectPacket.TYPE:
      encode-connect_ (packet as ConnectPacket) buffer
    else if kind == ConnAckPacket.TYPE:
      p := packet as ConnAckPacket
      buffer.write-byte (p.session-present ? 1 : 0)
      buffer.write-byte p.return-code
      write-properties_ buffer p.properties --kind=kind
    else if kind == SubscribePacket.TYPE:
      write-properties_ buffer packet.properties --kind=kind
      (packet as SubscribePacket).topics.do: | entry/TopicQos |
        write-data buffer entry.topic
        buffer.write-byte entry.max-qos | entry.options
    else if kind == SubAckPacket.TYPE:
      write-properties_ buffer packet.properties --kind=kind
      (packet as SubAckPacket).qos.do: buffer.write-byte it
    else if kind == UnsubscribePacket.TYPE:
      write-properties_ buffer packet.properties --kind=kind
      (packet as UnsubscribePacket).topics.do: write-data buffer it

  encode-connect_ packet/ConnectPacket buffer/io.Buffer -> none:
    will := packet.last-will
    flags := 0
    if packet.clean-session: flags |= 0b0000_0010
    if packet.username: flags |= 0b1000_0000
    if packet.password: flags |= 0b0100_0000
    if will: flags |= 0b0000_0100 | (will.qos << 3) | (will.retain ? 0b0010_0000 : 0)
    write-data buffer "MQTT"
    buffer.write-byte protocol-level
    buffer.write-byte flags
    buffer.big-endian.write-uint16 packet.keep-alive.in-s
    write-properties_ buffer packet.properties --kind=ConnectPacket.TYPE
    write-data buffer packet.client-id
    if will:
      write-properties_ buffer will.properties --kind=Properties.WILL
      write-data buffer will.topic
      write-data buffer will.payload
    if packet.username: write-data buffer packet.username
    if packet.password: write-data buffer packet.password

  validate_ packet/Packet -> none:
    if packet is ConnectPacket:
      p := packet as ConnectPacket
      validate-credentials_ p
      if p.username: validate-string p.username --allow-empty
      if p.password and p.password.byte-size > 0xffff: throw "password too long"
      if p.last-will:
        validate-topic p.last-will.topic
        validate-qos_ p.last-will.qos
        if p.last-will.payload.size > 0xffff: throw "will payload too long"
    else if packet is ConnAckPacket:
      p := packet as ConnAckPacket
      validate-return-code_ p.return-code
      if p.return-code != 0 and p.session-present: throw "session present on rejection"
    else if packet is PublishPacket:
      p := packet as PublishPacket
      validate-publish_ p
      validate-qos_ p.qos
      if p.qos == 0 and p.duplicate: throw "duplicate qos zero"
      if p.qos > 0: validate-id_ p.packet-id
      else if p.packet-id: throw "packet id without acknowledgment"
    else if packet is SubscribePacket:
      p := packet as SubscribePacket
      validate-id_ p.packet-id
      if p.topics.is-empty: throw "empty subscription"
      if p.topics.size > MAX-TOPICS: throw "too many topics"
      p.topics.do:
        validate-filter it.topic
        validate-qos_ it.max-qos
        validate-options_ it
    else if packet is UnsubscribePacket:
      p := packet as UnsubscribePacket
      validate-id_ p.packet-id
      if p.topics.is-empty: throw "empty unsubscription"
      if p.topics.size > MAX-TOPICS: throw "too many topics"
      p.topics.do: validate-filter it
    else if packet is AckPacket or packet is PubRelPacket:
      validate-id_ packet.packet-id
      if packet is SubAckPacket:
        p := packet as SubAckPacket
        if p.qos.is-empty: throw "empty suback"
        p.qos.do: validate-granted_ it

  static byte-list_ body/Bytes -> List:
    codes := body.rest
    return List codes.size: codes[it]

  static validate-qos_ qos/int -> none:
    if not 0 <= qos <= 2: throw (MalformedError "invalid qos")

  static validate-id_ id/int?:
    if not id or not 1 <= id <= 0xffff: throw "invalid packet id"

  // The rules that aren't the same for all versions.

  validate-credentials_ packet/ConnectPacket -> none:
    if packet.password and not packet.username: throw "password without username"
    if packet.client-id == "" and not packet.clean-session: throw (IdentifierError "empty")
    validate-string packet.client-id --allow-empty

  validate-return-code_ code/int -> none:
    if not 0 <= code <= 5: throw "connack return code"

  validate-publish_ packet/PublishPacket -> none:
    validate-topic packet.topic

  validate-options_ entry/TopicQos -> none:
    if entry.options != 0: throw "reserved subscription options"

  validate-granted_ qos/int -> none:
    if qos != SubAckPacket.FAILED-SUBSCRIPTION-QOS: validate-qos_ qos
