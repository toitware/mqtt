// Copyright (C) 2026 Toit contributors.
// Use of this source code is governed by an MIT-style license that can be
// found in the LICENSE file.

import io
import .bytes_
import .packets
import .properties
import .reason
import .topic-aliases_
import .topic-qos
import .topics
import .wire_

/**
A bounded MQTT 5 codec.

Peers may only use topic aliases if there are $aliases. In that case, the codec belongs to
  a single connection. Packets never contain an alias outside of this class.
*/
class WireV5 extends Wire:
  aliases/TopicAliases? := null

  constructor --max-packet-size/int --max-outgoing-size/int?=null:
    super --max-packet-size=max-packet-size
    if max-outgoing-size: this.max-outgoing-size = max-outgoing-size

  protocol-level -> int: return 5

  read-properties_ body/Bytes --kind/int -> Properties?:
    return Properties.decode body --kind=kind

  write-properties_ buffer/io.Buffer properties/Properties? --kind/int -> none:
    if properties:
      properties.validate --kind=kind
      properties.encode-to buffer
    else:
      buffer.write-byte 0

  message-properties forwarded/ByteArray --expiry-us/int? --subscription-ids/List -> Properties?:
    result := forwarded.is-empty
        ? Properties
        : Properties.decode (Bytes forwarded) --kind=PublishPacket.TYPE
    changes := {:}
    // Rounded up, so that a message that is still valid doesn't look expired.
    if expiry-us: changes[Properties.MESSAGE-EXPIRY] = (expiry-us + 999_999) / 1_000_000
    if not subscription-ids.is-empty: changes[Properties.SUBSCRIPTION-ID] = subscription-ids
    return changes.is-empty ? result : result.with changes

  decode_ kind/int flags/int body/Bytes -> Packet:
    if kind == ConnAckPacket.TYPE:
      // A broker that doesn't know MQTT 5 answers in the format of its own version.
      if (body.starts-with #[0, ConnAckPacket.UNACCEPTABLE-PROTOCOL-VERSION]) and body.remaining == 2:
        body.rest
        return ConnAckPacket --return-code=ReasonCode.UNSUPPORTED-PROTOCOL-VERSION --properties=Properties
    if PubAckPacket.TYPE <= kind <= PubCompPacket.TYPE:
      id := body.uint16
      reason-code := body.is-empty ? 0 : body.uint8
      properties := read-optional-properties_ body --kind=kind
      if kind == PubAckPacket.TYPE:
        return PubAckPacket --packet-id=id --reason-code=reason-code --properties=properties
      if kind == PubRecPacket.TYPE:
        return PubRecPacket --packet-id=id --reason-code=reason-code --properties=properties
      if kind == PubRelPacket.TYPE:
        return PubRelPacket --packet-id=id --reason-code=reason-code --properties=properties
      return PubCompPacket --packet-id=id --reason-code=reason-code --properties=properties
    if kind == UnsubAckPacket.TYPE:
      id := body.uint16
      properties := read-properties_ body --kind=kind
      return UnsubAckPacket --packet-id=id --reason-codes=(Wire.byte-list_ body) --properties=properties
    if kind == DisconnectPacket.TYPE:
      reason-code := body.is-empty ? 0 : body.uint8
      return DisconnectPacket --reason-code=reason-code
          --properties=(read-optional-properties_ body --kind=kind)
    if kind == AuthPacket.TYPE:
      reason-code := body.is-empty ? 0 : body.uint8
      return AuthPacket --reason-code=reason-code
          --properties=(read-optional-properties_ body --kind=kind)
    packet := super kind flags body
    if packet is PublishPacket and aliases: return aliases.resolve (packet as PublishPacket)
    return packet

  encode-frame_ packet/Packet -> ByteArray:
    if packet is PublishPacket and aliases:
      short := aliases.shorten (packet as PublishPacket)
      if short:
        result := super short
        // Introducing an alias needs a few more bytes.
        if result.size <= max-outgoing-size:
          aliases.remember short
          return result
    return super packet

  read-optional-properties_ body/Bytes --kind/int -> Properties:
    return body.is-empty ? Properties : read-properties_ body --kind=kind

  encode_ packet/Packet buffer/io.Buffer -> none:
    super packet buffer
    if packet is PublishResponsePacket:
      write-reason_ buffer packet (packet as PublishResponsePacket).reason-code
    else if packet is UnsubAckPacket:
      write-properties_ buffer packet.properties --kind=packet.type
      (packet as UnsubAckPacket).reason-codes.do: buffer.write-byte it
    else if packet is DisconnectPacket:
      write-reason_ buffer packet (packet as DisconnectPacket).reason-code
    else if packet is AuthPacket:
      write-reason_ buffer packet (packet as AuthPacket).reason-code

  /** Success without properties is the default, and isn't written. */
  write-reason_ buffer/io.Buffer packet/Packet code/int -> none:
    if code == 0 and (not packet.properties or packet.properties.is-empty): return
    buffer.write-byte code
    write-properties_ buffer packet.properties --kind=packet.type

  validate_ packet/Packet -> none:
    super packet
    if packet is UnsubAckPacket and (packet as UnsubAckPacket).reason-codes.is-empty:
      throw "empty unsuback"
    if packet is AuthPacket:
      code := (packet as AuthPacket).reason-code
      if code != AuthPacket.SUCCESS and code != AuthPacket.CONTINUE and code != AuthPacket.REAUTHENTICATE:
        throw "auth reason code"

  validate-credentials_ packet/ConnectPacket -> none:
    // The broker chooses an ID if there is none, and a password doesn't need a username.
    validate-string packet.client-id --allow-empty

  validate-return-code_ code/int -> none:
    if code != 0 and code < 0x80: throw "connack reason code"

  validate-publish_ packet/PublishPacket -> none:
    if packet.properties and packet.properties[Properties.TOPIC-ALIAS]:
      throw (ViolationError ReasonCode.TOPIC-ALIAS-INVALID "topic alias")
    super packet

  validate-options_ entry/TopicQos -> none:
    if entry.retain-handling > 2 or entry.options & 0b1100_0000 != 0:
      throw "invalid subscription options"

  validate-granted_ qos/int -> none:
    if qos > 2 and qos < 0x80: throw "suback reason code"
