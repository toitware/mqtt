// Copyright (C) 2026 Toit contributors.
// Use of this source code is governed by an MIT-style license that can be
// found in the LICENSE file.

import io
import .bytes_
import .errors
import .packets
import .topics

/** A name with a value. The same name may appear more than once, and the order is kept. */
class UserProperty:
  name/string
  value/string
  constructor .name .value:

  operator == other -> bool:
    return other is UserProperty and name == other.name and value == other.value

  stringify -> string: return "$name=$value"

/**
The properties of an MQTT 5 packet.

Applications use them to describe a message; see the constructor. The other properties
  are for the protocol itself, and are only accessible by their identifier.

This class is the marker for MQTT 5: the parts that are shared with MQTT 3.1.1 have
  nullable references to it, but only the MQTT 5 libraries create instances. The
  compiler thus drops it from programs that only use MQTT 3.1.1. Keep it that way.
*/
class Properties:
  static PAYLOAD-FORMAT ::= 0x01
  static MESSAGE-EXPIRY ::= 0x02
  static CONTENT-TYPE ::= 0x03
  static RESPONSE-TOPIC ::= 0x08
  static CORRELATION-DATA ::= 0x09
  static SUBSCRIPTION-ID ::= 0x0b
  static SESSION-EXPIRY ::= 0x11
  static ASSIGNED-CLIENT-ID ::= 0x12
  static SERVER-KEEP-ALIVE ::= 0x13
  static AUTHENTICATION-METHOD ::= 0x15
  static AUTHENTICATION-DATA ::= 0x16
  static REQUEST-PROBLEM-INFORMATION ::= 0x17
  static WILL-DELAY ::= 0x18
  static REQUEST-RESPONSE-INFORMATION ::= 0x19
  static RESPONSE-INFORMATION ::= 0x1a
  static SERVER-REFERENCE ::= 0x1c
  static REASON-STRING ::= 0x1f
  static RECEIVE-MAXIMUM ::= 0x21
  static TOPIC-ALIAS-MAXIMUM ::= 0x22
  static TOPIC-ALIAS ::= 0x23
  static MAXIMUM-QOS ::= 0x24
  static RETAIN-AVAILABLE ::= 0x25
  static USER-PROPERTY ::= 0x26
  static MAXIMUM-PACKET-SIZE ::= 0x27
  static WILDCARD-AVAILABLE ::= 0x28
  static SUBSCRIPTION-ID-AVAILABLE ::= 0x29
  static SHARED-AVAILABLE ::= 0x2a

  /** Stands for the properties of the last will, which are inside of a CONNECT packet. */
  static WILL ::= 0

  // The representations.
  static BYTE_ ::= 0
  static UINT16_ ::= 1
  static UINT32_ ::= 2
  static VARINT_ ::= 3
  static STRING_ ::= 4
  static BINARY_ ::= 5
  static PAIR_ ::= 6

  static MESSAGE_ ::= [WILL, PublishPacket.TYPE]
  static HANDSHAKE_ ::= [ConnectPacket.TYPE, ConnAckPacket.TYPE]
  static AUTHENTICATION_ ::= [ConnectPacket.TYPE, ConnAckPacket.TYPE, AuthPacket.TYPE]
  static CONNACK_ ::= [ConnAckPacket.TYPE]

  /** The representation of each property, and the packets that can have it. */
  static SPECIFICATION_ ::= {
    PAYLOAD-FORMAT: [BYTE_, MESSAGE_],
    MESSAGE-EXPIRY: [UINT32_, MESSAGE_],
    CONTENT-TYPE: [STRING_, MESSAGE_],
    RESPONSE-TOPIC: [STRING_, MESSAGE_],
    CORRELATION-DATA: [BINARY_, MESSAGE_],
    SUBSCRIPTION-ID: [VARINT_, [PublishPacket.TYPE, SubscribePacket.TYPE]],
    SESSION-EXPIRY: [UINT32_, [ConnectPacket.TYPE, ConnAckPacket.TYPE, DisconnectPacket.TYPE]],
    ASSIGNED-CLIENT-ID: [STRING_, CONNACK_],
    SERVER-KEEP-ALIVE: [UINT16_, CONNACK_],
    AUTHENTICATION-METHOD: [STRING_, AUTHENTICATION_],
    AUTHENTICATION-DATA: [BINARY_, AUTHENTICATION_],
    REQUEST-PROBLEM-INFORMATION: [BYTE_, [ConnectPacket.TYPE]],
    WILL-DELAY: [UINT32_, [WILL]],
    REQUEST-RESPONSE-INFORMATION: [BYTE_, [ConnectPacket.TYPE]],
    RESPONSE-INFORMATION: [STRING_, CONNACK_],
    SERVER-REFERENCE: [STRING_, [ConnAckPacket.TYPE, DisconnectPacket.TYPE]],
    REASON-STRING: [STRING_, [ConnAckPacket.TYPE, PubAckPacket.TYPE, PubRecPacket.TYPE,
        PubRelPacket.TYPE, PubCompPacket.TYPE, SubAckPacket.TYPE, UnsubAckPacket.TYPE,
        DisconnectPacket.TYPE, AuthPacket.TYPE]],
    RECEIVE-MAXIMUM: [UINT16_, HANDSHAKE_],
    TOPIC-ALIAS-MAXIMUM: [UINT16_, HANDSHAKE_],
    TOPIC-ALIAS: [UINT16_, [PublishPacket.TYPE]],
    MAXIMUM-QOS: [BYTE_, CONNACK_],
    RETAIN-AVAILABLE: [BYTE_, CONNACK_],
    USER-PROPERTY: [PAIR_, null],  // Allowed everywhere.
    MAXIMUM-PACKET-SIZE: [UINT32_, HANDSHAKE_],
    WILDCARD-AVAILABLE: [BYTE_, CONNACK_],
    SUBSCRIPTION-ID-AVAILABLE: [BYTE_, CONNACK_],
    SHARED-AVAILABLE: [BYTE_, CONNACK_],
  }

  static MAX-UINT32 ::= 0xffff_ffff

  /**
  The largest number of user properties of a packet.

  They need much more memory than their encoding. Without this limit, a small packet could use
    all the memory of an ESP32.
  */
  static MAX-USER-PROPERTIES ::= 64

  /** Values by identifier. The user properties and subscription identifiers are lists. */
  values_/Map ::= {:}
  byte-size_/int? := null

  /**
  Constructs the properties of a message.

  If $is-text is true, then the payload is UTF-8 text.
  The $expiry is the time that the message is still useful for. It has whole seconds. The
    broker drops the message if it can't deliver it in time. With an expiry of zero, most
    brokers don't deliver it at all. The time starts when the broker gets
    the message, and doesn't include the time that the client had to wait for a connection.
  The $content-type describes the payload, usually with a MIME type.
  The receiver of a request should send the answer to the $response-topic, together with the
    $correlation-data of the request.
  The $user-properties are a list of at most $MAX-USER-PROPERTIES $UserProperty objects.
  */
  constructor
      --is-text/bool=false
      --expiry/Duration?=null
      --content-type/string?=null
      --response-topic/string?=null
      --correlation-data/ByteArray?=null
      --user-properties/List=[]:
    if is-text: values_[PAYLOAD-FORMAT] = 1
    if expiry: values_[MESSAGE-EXPIRY] = to-seconds expiry
    if content-type: values_[CONTENT-TYPE] = content-type
    if response-topic: values_[RESPONSE-TOPIC] = response-topic
    if correlation-data: values_[CORRELATION-DATA] = correlation-data.copy
    if not user-properties.is-empty:
      check-type_ USER-PROPERTY user-properties
      values_[USER-PROPERTY] = user-properties.copy

  /**
  Constructs properties with copies of the given values. Values that are null are ignored.

  The keys are constants of this class. The user properties are a list of $UserProperty objects.
  */
  constructor.from-map values/Map:
    values.do: | id/int value |
      // The caller might reuse a buffer while the packet still waits.
      if value is ByteArray or value is List: value = value.copy
      if value != null:
        check-type_ id value
        values_[id] = value

  /**
  Decodes and validates the properties of a packet of the given $kind, or of the $WILL.

  Ignores user properties after the first $MAX-USER-PROPERTIES. An error would allow any
    publisher to disconnect the receivers of its message.
  */
  constructor.decode body/Bytes --kind/int:
    fields := Bytes (body.read body.varint)
    while not fields.is-empty:
      // All identifiers are smaller than 128. So a varint is a single byte.
      id := fields.uint8
      specification := SPECIFICATION_.get id --if-absent=: throw (MalformedError "unknown property $id")
      if specification[1] and not specification[1].contains kind: throw (MalformedError "misplaced property $id")
      value := decode-value_ specification[0] fields
      check-value_ id value
      if id == USER-PROPERTY or (id == SUBSCRIPTION-ID and kind == PublishPacket.TYPE):
        list/List := values_.get id --init=: []
        if id == USER-PROPERTY and list.size >= MAX-USER-PROPERTIES: continue
        list.add value
      else:
        if values_.contains id: throw "duplicate property $id"
        values_[id] = value

  static to-seconds duration/Duration -> int:
    seconds := duration.in-s
    if not 0 <= seconds <= MAX-UINT32 or duration.in-us % 1_000_000 != 0: throw "INVALID_ARGUMENT"
    return seconds

  /**
  Returns the value of the property with the given $id, or null.

  Byte arrays and lists are copies, since a packet might still need its properties.
  */
  operator [] id/int -> any:
    value := values_.get id
    return value is ByteArray or value is List ? value.copy : value

  is-empty -> bool: return values_.is-empty

  /** Whether the payload is UTF-8 text. */
  is-text -> bool: return (values_.get PAYLOAD-FORMAT) == 1

  /** The time that the message is still useful for. Null if it doesn't expire. */
  expiry -> Duration?:
    return values_.get MESSAGE-EXPIRY --if-present=: Duration --s=it

  /** The type of the payload, usually a MIME type. */
  content-type -> string?: return values_.get CONTENT-TYPE

  /** The topic for the response to this message. */
  response-topic -> string?: return values_.get RESPONSE-TOPIC

  /** The data that the response to this message must have as well. */
  correlation-data -> ByteArray?: return this[CORRELATION-DATA]

  /** A list of $UserProperty objects. */
  user-properties -> List: return this[USER-PROPERTY] or []

  /** Returns a copy, where the given $values replace the current ones. Null removes a value. */
  with values/Map -> Properties:
    merged := values_.copy
    values.do: | id/int value | merged[id] = value
    return Properties.from-map merged

  /** Checks the values, and that a packet of the given $kind can have all these properties. */
  validate --kind/int -> none:
    values_.do: | id/int value |
      packets := SPECIFICATION_[id][1]
      if packets and not packets.contains kind: throw "misplaced property $id"
      if id == USER-PROPERTY and value.size > MAX-USER-PROPERTIES: throw "too many user properties"
      if value is List: value.do: check-value_ id it
      else: check-value_ id value

  /** The size of the encoded properties, including the length field. */
  byte-size -> int:
    if not byte-size_:
      buffer := io.Buffer
      encode-to buffer
      byte-size_ = buffer.size
    return byte-size_

  /**
  The encoded properties that a broker must forward together with a message.

  Empty if there are none. The broker handles the other properties itself.
  */
  forwarded-bytes -> ByteArray:
    forwarded := with {
      MESSAGE-EXPIRY: null,
      WILL-DELAY: null,
      SUBSCRIPTION-ID: null,
      TOPIC-ALIAS: null,
    }
    if forwarded.is-empty: return #[]
    buffer := io.Buffer
    forwarded.encode-to buffer
    return buffer.bytes

  encode-to buffer/io.Buffer -> none:
    fields := io.Buffer
    values_.do: | id/int value |
      representation := SPECIFICATION_[id][0]
      if value is List: value.do: encode-value_ fields id representation it
      else: encode-value_ fields id representation value
    write-varint buffer fields.size
    buffer.write fields.bytes

  static encode-value_ buffer/io.Buffer id/int representation/int value -> none:
    buffer.write-byte id
    if representation == BYTE_: buffer.write-byte value
    else if representation == UINT16_: buffer.big-endian.write-uint16 value
    else if representation == UINT32_: buffer.big-endian.write-uint32 value
    else if representation == VARINT_: write-varint buffer value
    else if representation == STRING_ or representation == BINARY_: write-data buffer value
    else:
      write-data buffer value.name
      write-data buffer value.value

  static decode-value_ representation/int body/Bytes -> any:
    if representation == BYTE_: return body.uint8
    if representation == UINT16_: return body.uint16
    if representation == UINT32_: return body.uint32
    if representation == VARINT_: return body.varint
    if representation == STRING_: return body.text
    if representation == BINARY_: return body.data
    return UserProperty body.text body.text

  /** Throws if the $value has the wrong type for the property. For values of the application. */
  static check-type_ id/int value -> none:
    specification := SPECIFICATION_.get id --if-absent=: throw "INVALID_ARGUMENT"
    representation := specification[0]
    is-valid := false
    if representation == PAIR_: is-valid = value is List and value.every: it is UserProperty
    else if representation == STRING_: is-valid = value is string
    else if representation == BINARY_: is-valid = value is ByteArray
    else if id == SUBSCRIPTION-ID and value is List: is-valid = value.every: it is int
    else: is-valid = value is int
    if not is-valid: throw "INVALID_ARGUMENT"

  static check-value_ id/int value -> none:
    representation := SPECIFICATION_[id][0]
    if representation == BYTE_:
      if not 0 <= value <= 1: throw "invalid value for property $id"
    else if representation == UINT16_:
      if not 0 <= value <= 0xffff: throw "invalid value for property $id"
    else if representation == UINT32_:
      if not 0 <= value <= MAX-UINT32: throw "invalid value for property $id"
    else if representation == VARINT_:
      if not 0 <= value <= MAX-VARINT: throw "invalid value for property $id"
    else if representation == STRING_:
      validate-string value --allow-empty
    else if representation == PAIR_:
      validate-string value.name --allow-empty
      validate-string value.value --allow-empty
    else if representation == BINARY_:
      if value.size > 0xffff: throw "property $id too long"
    if id == RESPONSE-TOPIC: validate-topic value
    // An invalid topic alias has its own reason code, and isn't handled here.
    if id == RECEIVE-MAXIMUM or id == MAXIMUM-PACKET-SIZE or id == SUBSCRIPTION-ID:
      if value == 0: throw "property $id is zero"

  stringify -> string:
    // Logs should not contain any secrets.
    if values_.contains AUTHENTICATION-DATA: return "$(with {AUTHENTICATION-DATA: null})"
    return "$values_"
