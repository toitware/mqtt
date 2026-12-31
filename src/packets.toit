// Copyright (C) 2021 Toitware ApS. All rights reserved.
// Use of this source code is governed by an MIT-style license that can be
// found in the LICENSE file.

import io
import .last-will
import .properties
import .topic-qos
import .wire_ // For toitdoc.

/**
A control packet.

Packets are plain data, and are the same for all protocol versions. The wire of a
  connection knows how a version represents them; see $Wire.encode and $Wire.read.
*/
abstract class Packet:
  type/int

  /** The identifier of packets that are acknowledged, and of the acknowledgments. */
  packet-id/int? := null

  /**
  The properties of an MQTT 5 packet.

  Always null for MQTT 3.1.1, and never null in a packet that was read from an MQTT 5
    connection. Programs that only use MQTT 3.1.1 never create an instance of
    $Properties, and thus don't contain any of its code.
  */
  properties/Properties? := ?

  constructor .type --.packet-id=null --.properties=null:

/** A packet that acknowledges a packet of the receiver, which has the same identifier. */
interface AckPacket:
  packet-id -> int?

class ConnectPacket extends Packet:
  static TYPE ::= 1

  client-id /string
  clean-session /bool
  username /string?
  /** A string, or a byte array if the password isn't valid UTF-8. */
  password /io.Data?
  keep-alive /Duration
  /** The broker removes the will from the packet when it is part of the session. */
  last-will /LastWill? := ?

  constructor .client-id --.clean-session --.username --.password --.keep-alive --.last-will
      --properties/Properties?=null:
    super TYPE --properties=properties

  stringify -> string:
    return "Connect: $client-id"
        + " $(clean-session ? "clean": "reuse")"
        + " $(last-will ? "last-will-for-$last-will.topic" : "no-last-will")"
        + " $(username ? "with-username-$username" : "no-username")"
        + " $(password ? "with-password" : "no-password")"
        + " $keep-alive"

class ConnAckPacket extends Packet:
  static TYPE ::= 2

  static UNACCEPTABLE-PROTOCOL-VERSION ::= 0x01
  static IDENTIFIER-REJECTED ::= 0x02
  static SERVER-UNAVAILABLE ::= 0x03
  static BAD-USERNAME-OR-PASSWORD ::= 0x04
  static NOT-AUTHORIZED ::= 0x05

  /** One of the constants of this class, or an MQTT 5 reason code. Zero for success. */
  return-code /int
  session-present /bool

  constructor --.return-code=0 --.session-present=false --properties/Properties?=null:
    super TYPE --properties=properties

  stringify -> string:
    return "ConnAck: $return-code $session-present"

class PublishPacket extends Packet:
  static TYPE ::= 3

  topic /string
  payload /ByteArray
  qos /int
  retain /bool
  /** Whether this packet might have been sent before. */
  duplicate /bool := ?

  constructor .topic .payload --.qos --.retain --packet-id/int? --.duplicate=false
      --properties/Properties?=null:
    super TYPE --packet-id=packet-id --properties=properties

  /** Returns a copy with a different $topic and different $properties. */
  with topic/string properties/Properties? -> PublishPacket:
    return PublishPacket topic payload --qos=qos --retain=retain --packet-id=packet-id
        --duplicate=duplicate
        --properties=properties

  /** The number of bytes that are charged to a queue that contains this packet. */
  content-size -> int:
    return topic.size + payload.size + (properties ? properties.byte-size : 0)

  stringify -> string:
    result := "Publish$(packet-id ? "($packet-id)" : "")"
            + " topic=$topic"
            + " qos=$qos"
            + " $(duplicate ? "dup" : "no-dup")"
            + " $(retain ? "retain" : "no-retain")"
            + " $payload.size bytes"
    sub-payload := payload[..min 15 payload.size]
    if (sub-payload.every: it < 128):
      result += " \"$(sub-payload.to-string-non-throwing)\""
    else:
      result += " $sub-payload"
    if sub-payload.size < payload.size:
      result += " ..."
    return result

/**
A received message that was too large.

Stands for a $PublishPacket. The receiver has to acknowledge it, because the sender would
  otherwise send it again.
*/
class SkippedMessagePacket extends Packet:
  qos /int

  constructor --.qos --packet-id/int?:
    super PublishPacket.TYPE --packet-id=packet-id

  stringify -> string:
    return "SkippedMessage$(packet-id ? "($packet-id)" : "") qos=$qos"

/** A packet of the handshake that acknowledges a $PublishPacket. */
abstract class PublishResponsePacket extends Packet:
  /** The MQTT 5 reason code if the receiver doesn't know the packet identifier. */
  static UNKNOWN-ID ::= 0x92

  /** An MQTT 5 reason code. Always zero for MQTT 3.1.1. */
  reason-code /int

  constructor type/int --packet-id/int --.reason-code --properties/Properties?:
    super type --packet-id=packet-id --properties=properties

/** The answer to a message with QoS 1. */
class PubAckPacket extends PublishResponsePacket implements AckPacket:
  static TYPE ::= 4

  constructor --packet-id/int --reason-code/int=0 --properties/Properties?=null:
    super TYPE --packet-id=packet-id --reason-code=reason-code --properties=properties

  stringify -> string:
    return "PubAck($packet-id)"

/** The answer to a message with QoS 2. The receiver now owns the message. */
class PubRecPacket extends PublishResponsePacket implements AckPacket:
  static TYPE ::= 5

  constructor --packet-id/int --reason-code/int=0 --properties/Properties?=null:
    super TYPE --packet-id=packet-id --reason-code=reason-code --properties=properties

  stringify -> string:
    return "PubRec($packet-id)"

/** The answer to a $PubRecPacket. The sender won't send the message again. */
class PubRelPacket extends PublishResponsePacket:
  static TYPE ::= 6

  constructor --packet-id/int --reason-code/int=0 --properties/Properties?=null:
    super TYPE --packet-id=packet-id --reason-code=reason-code --properties=properties

  stringify -> string:
    return "PubRel($packet-id)"

/** The answer to a $PubRelPacket. The packet identifier can be used again. */
class PubCompPacket extends PublishResponsePacket implements AckPacket:
  static TYPE ::= 7

  constructor --packet-id/int --reason-code/int=0 --properties/Properties?=null:
    super TYPE --packet-id=packet-id --reason-code=reason-code --properties=properties

  stringify -> string:
    return "PubComp($packet-id)"

class SubscribePacket extends Packet:
  static TYPE ::= 8

  topics/List/*<TopicQos>*/

  constructor .topics --packet-id/int --properties/Properties?=null:
    super TYPE --packet-id=packet-id --properties=properties

  stringify -> string:
    result := "Subscribe($packet-id)"
    topics.do: | topic-qos/TopicQos |
      result += " $topic-qos.topic-$topic-qos.max-qos"
    return result

class SubAckPacket extends Packet implements AckPacket:
  static TYPE ::= 9

  /** The qos value for a failed subscription. Larger values are MQTT 5 reason codes. */
  static FAILED-SUBSCRIPTION-QOS ::= 0x80

  qos /List  // The list of qos matches the list of topics from the SubPacket.

  constructor --packet-id/int --.qos --properties/Properties?=null:
    super TYPE --packet-id=packet-id --properties=properties

  stringify -> string:
    return "SubAck($packet-id)"

class UnsubscribePacket extends Packet:
  static TYPE ::= 10

  topics/List/*<string>*/

  constructor .topics --packet-id/int --properties/Properties?=null:
    super TYPE --packet-id=packet-id --properties=properties

  stringify -> string:
    result := "Unsubscribe($packet-id)"
    topics.do: | topic/string |
      result += " $topic"
    return result

class UnsubAckPacket extends Packet implements AckPacket:
  static TYPE ::= 11

  /** One MQTT 5 reason code for each topic. Not sent to, and empty from, MQTT 3.1.1 peers. */
  reason-codes /List

  constructor --packet-id/int --.reason-codes=[] --properties/Properties?=null:
    super TYPE --packet-id=packet-id --properties=properties

  stringify -> string:
    return "UnsubAck($packet-id)"

class PingReqPacket extends Packet:
  static TYPE ::= 12

  constructor:
    super TYPE

  stringify -> string:
    return "Ping request"

class PingRespPacket extends Packet:
  static TYPE ::= 13

  constructor:
    super TYPE

  stringify -> string:
    return "Ping response"

class DisconnectPacket extends Packet:
  static TYPE ::= 14

  /** An MQTT 5 reason code. Always zero for MQTT 3.1.1. */
  reason-code /int

  constructor --.reason-code=0 --properties/Properties?=null:
    super TYPE --properties=properties

  stringify -> string:
    return "Disconnect"

/** A step of an exchange that authenticates the client. Only exists in MQTT 5. */
class AuthPacket extends Packet:
  static TYPE ::= 15

  static SUCCESS ::= 0x00
  static CONTINUE ::= 0x18
  static REAUTHENTICATE ::= 0x19

  /** One of the constants of this class. */
  reason-code /int

  constructor --.reason-code --properties/Properties?:
    super TYPE --properties=properties

  stringify -> string:
    return "Auth: $reason-code"
