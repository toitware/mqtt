// Copyright (C) 2026 Toit contributors.
// Use of this source code is governed by an MIT-style license that can be
// found in the LICENSE file.

/**
A broker for clients that use MQTT 5 or MQTT 3.1.1.

Programs that only import the `mqtt.broker` library don't contain any code for MQTT 5.
*/

import .broker as v3
import .broker-state
import .bytes
import .errors
import .link
import .packets
import .payload-store
import .properties
import .reason
import .topic-qos
import .wire
import .wire-v5

export BrokerLimits PayloadStore MemoryPayloadStore

/**
An embedded broker for MQTT 5 and MQTT 3.1.1, with explicit resource budgets.

It works like the broker for MQTT 3.1.1; see $v3.Broker. Clients with different versions can
  exchange messages. Clients that use MQTT 3.1.1 don't get the $Properties of a message.

The properties of stored messages count as part of the payload.

The broker drops messages that expire before it can send them, publishes wills after their
  delay, and removes expired sessions, without a call to $expire-sessions. If it can't store a
  message with QoS 1 or 2, then it tells an MQTT 5 client so, instead of closing the connection.

It doesn't support shared subscriptions, topic aliases, and authentication with AUTH
  packets, and tells the clients so.
*/
class Broker extends v3.Broker:
  /** Constructs a broker. See $(v3.Broker.constructor listener). */
  constructor listener/Listener --limits/BrokerLimits=BrokerLimits
      --store/PayloadStore=MemoryPayloadStore
      --authenticate/Lambda?=null:
    super listener --limits=limits --store=store --authenticate=authenticate
        --wire=(NegotiatingWire_ --max-packet-size=limits.packet-bytes)

  /** See $super. */
  start -> none:
    super
    task --background::
      // If this fails, then the storage has failed, and the broker has stopped.
      catch: while state_.wait-expired: expire-sessions

  /**
  Variant of $(super topic payload).

  The $properties describe the message to receivers that use MQTT 5.
  */
  publish topic/string payload/ByteArray --qos/int=1 --retain/bool=false
      --properties/Properties?=null -> none:
    if properties: properties.validate --kind=PublishPacket.TYPE
    // Never null, so that the packet is checked with the rules of MQTT 5.
    publish_ topic payload --qos=qos --retain=retain --properties=(properties or Properties)

  wire-for_ request/ConnectPacket -> Wire:
    if not request.properties: return (wire_ as NegotiatingWire_).v3
    if request.properties[Properties.AUTHENTICATION-METHOD]:
      throw (ViolationError ReasonCode.BAD-AUTHENTICATION-METHOD "extended authentication")
    return BrokerWire_ --max-packet-size=limits_.packet-bytes
        --max-outgoing-size=(request.properties[Properties.MAXIMUM-PACKET-SIZE] or limits_.packet-bytes)

  connack_ request/ConnectPacket attachment/Attachment_ -> ConnAckPacket:
    if not request.properties: return super request attachment
    session := attachment.session
    expiry := session.expiry-us / 1_000_000
    requested-expiry := request.properties[Properties.SESSION-EXPIRY] or 0
    return ConnAckPacket --session-present=attachment.resumed
        --properties=Properties.from-map {
          Properties.SESSION-EXPIRY: expiry == requested-expiry ? null : expiry,
          Properties.ASSIGNED-CLIENT-ID: request.client-id == "" ? session.id : null,
          Properties.RECEIVE-MAXIMUM: min 0xffff limits_.unreleased-per-session,
          Properties.MAXIMUM-PACKET-SIZE: limits_.packet-bytes,
          Properties.SHARED-AVAILABLE: 0,
        }

  refusal_ request/ConnectPacket? failure/any -> ConnAckPacket?:
    // There is no request if it was invalid. Only MQTT 5 has violations with their own code.
    is-v5 := request ? request.properties != null : failure is ViolationError
    if not is-v5: return super request failure
    code := failure is v3.NotAuthorizedError_
        ? ReasonCode.NOT-AUTHORIZED
        : ReasonCode.from-failure failure
    return ConnAckPacket --return-code=code --properties=Properties

  publish-refusal_ request/ConnectPacket packet/PublishPacket failure/any -> Packet?:
    if not request.properties or packet.qos == 0 or failure is not CapacityError: return null
    code := ReasonCode.QUOTA-EXCEEDED
    if packet.qos == 2: return PubRecPacket --packet-id=packet.packet-id --reason-code=code
    return PubAckPacket --packet-id=packet.packet-id --reason-code=code

  farewell_ request/ConnectPacket connection/PacketConnection_ failure/any -> none:
    if not request.properties: return
    code := ReasonCode.from-failure failure
    if failure == DEADLINE-EXCEEDED-ERROR:
      code = ReasonCode.KEEP-ALIVE-TIMEOUT
    else if failure is ConnectionError:
      if failure.kind != "REPLACED_CONNECTION": return  // The client can't be reached anymore.
      code = ReasonCode.SESSION-TAKEN-OVER
    catch: connection.write (DisconnectPacket --reason-code=code)

/** Decodes the first packet of a client, and works out which version the client uses. */
class NegotiatingWire_ extends WireV5:
  v3/Wire

  constructor --max-packet-size/int:
    v3 = Wire --max-packet-size=max-packet-size
    super --max-packet-size=max-packet-size

  decode-connect_ --level/int body/Bytes -> ConnectPacket:
    if level == v3.protocol-level: return v3.decode-connect_ --level=level body
    return super --level=level body

  validate_ packet/Packet -> none:
    // Only packets of MQTT 5 have properties.
    if packet.properties: super packet
    else: v3.validate_ packet

  /** The answer to an unsupported version, which is the same for all of them. */
  write-properties_ buffer properties/Properties? --kind/int -> none:
    if properties: super buffer properties --kind=kind

/** The broker's end of an MQTT 5 connection. */
class BrokerWire_ extends WireV5:
  constructor --max-packet-size/int --max-outgoing-size/int:
    super --max-packet-size=max-packet-size --max-outgoing-size=max-outgoing-size

  validate-options_ entry/TopicQos -> none:
    super entry
    if entry.topic.starts-with "\$share/":
      throw (ViolationError ReasonCode.SHARED-SUBSCRIPTIONS-NOT-SUPPORTED "shared subscription")
