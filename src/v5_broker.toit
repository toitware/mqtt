// Copyright (C) 2026 Toit contributors.
// Use of this source code is governed by an MIT-style license that can be
// found in the LICENSE file.

/**
A broker for clients that use MQTT 5 or MQTT 3.1.1.

Programs that only import the `mqtt.broker` library don't contain any code for MQTT 5.
*/

import io
import log
import .authentication
import .broker as v3
import .broker-state_
import .bytes_
import .errors
import .link
import .packets
import .payload-store
import .properties
import .reason
import .shared-subscriptions_
import .topic-aliases_
import .topic-qos
import .wire_
import .wire-v5_

export Authentication BrokerLimits ConnectPacket PayloadStore MemoryPayloadStore StorageError
export Listener Link TcpListener MqttError ConnectionError ProtocolError CapacityError
export Properties UserProperty ReasonCode

/**
An embedded broker for MQTT 5 and MQTT 3.1.1, with explicit resource budgets.

It works like the broker for MQTT 3.1.1; see $v3.Broker. Clients with different versions can
  exchange messages. Clients that use MQTT 3.1.1 don't get the $Properties of a message.

The properties of stored messages count as part of the payload.

The broker drops messages that expire before it can send them, publishes wills after their
  delay, and removes expired sessions, without a call to $expire-sessions. If it can't store a
  message with QoS 1 or 2, then it tells an MQTT 5 client so, instead of closing the connection.

Clients that subscribe to `\$share/<group>/<filter>` share the messages. The broker prefers
  sessions that are connected, and takes turns.
*/
class Broker extends v3.Broker:
  max-topic-aliases_/int
  authentication_/Map

  /**
  Constructs a broker. See $(v3.Broker.constructor listener).

  The $authentication map contains a lambda for each supported method of the authentication
    packets of MQTT 5. It is called with the $ConnectPacket for each exchange, and returns an
    $Authentication object. A client that uses one of these methods doesn't need the approval of
    the $authenticate lambda. When a client authenticates again, then the lambda gets the same
    $ConnectPacket. The $Authentication should then only accept the same user, since the client
    keeps its session. If the map isn't empty, but there is no $authenticate lambda, then
    all clients have to use one of these methods.
  The broker doesn't know the user of a client that authenticates with one of these methods. If
    these users don't trust each other, then the $Authentication must also check that the user is
    allowed to have the $ConnectPacket.client-id. Otherwise they can take over sessions of each other.

  If $max-topic-aliases is greater than zero, then each client can replace that many topics
    with a number. The broker keeps these topics in memory for each connection, in
    addition to the $limits.
  */
  constructor listener/Listener --limits/BrokerLimits=BrokerLimits
      --store/PayloadStore=MemoryPayloadStore
      --authenticate/Lambda?=null
      --authentication/Map={:}
      --max-topic-aliases/int=0
      --logger/log.Logger=log.default:
    if not 0 <= max-topic-aliases <= 0xffff: throw "INVALID_ARGUMENT"
    max-topic-aliases_ = max-topic-aliases
    authentication_ = authentication
    super listener --limits=limits --store=store --authenticate=authenticate
        --logger=logger
        --wire_=(NegotiatingWire_ --max-packet-size=limits.packet-bytes)
        --shared_=SharedSubscriptions

  /** See $super. */
  start -> none:
    super
    task --background::
      // After any other failure the storage has failed, and the broker has stopped.
      while is-memory-error_ (catch: while state_.wait-expired: expire-sessions):
        catch: tasks_.pause (Duration --s=1)

  /**
  Variant of $(super topic payload).

  The $properties describe the message to receivers that use MQTT 5.
  */
  publish topic/string payload/io.Data --qos/int=1 --retain/bool=false
      --properties/Properties?=null -> none:
    if properties: properties.validate --kind=PublishPacket.TYPE
    // Never null, so that the packet is checked with the rules of MQTT 5.
    publish_ topic payload --qos=qos --retain=retain --properties=(properties or Properties)

  wire-for_ request/ConnectPacket -> Wire:
    if not request.properties: return (wire_ as NegotiatingWire_).v3
    wire := BrokerWire_ --max-packet-size=limits_.packet-bytes
        // Without this property there is no limit. Packets can be a bit larger than the ones that
        // the broker accepts, because they can have more properties, and no topic alias.
        --max-outgoing-size=(request.properties[Properties.MAXIMUM-PACKET-SIZE] or Wire.UNLIMITED)
    if max-topic-aliases_ > 0:
      wire.aliases = TopicAliases --max-incoming=max-topic-aliases_ --max-topic-size=limits_.topic-bytes
      wire.aliases.max-outgoing =
          min max-topic-aliases_ (request.properties[Properties.TOPIC-ALIAS-MAXIMUM] or 0)
    return wire

  authorize_ request/ConnectPacket connection/PacketConnection_ -> none:
    method := request.properties and request.properties[Properties.AUTHENTICATION-METHOD]
    if not method:
      if request.properties and request.properties[Properties.AUTHENTICATION-DATA]:
        throw (ProtocolError "authentication data without method")
      if not authenticate_ and not authentication_.is-empty: throw v3.NotAuthorizedError_
      super request connection
      return
    create := authentication_.get method --if-absent=:
      throw (ViolationError ReasonCode.BAD-AUTHENTICATION-METHOD "unknown authentication method")
    authentication := ClientAuthentication_ method create
    answer := authentication.start request request
    while answer.reason-code == AuthPacket.CONTINUE:
      connection.write answer
      packet := connection.read
      if packet is not AuthPacket: throw (ProtocolError "expected AUTH")
      answer = authentication.continue_ (packet as AuthPacket)
    connection.authentication = authentication

  owner_ request/ConnectPacket connection/PacketConnection_ -> string?:
    // An authentication method doesn't check the username of the packet.
    return connection.authentication ? null : super request connection

  handle-packet_ packet/Packet request/ConnectPacket session/BrokerSession_ generation/int
      connection/PacketConnection_ -> Packet?:
    if packet is PublishPacket and packet.properties and packet.properties[Properties.SUBSCRIPTION-ID]:
      throw (ProtocolError "subscription identifier from a client")
    if packet is not AuthPacket: return super packet request session generation connection
    authentication/ClientAuthentication_? := connection.authentication
    if not authentication: throw (ProtocolError "unexpected AUTH")
    auth := packet as AuthPacket
    failure := catch --unwind=(: it is not v3.NotAuthorizedError_):
      if auth.reason-code == AuthPacket.REAUTHENTICATE: return authentication.start request auth
      return authentication.continue_ auth
    throw (ViolationError ReasonCode.NOT-AUTHORIZED "authentication failed")

  connack_ request/ConnectPacket attachment/Attachment_ connection/PacketConnection_ -> ConnAckPacket:
    if not request.properties: return super request attachment connection
    authentication/ClientAuthentication_? := connection.authentication
    session := attachment.session
    expiry := session.expiry-us / 1_000_000
    requested-expiry := request.properties[Properties.SESSION-EXPIRY] or 0
    return ConnAckPacket --session-present=attachment.resumed
        --properties=Properties.from-map {
          Properties.SESSION-EXPIRY: expiry == requested-expiry ? null : expiry,
          Properties.ASSIGNED-CLIENT-ID: request.client-id == "" ? session.id : null,
          Properties.RECEIVE-MAXIMUM: min 0xffff limits_.unreleased-per-session,
          Properties.MAXIMUM-PACKET-SIZE: limits_.packet-bytes,
          Properties.SERVER-KEEP-ALIVE: server-keep-alive_ request,
          Properties.TOPIC-ALIAS-MAXIMUM: max-topic-aliases_ == 0 ? null : max-topic-aliases_,
          Properties.AUTHENTICATION-METHOD: authentication and authentication.method,
          Properties.AUTHENTICATION-DATA: authentication and authentication.result,
        }

  /** The keep-alive for a client that asked for a longer one than the broker allows. */
  server-keep-alive_ request/ConnectPacket -> int?:
    // The broker waits for one and a half intervals.
    limit := min 0xffff (max 1 (limits_.idle-timeout * 2 / 3).in-s)
    return 1 <= request.keep-alive.in-s <= limit ? null : limit

  refusal_ request/ConnectPacket? failure/any -> ConnAckPacket?:
    // There is no request if it was invalid. Only MQTT 5 has violations with their own code. An
    // invalid client ID can only be the reason for MQTT 3.1.1.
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
    SharedSubscriptions.validate entry.topic
    if entry.no-local and entry.topic.starts-with "\$share/": throw "shared subscription without own messages"

/** The authentication of one client, which can be repeated while it is connected. */
class ClientAuthentication_:
  method/string
  create_/Lambda
  /** The current exchange, or null if the client is authenticated. */
  exchange_/Authentication? := null
  /** The data for the client from the last successful exchange. */
  result/ByteArray? := null

  constructor .method .create_:

  /** Starts an exchange with the data in the $packet. Returns the answer. */
  start request/ConnectPacket packet/Packet -> AuthPacket:
    guard_: exchange_ = create_.call request
    return step_ packet

  /** Continues the exchange. The answer is a success if the client is authenticated. */
  continue_ packet/AuthPacket -> AuthPacket:
    if packet.reason-code != AuthPacket.CONTINUE or not exchange_: throw (ProtocolError "unexpected AUTH")
    return step_ packet

  step_ packet/Packet -> AuthPacket:
    if packet.properties[Properties.AUTHENTICATION-METHOD] != method:
      throw (ProtocolError "different authentication method")
    data := packet.properties[Properties.AUTHENTICATION-DATA]
    challenge/ByteArray? := null
    guard_:
      challenge = exchange_.respond data
      if not challenge: result = exchange_.result
    if not challenge: exchange_ = null
    return AuthPacket --reason-code=(challenge ? AuthPacket.CONTINUE : AuthPacket.SUCCESS)
        --properties=Properties.from-map {
          Properties.AUTHENTICATION-METHOD: method,
          Properties.AUTHENTICATION-DATA: challenge or result,
        }

  /** Runs code of the application. Any failure means that the client isn't authenticated. */
  static guard_ [block] -> none:
    failure := catch --unwind=(: it == DEADLINE-EXCEEDED-ERROR or is-memory-error_ it): block.call
    if failure: throw v3.NotAuthorizedError_
