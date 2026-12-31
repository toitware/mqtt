// Copyright (C) 2026 Toit contributors.
// Use of this source code is governed by an MIT-style license that can be
// found in the LICENSE file.

/**
A client for MQTT 5.

This library has the same classes as the `mqtt` library, but $Client, $SessionOptions,
  $LastWill, and $Message support MQTT 5. To switch, import this library instead:

```
import mqtt.v5 as mqtt
```

Programs that don't import this library don't contain any code for MQTT 5.
*/

import io
import log
import tls
import .authentication
import .client as v3
import .client-state_ as v3
import .completion_
import .errors
import .last-will as v3
import .link
import .packets
import .properties
import .reason
import .retry
import .session-options as v3
import .shared-subscriptions_
import .topic-aliases_
import .topic-qos
import .wire-v5_

export Authenticator Receipt MqttError ConnectionError ProtocolError CapacityError
export Connector Link TcpConnector TcpListener Listener RetryPolicy
export Properties UserProperty ReasonCode ReasonError

/** A complete incoming message, owned by its receiver. */
class Message extends v3.Message:
  /** The description of the message by its publisher. */
  properties/Properties

  constructor packet/PublishPacket:
    properties = packet.properties
    super packet

  /**
  The identifiers of the subscriptions that match this message.

  Contains the `--id` of $Client.subscribe for each of them that has one.
  */
  subscription-ids -> List: return properties[Properties.SUBSCRIPTION-ID] or []

/**
A last will.

When a client disconnects ungracefully from the broker, the broker sends this message.
*/
class LastWill extends v3.LastWill:
  /**
  Constructs the configuration of a last-will message.

  The $properties describe the message, like those of $Client.publish.

  The broker waits for the $delay before it sends the message. It doesn't send it if the client
    is back by then. The delay has whole seconds, and is only useful together with a
    session expiry; see $SessionOptions.
  */
  constructor topic/string payload/io.Data --qos/int=1 --retain/bool=false
      --properties/Properties=Properties
      --delay/Duration=Duration.ZERO:
    if not delay.is-zero:
      properties = properties.with {Properties.WILL-DELAY: Properties.to-seconds delay}
    properties.validate --kind=Properties.WILL
    super topic payload --qos=qos --retain=retain --properties=properties

/** Options to connect to an MQTT 5 broker. */
class SessionOptions extends v3.SessionOptions:
  /** The session expiry of a session that never ends. */
  static NEVER ::= Duration --s=Properties.MAX-UINT32

  /** How long the broker keeps the session after a connection ended. */
  session-expiry/Duration
  /** Properties for the broker. Their meaning isn't part of MQTT. */
  user-properties/List
  /** Authenticates the client. If null, then only the username and the password do that. */
  authenticator/Authenticator?

  /**
  Variant of $(v3.SessionOptions.constructor --client-id).

  If $clean-session is true, then the client starts with a new session. Contrary to MQTT 3.1.1
    that doesn't say how long the broker keeps the new session.
  The $session-expiry is the time that the broker keeps the session after losing the
    connection. The broker might choose a shorter time. If it is null, then the options have the
    same meaning as for MQTT 3.1.1: a clean session ends with its connection, and any other
    one never ends.
  If $clean-session is true, and there is a $session-expiry, then the client starts with a new
    session, but resumes it when it has to reconnect. This is a good choice for clients that
    don't need a session across restarts.

  The $client-id can be empty. The broker then chooses one; see $Client.client-id.
  */
  constructor
      --client-id/string
      --clean-session/bool=false
      --username/string?=null
      --password/io.Data?=null
      --keep-alive/Duration=v3.SessionOptions.DEFAULT-KEEP-ALIVE
      --last-will/v3.LastWill?=null
      --max-pending/int=v3.SessionOptions.DEFAULT-MAX-PENDING
      --session-expiry/Duration?=null
      --.user-properties=[]
      --.authenticator=null:
    this.session-expiry = session-expiry or (clean-session ? Duration.ZERO : NEVER)
    Properties.to-seconds this.session-expiry  // Checks the range.
    super
        --client-id=client-id
        --clean-session=clean-session
        --username=username
        --password=password
        --keep-alive=keep-alive
        --last-will=last-will
        --max-pending=max-pending

/**
A bounded MQTT 5 client with one owner for its lifetime and session.

It works like the client for MQTT 3.1.1; see $v3.Client. In addition:
- Messages have $Properties.
- The broker gives a reason if something fails. The receipt of a rejected operation throws
  a $ReasonError. If the broker ends the connection, then $last-connection-error, or the
  error that ends the client, contains one.
- The client tells the broker the size of its inbox, and the largest packet it accepts. The
  broker skips messages that are larger than a packet, so $dropped-messages doesn't count them.
- An $Authenticator can exchange messages with the broker to authenticate the client.
- The client respects the limits of the broker. An operation that needs a feature the
  broker doesn't have fails, but the client continues.
*/
class Client extends v3.Client:
  static NO-LOCAL_ ::= 0b100
  static RETAIN-AS-PUBLISHED_ ::= 0b1000

  max-incoming_/int
  /** The properties of the CONNACK packet of the current connection. */
  broker_/Properties := Properties
  /** Whether the broker might have a session of this client object. */
  has-session_/bool := false
  client-id_/string := ?
  max-topic-aliases_/int
  /** The operation of $reauthenticate that the broker hasn't accepted yet. */
  reauthentication_/v3.Operation_? := null

  /**
  Constructs a client. See $(v3.Client.constructor --connector --options).

  If $max-topic-aliases is greater than zero, then the client and the broker can replace that
    many topics with a number after sending them once. This makes messages with long
    topics smaller, but both sides must keep these topics in memory.
  */
  constructor --connector/Connector --options/SessionOptions
      --retry/RetryPolicy=RetryPolicy
      --max-packet-size/int=8_192
      --max-pending-bytes/int=(max 8_192 max-packet-size)
      --max-incoming/int=16
      --max-incoming-bytes/int=(max 8_192 max-packet-size)
      --max-subscriptions/int=64
      --io-timeout/Duration=(Duration --s=10)
      --logger/log.Logger=log.default
      --max-topic-aliases/int=0:
    if not 0 <= max-topic-aliases <= 0xffff: throw "INVALID_ARGUMENT"
    max-topic-aliases_ = max-topic-aliases
    max-incoming_ = max-incoming
    client-id_ = options.client-id
    super
        --connector=connector
        --options=options
        --retry=retry
        --max-packet-size=max-packet-size
        --max-pending-bytes=max-pending-bytes
        --max-incoming=max-incoming
        --max-incoming-bytes=max-incoming-bytes
        --max-subscriptions=max-subscriptions
        --io-timeout=io-timeout
        --logger=logger
        --wire_=(WireV5 --max-packet-size=max-packet-size)

  /**
  Constructs a client that connects to the $host with TCP.

  Use $(constructor --connector --options) to change the limits, or how the client connects.
  */
  constructor --host/string --port/int?=null --options/SessionOptions --logger/log.Logger=log.default:
    return Client --connector=(TcpConnector --host=host --port=port) --options=options --logger=logger

  /**
  Constructs a client that connects to the $host with TLS. See $TcpConnector for the parameters.

  Use $(constructor --connector --options) to change the limits.
  */
  constructor.tls --host/string --port/int?=null --options/SessionOptions
      --root-certificates/List=[]
      --server-name/string?=null
      --certificate/tls.Certificate?=null
      --logger/log.Logger=log.default:
    return Client --options=options --logger=logger
        --connector=TcpConnector --secure
            --host=host
            --port=port
            --root-certificates=root-certificates
            --server-name=server-name
            --certificate=certificate

  /** The identifier of the client. If it was empty, then the one that the broker chose. */
  client-id -> string: return client-id_

  /**
  Variant of $(super topic payload).

  The $properties describe the message to its receivers. They can be the ones of a received
    message, but its subscription identifiers aren't sent.
  */
  publish topic/string payload/io.Data --qos/int=1 --retain/bool=false
      --properties/Properties?=null -> Receipt:
    if properties:
      // These belong to a connection.
      if properties[Properties.TOPIC-ALIAS]: throw "INVALID_ARGUMENT"
      if properties[Properties.SUBSCRIPTION-ID]: properties = properties.with {Properties.SUBSCRIPTION-ID: null}
      properties.validate --kind=PublishPacket.TYPE
    return submit-publish_ topic payload --qos=qos --retain=retain --properties=properties

  /**
  Variant of $(super filter).

  If $receive-own is false, then the client doesn't receive the messages it publishes itself.
    MQTT calls this option "No Local".
  If $retain-as-published is true, then the retain flag of a message is the one that the publisher set.
    Otherwise it is only true for messages that the broker sends because of a new subscription.
  The $retain-handling decides whether the broker sends retained messages: always (0), only if
    the client wasn't subscribed to the $filter yet (1), or never (2).
  If the $filter has the form `\$share/<group>/<filter>`, then all clients with this filter
    together receive each message once. Requires $receive-own.
  If an $id is given, then the matching messages contain it; see $Message.subscription-ids.
  */
  subscribe filter/string --max-qos/int=1
      --receive-own/bool=true
      --retain-as-published/bool=false
      --retain-handling/int=0
      --id/int?=null -> Receipt:
    if not 0 <= retain-handling <= 2: throw "INVALID_ARGUMENT"
    if id and not 1 <= id <= 0xfff_ffff: throw "INVALID_ARGUMENT"
    SharedSubscriptions.validate filter
    if not receive-own and filter.starts-with "\$share/": throw "INVALID_ARGUMENT"
    options := retain-handling << 4
    if not receive-own: options |= NO-LOCAL_
    if retain-as-published: options |= RETAIN-AS-PUBLISHED_
    return submit-subscribe_ (TopicQos filter --max-qos=max-qos --options=options)
        --properties=(id and Properties.from-map {Properties.SUBSCRIPTION-ID: id})

  /** See $super. */
  receive -> Message?:
    check-started_
    message := state_.receive: Message it
    return message and message as Message

  /**
  Authenticates again, for example before a token expires. Doesn't interrupt the connection.

  The receipt completes when the broker accepts the client. If it doesn't, then it closes the
    connection.
  Requires an authenticator; see $SessionOptions.
  */
  reauthenticate -> Receipt:
    check-started_
    if not authenticator_: throw "NO_AUTHENTICATOR"
    return state_.submit 0:
      v3.Operation_ (AuthPacket --reason-code=AuthPacket.REAUTHENTICATE --properties=null) 0

  authenticator_ -> Authenticator?: return (options_ as SessionOptions).authenticator

  /** Runs code of the application. If it fails, then connecting again would not help. */
  static authenticate_ [block] -> any:
    failure := catch --unwind=(: it == DEADLINE-EXCEEDED-ERROR or is-memory-error_ it): return block.call
    throw (MqttError "AUTHENTICATION_FAILED" --cause=failure)

  authentication-properties_ data/ByteArray? -> Map:
    return {
      Properties.AUTHENTICATION-METHOD: authenticator_.method,
      Properties.AUTHENTICATION-DATA: data,
    }

  prepare-handshake_ request/ConnectPacket -> none:
    if not authenticator_: return
    data := authenticate_: authenticator_.start
    request.properties = request.properties.with (authentication-properties_ data)

  answer-handshake_ packet/Packet -> Packet:
    if packet is not AuthPacket: return super packet
    return continue-authentication_ (packet as AuthPacket)

  continue-authentication_ packet/AuthPacket -> AuthPacket:
    check-method_ packet
    if packet.reason-code != AuthPacket.CONTINUE: throw (ProtocolError "unexpected AUTH")
    challenge := packet.properties[Properties.AUTHENTICATION-DATA]
    answer := authenticate_: authenticator_.respond challenge
    return AuthPacket --reason-code=AuthPacket.CONTINUE
        --properties=(Properties.from-map (authentication-properties_ answer))

  finish-authentication_ packet/Packet -> none:
    check-method_ packet
    authenticate_: authenticator_.finish packet.properties[Properties.AUTHENTICATION-DATA]
    if reauthentication_:
      state_.complete reauthentication_
      reauthentication_ = null

  check-method_ packet/Packet -> none:
    if not authenticator_ or packet.properties[Properties.AUTHENTICATION-METHOD] != authenticator_.method:
      throw (ProtocolError "unexpected authentication method")

  send-operation_ operation/v3.Operation_ connection/PacketConnection_ -> none:
    if operation.packet is not AuthPacket:
      super operation connection
      return
    if reauthentication_:
      state_.complete operation --failure=(MqttError "ALREADY_AUTHENTICATING")
      return
    // If the connection breaks, then connecting again also authenticates.
    reauthentication_ = operation
    unsent_ = null
    data := authenticate_: authenticator_.start
    operation.packet.properties = Properties.from-map (authentication-properties_ data)
    connection.write operation.packet

  handle-packet_ packet/Packet connection/PacketConnection_ keepalive/KeepAlive_ -> bool:
    if packet is not AuthPacket: return super packet connection keepalive
    if not reauthentication_: throw (ProtocolError "unexpected AUTH")
    auth := packet as AuthPacket
    if auth.reason-code == AuthPacket.SUCCESS:
      finish-authentication_ auth
      return false
    connection.write (continue-authentication_ auth)
    return true

  connect-packet_ -> ConnectPacket:
    // The limit of the previous broker doesn't apply to this packet.
    wire_.max-outgoing-size = wire_.max-packet-size
    if max-topic-aliases_ > 0:
      (wire_ as WireV5).aliases = TopicAliases --max-incoming=max-topic-aliases_
          --max-topic-size=wire_.max-packet-size
    options := options_ as SessionOptions
    expiry := Properties.to-seconds options.session-expiry
    properties := Properties.from-map {
      Properties.SESSION-EXPIRY: expiry == 0 ? null : expiry,
      Properties.RECEIVE-MAXIMUM: min v3.ClientState_.MAX-UNRELEASED max-incoming_,
      Properties.MAXIMUM-PACKET-SIZE: wire_.max-packet-size,
      Properties.TOPIC-ALIAS-MAXIMUM: max-topic-aliases_ == 0 ? null : max-topic-aliases_,
      Properties.USER-PROPERTY: options.user-properties.is-empty ? null : options.user-properties,
    }
    return ConnectPacket client-id_
        // When reconnecting, the client wants to continue with the session it started.
        --clean-session=(options.clean-session and not (has-session_ and expiry != 0))
        --username=options.username
        --password=options.password
        --keep-alive=options.keep-alive
        --last-will=options.last-will
        --properties=properties

  accept-connack_ ack/ConnAckPacket -> Duration:
    if ack.return-code != 0:
      throw (connection-failure_ "CONNECTION_REFUSED" ack.return-code ack.properties)
    if authenticator_: finish-authentication_ ack
    broker_ = ack.properties
    if max-topic-aliases_ > 0:
      (wire_ as WireV5).aliases.max-outgoing =
          min max-topic-aliases_ (broker_[Properties.TOPIC-ALIAS-MAXIMUM] or 0)
    has-session_ = true
    client-id_ = broker_[Properties.ASSIGNED-CLIENT-ID] or client-id_
    wire_.max-outgoing-size = min
        wire_.max-packet-size
        broker_[Properties.MAXIMUM-PACKET-SIZE] or wire_.max-packet-size
    keep-alive := broker_[Properties.SERVER-KEEP-ALIVE]
    return keep-alive ? (Duration --s=keep-alive) : options_.keep-alive

  receive-maximum_ -> int: return broker_[Properties.RECEIVE-MAXIMUM] or 0xffff

  check-supported_ packet/Packet -> none:
    if packet is PublishPacket:
      publish := packet as PublishPacket
      if publish.qos > (broker_[Properties.MAXIMUM-QOS] or 2):
        throw (unsupported_ ReasonCode.QOS-NOT-SUPPORTED)
      if publish.retain and broker_[Properties.RETAIN-AVAILABLE] == 0:
        throw (unsupported_ ReasonCode.RETAIN-NOT-SUPPORTED)
    else if packet is SubscribePacket:
      filter := (packet as SubscribePacket).topics.first.topic
      if packet.properties and packet.properties[Properties.SUBSCRIPTION-ID]
          and broker_[Properties.SUBSCRIPTION-ID-AVAILABLE] == 0:
        throw (unsupported_ ReasonCode.SUBSCRIPTION-IDS-NOT-SUPPORTED)
      if (filter.contains "+" or filter.contains "#") and broker_[Properties.WILDCARD-AVAILABLE] == 0:
        throw (unsupported_ ReasonCode.WILDCARDS-NOT-SUPPORTED)
      if (filter.starts-with "\$share/") and broker_[Properties.SHARED-AVAILABLE] == 0:
        throw (unsupported_ ReasonCode.SHARED-SUBSCRIPTIONS-NOT-SUPPORTED)

  static unsupported_ code/int -> ReasonError:
    return ReasonError "UNSUPPORTED_BY_BROKER" code

  rejection_ kind/string --code/int --acknowledgment/Packet --topic/string -> MqttError:
    return ReasonError kind code --properties=acknowledgment.properties --cause=topic

  handle-disconnect_ packet/DisconnectPacket -> none:
    throw (connection-failure_ "DISCONNECTED_BY_BROKER" packet.reason-code packet.properties)

  /** The client only connects again after a $ConnectionError. */
  static connection-failure_ kind/string code/int properties/Properties? -> MqttError:
    error := ReasonError kind code --properties=properties
    return ReasonCode.is-temporary code ? (ConnectionError kind error) : error

  report-failure_ connection/PacketConnection_ failure/any -> none:
    // Other failures come from the broker, or mean that it can't be reached anymore.
    is-ours := failure is ProtocolError or failure is CapacityError
    if not is-ours or not state_.is-online or Task.current.is-canceled: return
    catch: connection.write (DisconnectPacket --reason-code=(ReasonCode.from-failure failure))
