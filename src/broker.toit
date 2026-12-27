// Copyright (C) 2026 Toit contributors.
// Use of this source code is governed by an MIT-style license that can be
// found in the LICENSE file.

import .broker-state
import .completion
import .errors
import .link
import .packets
import .payload-store
import .properties
import .shared-subscriptions
import .topics
import .wire

export BrokerLimits PayloadStore MemoryPayloadStore

monitor BrokerTasks_:
  limit_/int
  links_/List := []
  stopping/bool := false
  /** Why the broker stopped. */
  failure/any := null
  client-errors/int := 0
  last-client-error/any := null
  constructor .limit_:
  add link/Link -> bool:
    if stopping or links_.size >= limit_: return false
    links_.add link
    return true
  remove link/Link:
    links_.remove link
  report failure/any:
    client-errors++
    last-client-error = failure
  stop --reason=null -> List:
    stopping = true
    if reason and not failure: failure = reason
    return links_.copy
  wait:
    await: links_.is-empty

/**
An embedded MQTT 3.1.1 broker with explicit resource budgets.

One state monitor owns sessions and payload references. Each accepted connection
  has a reader and writer; neither holds that monitor during socket I/O. Slow or
  invalid clients are disconnected independently. Storage failure stops the broker.

Persistent sessions survive network reconnection, but not broker restart. Expiry
  is applied on admission or explicitly with expire-sessions. All payloads are
  bounded, including retained messages and wills. Capacity exhaustion closes an
  incoming publisher without acknowledging its message. Unpublishable wills
  increment the dropped-wills statistic.
*/
class Broker:
  listener_/Listener
  limits_/BrokerLimits
  state_/BrokerState_
  tasks_/BrokerTasks_
  wire_/Wire
  lifetime_/Completion_ := Completion_
  started_/bool := false
  authenticate_/Lambda?

  /**
  Constructs a broker. It doesn't accept clients before the call to $start.

  If the $authenticate lambda is given, then it is called with the $ConnectPacket of each
    client, and returns whether the client is allowed to connect.
  The $wire and the $shared subscriptions are for brokers of other protocol versions.
  */
  constructor listener/Listener --limits/BrokerLimits=BrokerLimits
      --store/PayloadStore=MemoryPayloadStore
      --authenticate/Lambda?=null
      --wire/Wire?=null
      --shared/SharedSubscriptions?=null:
    listener_ = listener
    limits_ = limits
    state_ = BrokerState_ limits store shared
    tasks_ = BrokerTasks_ limits.connections
    wire_ = wire or (Wire --max-packet-size=limits.packet-bytes)
    authenticate_ = authenticate

  /** Starts accepting clients. Observe its lifetime with wait-closed. */
  start -> none:
    if started_: throw "ALREADY_STARTED"
    started_ = true
    task --background:: run_

  /**
  Stops accepting connections and closes all clients.

  Can be called from a canceled task, for example in a finally clause.
  */
  close -> none:
    // Monitor calls throw in a canceled task.
    critical-do --no-respect-deadline:
      stop_
      if not started_:
        started_ = true
        failure := catch: state_.close
        lifetime_.complete --failure=(tasks_.failure or failure)

  /** Waits for all connection tasks and storage cleanup; throws terminal failure. */
  wait-closed -> none:
    if not started_: throw "NOT_STARTED"
    lifetime_.wait

  /** Publishes locally, with the same admission rules as a network publisher. */
  publish topic/string payload/ByteArray --qos/int=1 --retain/bool=false -> none:
    publish_ topic payload --qos=qos --retain=retain --properties=null

  publish_ topic/string payload/ByteArray --qos/int --retain/bool --properties/Properties? -> none:
    validate-topic topic
    if not 0 <= qos <= 2: throw "INVALID_ARGUMENT"
    if tasks_.stopping: throw (MqttError "BROKER_CLOSED")
    packet := PublishPacket topic payload --qos=qos --retain=retain --packet-id=(qos > 0 ? 1 : null)
        --properties=properties
    wire_.encode packet
    failure := catch: state_.publish packet Time.monotonic-us
    if failure:
      if failure is StorageError: stop_ --reason=failure
      throw failure

  /** Returns bounded-state counts and client failure diagnostics. */
  stats -> Map:
    result := state_.stats
    result["failure"] = tasks_.failure
    result["client-errors"] = tasks_.client-errors
    result["last-client-error"] = tasks_.last-client-error
    return result

  /** Expires disconnected sessions using a monotonic timestamp. */
  expire-sessions --now/int=Time.monotonic-us:
    failure := catch: state_.expire now
    if failure:
      if failure is StorageError: stop_ --reason=failure
      throw failure

  stop_ --reason=null:
    links := tasks_.stop --reason=reason
    listener_.close
    links.do: it.close

  run_:
    failure := catch:
      while not tasks_.stopping:
        link := listener_.accept
        if not link: break
        if not tasks_.add link:
          link.close
          continue
        serve-background_ link
    if failure and not tasks_.stopping: stop_ --reason=failure
    critical-do:
      stop_
      tasks_.wait
      cleanup-failure := catch: state_.close
      lifetime_.complete --failure=(tasks_.failure or cleanup-failure)

  serve-background_ link/Link:
    task --background::
      failure := catch: serve_ link
      critical-do:
        link.close
        if failure and not tasks_.stopping:
          tasks_.report failure
          if failure is StorageError: stop_ --reason=failure
        tasks_.remove link

  // The following methods are the differences between the versions of the protocol. The
  // broker in 'v5-broker.toit' overrides them.

  /** The codec for a client that sent the given $request. */
  wire-for_ request/ConnectPacket -> Wire: return wire_

  /** Throws if the client isn't allowed to connect. */
  authorize_ request/ConnectPacket connection/PacketConnection_ -> none:
    if authenticate_ and not authenticate_.call request: throw NotAuthorizedError_

  connack_ request/ConnectPacket attachment/Attachment_ connection/PacketConnection_ -> ConnAckPacket:
    return ConnAckPacket --session-present=attachment.resumed

  /**
  The answer for a client that can't connect because of the given $failure.

  Returns null to close the connection without an answer.
  */
  refusal_ request/ConnectPacket? failure/any -> ConnAckPacket?:
    if failure is UnsupportedVersionError:
      return ConnAckPacket --return-code=ConnAckPacket.UNACCEPTABLE-PROTOCOL-VERSION
    if failure is NotAuthorizedError_:
      return ConnAckPacket --return-code=ConnAckPacket.NOT-AUTHORIZED
    return null

  /**
  The answer for a message that can't be accepted because of the given $failure.

  Returns null to close the connection. This is the only way to tell an MQTT 3.1.1 client.
  */
  publish-refusal_ request/ConnectPacket packet/PublishPacket failure/any -> Packet?:
    return null

  /** Tells the client why its connection is closed. */
  farewell_ request/ConnectPacket connection/PacketConnection_ failure/any -> none:

  serve_ link/Link:
    connection := PacketConnection_ link wire_ --write-timeout=limits_.write-timeout
    request/ConnectPacket? := null
    attachment/Attachment_? := null
    failure := catch:
      with-timeout limits_.handshake-timeout:
        packet := connection.read
        if packet is not ConnectPacket: throw (ProtocolError "expected CONNECT")
        request = packet as ConnectPacket
        connection.wire = wire-for_ request
        authorize_ request connection
      attachment = state_.attach request connection Time.monotonic-us
    if failure:
      refusal := refusal_ request failure
      if refusal: connection.write refusal
      if failure is NotAuthorizedError_: return
      throw failure

    session := attachment.session
    generation := attachment.generation
    graceful := false
    writer/Task? := null
    writer-failure/any := null
    defer: critical-do:
      if writer: writer.cancel
      connection.close
      state_.detach session generation Time.monotonic-us --graceful=(graceful or tasks_.stopping)
      if writer-failure is StorageError: stop_ --reason=writer-failure
    defer: | is-exception exception |
      if is-exception: farewell_ request connection exception.value

    connection.write (connack_ request attachment connection)
    writer = task --background::
      writer-failure = catch:
        write-deliveries_ session generation connection
        farewell_ request connection (ConnectionError "REPLACED_CONNECTION" null)
      connection.close
    timeout := request.keep-alive.is-zero ? limits_.idle-timeout : request.keep-alive * 1.5
    while true:
      packet/Packet? := null
      with-timeout timeout: packet = connection.read
      if not packet: return
      if packet is DisconnectPacket:
        // Any other reason code of an MQTT 5 client asks for its will to be published.
        graceful = (packet as DisconnectPacket).reason-code == 0
        expiry := packet.properties ? packet.properties[Properties.SESSION-EXPIRY] : null
        if expiry: state_.set-expiry session generation expiry
        return
      answer := handle-packet_ packet request session generation connection
      if answer: connection.write answer

  /** Sends messages until the connection isn't the current one of the session anymore. */
  write-deliveries_ session/BrokerSession_ generation/int connection/PacketConnection_ -> none:
    while entry := state_.next session generation:
      // Skip messages that are too large for the client.
      failure := catch --unwind=(: it is not CapacityError): connection.write entry[1]
      state_.sent session generation entry[0] --accept=(not failure)

  /** Returns the answer to the $packet of a client, or null if there is none. */
  handle-packet_ packet/Packet request/ConnectPacket session/BrokerSession_ generation/int
      connection/PacketConnection_ -> Packet?:
    if packet is PublishPacket:
      publish := packet as PublishPacket
      failure := catch --unwind=(: not publish-refusal_ request publish it):
        state_.publish-from session generation publish Time.monotonic-us
      if publish.qos == 0: return null
      if failure: return publish-refusal_ request publish failure
      if publish.qos == 2: return PubRecPacket --packet-id=publish.packet-id
      return PubAckPacket --packet-id=publish.packet-id
    if packet is SubscribePacket:
      codes := state_.subscribe session generation (packet as SubscribePacket) Time.monotonic-us
      return SubAckPacket --packet-id=packet.packet-id --qos=codes
    if packet is UnsubscribePacket:
      codes := state_.unsubscribe session generation (packet as UnsubscribePacket)
      return UnsubAckPacket --packet-id=packet.packet-id --reason-codes=codes
    if packet is PubRelPacket:
      is-known := state_.release-message session generation packet.packet-id
      return PubCompPacket --packet-id=packet.packet-id --reason-code=(is-known ? 0 : PublishResponsePacket.UNKNOWN-ID)
    if packet is PublishResponsePacket:
      return state_.ack session generation (packet as PublishResponsePacket)
    if packet is PingReqPacket: return PingRespPacket
    throw (ProtocolError "unexpected client packet")

class NotAuthorizedError_ extends MqttError:
  constructor:
    super "NOT_AUTHORIZED"
