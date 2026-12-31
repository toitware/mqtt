// Copyright (C) 2026 Toit contributors.
// Use of this source code is governed by an MIT-style license that can be
// found in the LICENSE file.

import io
import log
import .broker-state_
import .completion_
import .errors
import .link
import .packets
import .payload-store
import .properties
import .shared-subscriptions_
import .topics
import .wire_

export BrokerLimits ConnectPacket PayloadStore MemoryPayloadStore StorageError
export Listener Link TcpListener MqttError ConnectionError ProtocolError CapacityError

monitor BrokerTasks_:
  /** The number of connections, including the one that can wait for its first packet. */
  limit_/int
  /** A $ServedClient_ for each connection. */
  clients_/List := []
  stopping/bool := false
  /** Why the broker stopped. */
  failure/any := null
  client-errors/int := 0
  last-client-error/any := null
  constructor .limit_:
  add client/ServedClient_ -> bool:
    if stopping or clients_.size >= limit_: return false
    clients_.add client
    return true
  remove client/ServedClient_:
    clients_.remove client
  /** Whether the current task serves a client. */
  is-serving -> bool:
    return clients_.any: identical it.task Task.current
  report failure/any:
    client-errors++
    last-client-error = failure
  stop --reason=null -> List:
    stopping = true
    if reason and not failure: failure = reason
    return clients_.copy
  wait:
    await: clients_.is-empty
  /** Waits for the $duration, but not longer than until the broker stops. */
  pause duration/Duration:
    try-await --deadline=(Time.monotonic-us + duration.in-us): stopping

/**
An embedded MQTT 3.1.1 broker with explicit resource budgets.

One state monitor owns sessions and payload references. Each accepted connection
  has a reader and writer; neither holds that monitor during socket I/O. Slow or
  invalid clients are disconnected independently. Storage failure stops the broker.

Persistent sessions survive network reconnection, but not broker restart. Expiry
  is applied on admission or explicitly with expire-sessions. All payloads are
  bounded, including retained messages and wills. Capacity exhaustion closes an
  incoming publisher without acknowledging its message. But a subscriber without capacity
  just doesn't get a message if it has QoS 0, or if the subscriber is offline or stuck.
  This increments the dropped-messages statistic. Unpublishable wills increment the dropped-wills statistic.
*/
class Broker:
  static ACCEPT-RETRY-DELAY_ ::= Duration --ms=100
  static MAX-ACCEPT-FAILURES_ ::= 100

  listener_/Listener
  limits_/BrokerLimits
  state_/BrokerState_
  tasks_/BrokerTasks_
  wire_/Wire
  lifetime_/Completion_ := Completion_
  started_/bool := false
  /** The task that accepts clients. */
  acceptor_/Task? := null
  authenticate_/Lambda?
  logger_/log.Logger

  /**
  Constructs a broker. It doesn't accept clients before the call to $start.

  If the $authenticate lambda is given, then it is called with the $ConnectPacket of each
    client, and returns whether the client is allowed to connect. The password is a string, or
    a byte array if it isn't valid UTF-8.
  A client gets the session, and thus the messages, of its $ConnectPacket.client-id. If there is
    an $authenticate lambda, then the session belongs to the username, and the broker refuses
    clients with a different one. All clients can publish and subscribe to all topics.
  The $logger gets messages when clients connect or fail, and when the broker fails.
  The $wire_ and the $shared_ subscriptions are for brokers of other protocol versions.
  */
  constructor listener/Listener --limits/BrokerLimits=BrokerLimits
      --store/PayloadStore=MemoryPayloadStore
      --authenticate/Lambda?=null
      --logger/log.Logger=log.default
      --wire_/Wire?=null
      --shared_/SharedSubscriptions?=null:
    listener_ = listener
    limits_ = limits
    state_ = BrokerState_ limits store shared_
    tasks_ = BrokerTasks_ limits.connections + 1
    this.wire_ = wire_ or (Wire --max-packet-size=limits.packet-bytes)
    authenticate_ = authenticate
    logger_ = logger.with-name "mqtt.broker"

  /** Starts accepting clients. Observe its lifetime with wait-closed. */
  start -> none:
    if started_: throw "ALREADY_STARTED"
    // In this order, so that the broker can still be closed if there isn't enough memory for the task.
    task --background:: run_
    started_ = true

  /**
  Stops accepting connections, closes all clients, and waits until everything is cleaned up.

  Doesn't throw if the broker has failed; see $wait-closed for that. Doesn't wait if it's called
    by the broker itself, for example in the lambda that authenticates clients.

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
      if not identical Task.current acceptor_ and not tasks_.is-serving: lifetime_.wait-done

  /** Waits for all connection tasks and storage cleanup; throws terminal failure. */
  wait-closed -> none:
    if not started_: throw "NOT_STARTED"
    lifetime_.wait

  /** Publishes locally, with the same admission rules as a network publisher. */
  publish topic/string payload/io.Data --qos/int=1 --retain/bool=false -> none:
    publish_ topic payload --qos=qos --retain=retain --properties=null

  publish_ topic/string payload/io.Data --qos/int --retain/bool --properties/Properties? -> none:
    validate-topic topic
    if not 0 <= qos <= 2: throw "INVALID_ARGUMENT"
    if tasks_.stopping: throw (MqttError "BROKER_CLOSED")
    packet := PublishPacket topic (ByteArray.from payload) --qos=qos --retain=retain --packet-id=(qos > 0 ? 1 : null)
        --properties=properties
    wire_.encode packet
    guard-storage_: state_.publish packet Time.monotonic-us

  /** Returns bounded-state counts and client failure diagnostics. */
  stats -> Map:
    result := state_.stats
    result["failure"] = tasks_.failure
    result["client-errors"] = tasks_.client-errors
    result["last-client-error"] = tasks_.last-client-error
    return result

  /** Expires disconnected sessions using a monotonic timestamp. */
  expire-sessions --now/int=Time.monotonic-us:
    guard-storage_: state_.expire now

  /**
  Stops the broker if the $block fails because of the storage.

  Deadlines and cancelations of the application must not interrupt the changes. They don't wait
    for anything but the storage.
  */
  guard-storage_ [block] -> none:
    defer: | is-exception exception |
      if is-exception and exception.value is StorageError:
        critical-do --no-respect-deadline: stop_ --reason=exception.value
    critical-do --no-respect-deadline: block.call

  stop_ --reason=null:
    clients := tasks_.stop --reason=reason
    listener_.close
    clients.do: it.connection.close

  run_:
    acceptor_ = Task.current
    failure := catch: accept-clients_
    // Nobody catches an exception of this task. It would end the program.
    critical-do:
      retry-out-of-memory_: stop_ --reason=(tasks_.stopping ? null : failure)
      retry-out-of-memory_: tasks_.wait
      cleanup-failure := retry-out-of-memory_: state_.close
      retry-out-of-memory_: lifetime_.complete --failure=(tasks_.failure or cleanup-failure)
      if tasks_.failure or cleanup-failure:
        retry-out-of-memory_:
          logger_.error "broker failed" --tags={"error": tasks_.failure or cleanup-failure}

  /**
  Accepts clients until the broker or the listener is closed.

  A failure can be temporary, for example if there are too many open files. Only gives up if
    the listener doesn't recover.
  */
  accept-clients_ -> none:
    failures := 0
    while not tasks_.stopping:
      failure := catch:
        link := listener_.accept
        if not link: return
        serve-background_ link
        failures = 0
      if not failure: continue
      if tasks_.stopping: return
      if not is-memory-error_ failure and failures >= MAX-ACCEPT-FAILURES_: throw failure
      if failures++ == 0: retry-out-of-memory_: tasks_.report failure
      retry-out-of-memory_: tasks_.pause ACCEPT-RETRY-DELAY_

  serve-background_ link/Link:
    client/ServedClient_? := null
    defer: | is-exception _ |
      if is-exception:
        retry-out-of-memory_: link.close
        // The client might be in there, even if adding it threw.
        if client: retry-out-of-memory_: tasks_.remove client
    client = ServedClient_ (PacketConnection_ link wire_ --write-timeout=limits_.write-timeout)
    if not tasks_.add client:
      link.close
      return
    task --background::
      client.task = Task.current
      failure/any := null
      retry-out-of-memory_:
        // If there isn't enough memory to start, then nothing has happened yet.
        if not client.is-started: failure = catch: serve_ client
      release_ client failure

  /**
  Releases everything that belongs to the $client, which failed or is gone.

  Runs after $serve_ has returned. A cleanup in there would need a larger stack, for which there
    might not be enough memory.
  */
  release_ client/ServedClient_ failure/any -> none:
    // The following code can cause another one.
    writer-failure := client.writer-failure
    if client.writer: retry-out-of-memory_: client.writer.cancel
    retry-out-of-memory_: client.connection.close
    if client.attachment:
      if client.attachment.session.generation != client.attachment.generation:
        // The client has a newer connection. That isn't a failure.
        if failure is not StorageError: failure = null
      else if writer-failure and failure is not StorageError and not client.is-graceful:
        // The writer closed the connection, and the reader only noticed that.
        failure = writer-failure
      detach-failure := retry-out-of-memory_:
        state_.detach client.attachment.session client.attachment.generation Time.monotonic-us
            --graceful=(client.is-graceful or tasks_.stopping)
      if detach-failure: failure = detach-failure
    if client.writer-failure is StorageError: failure = client.writer-failure
    if failure is StorageError: retry-out-of-memory_: stop_ --reason=failure
    is-reported := failure and not tasks_.stopping
    if is-reported: retry-out-of-memory_: tasks_.report failure
    retry-out-of-memory_: tasks_.remove client
    if is-reported:
      retry-out-of-memory_:
        logger_.info "client failed" --tags={"client": client.printable-id, "error": failure}

  // The following methods are the differences between the versions of the protocol. The
  // broker in 'v5-broker.toit' overrides them.

  /** The codec for a client that sent the given $request. */
  wire-for_ request/ConnectPacket -> Wire: return wire_

  /** Throws if the client isn't allowed to connect. */
  authorize_ request/ConnectPacket connection/PacketConnection_ -> none:
    if authenticate_ and not authenticate_.call request: throw NotAuthorizedError_

  /** The username that $authorize_ has checked, or null if there is none. */
  owner_ request/ConnectPacket connection/PacketConnection_ -> string?:
    return authenticate_ and request.username

  connack_ request/ConnectPacket attachment/Attachment_ connection/PacketConnection_ -> ConnAckPacket:
    return ConnAckPacket --session-present=attachment.resumed

  /**
  The answer for a client that can't connect because of the given $failure.

  Returns null to close the connection without an answer.
  */
  refusal_ request/ConnectPacket? failure/any -> ConnAckPacket?:
    if failure is UnsupportedVersionError:
      return ConnAckPacket --return-code=ConnAckPacket.UNACCEPTABLE-PROTOCOL-VERSION
    if failure is IdentifierError:
      return ConnAckPacket --return-code=ConnAckPacket.IDENTIFIER-REJECTED
    if failure is NotAuthorizedError_:
      return ConnAckPacket --return-code=ConnAckPacket.NOT-AUTHORIZED
    if failure is CapacityError:
      return ConnAckPacket --return-code=ConnAckPacket.SERVER-UNAVAILABLE
    return null

  /**
  The answer for a message that can't be accepted because of the given $failure.

  Returns null to close the connection. This is the only way to tell an MQTT 3.1.1 client.
  */
  publish-refusal_ request/ConnectPacket packet/PublishPacket failure/any -> Packet?:
    return null

  /** Tells the client why its connection is closed. */
  farewell_ request/ConnectPacket connection/PacketConnection_ failure/any -> none:

  /** Handles the packets of a $client until it disconnects. See also $release_. */
  serve_ client/ServedClient_ -> none:
    client.is-started = true
    connection := client.connection
    request/ConnectPacket? := null
    failure := catch:
      with-timeout limits_.handshake-timeout:
        packet := connection.read --expected-kind=ConnectPacket.TYPE
        if not packet: throw (ConnectionError "CONNECTION_CLOSED" null)
        request = packet as ConnectPacket
        client.id = request.client-id
        connection.wire = wire-for_ request
        authorize_ request connection
      client.attachment = state_.attach request connection Time.monotonic-us
          --owner=(owner_ request connection)
    if failure:
      refusal := refusal_ request failure
      // The client might be gone. The first failure is the interesting one.
      if refusal: catch: connection.write refusal
      if failure is NotAuthorizedError_:
        retry-out-of-memory_: logger_.info "client not authorized" --tags={"client": client.printable-id}
        return
      throw failure

    // The session has a copy.
    request.last-will = null
    session := client.attachment.session
    // The broker might have chosen it.
    client.id = session.id
    retry-out-of-memory_: logger_.debug "client connected" --tags={"client": client.printable-id}
    generation := client.attachment.generation

    connection.write (connack_ request client.attachment connection)
    // Not before CONNACK, which must be the first packet.
    defer: | is-exception exception |
      if is-exception: farewell_ request connection exception.value
    client.writer = task --background::
      is-done := false
      retry-out-of-memory_:
        // Not again after a failure, since the packet might have been written partially.
        if not is-done:
          is-done = true
          client.writer-failure = catch:
            write-deliveries_ session generation connection
            farewell_ request connection (ConnectionError "REPLACED_CONNECTION" null)
      retry-out-of-memory_: connection.close
    timeout := request.keep-alive * 1.5
    if timeout.is-zero or timeout > limits_.idle-timeout: timeout = limits_.idle-timeout
    while true:
      packet/Packet? := null
      with-timeout timeout: packet = connection.read
      if not packet: return
      if packet is DisconnectPacket:
        // Any other reason code of an MQTT 5 client asks for its will to be published.
        expiry := packet.properties ? packet.properties[Properties.SESSION-EXPIRY] : null
        if expiry: state_.set-expiry session generation expiry
        client.is-graceful = (packet as DisconnectPacket).reason-code == 0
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

/** The state of the task that serves a client. */
class ServedClient_:
  connection/PacketConnection_
  id/string? := null
  is-started/bool := false
  attachment/Attachment_? := null
  /** Whether the client disconnected on its own, and doesn't want its will to be published. */
  is-graceful/bool := false
  task/Task? := null
  writer/Task? := null
  writer-failure/any := null
  constructor .connection:

  /** The identifier of the client for logs. A client must not be able to forge lines of the log. */
  printable-id -> string?: return printable_ id

class NotAuthorizedError_ extends MqttError:
  constructor:
    super "NOT_AUTHORIZED"
