// Copyright (C) 2026 Toit contributors.
// Use of this source code is governed by an MIT-style license that can be
// found in the LICENSE file.

import io
import log
import tls
import .client-state_
import .completion_
import .errors
import .link
import .packets
import .properties
import .retry
import .session-options
import .topic-qos
import .topics
import .wire_

export Message Receipt Completion_

/**
A bounded MQTT 3.1.1 client with one owner for its lifetime and session.

Start creates the owner task. Observe terminal failure through wait-closed, an
  operation receipt, or receive. Transient connection failures keep accepted
  operations pending. Application code never runs on the protocol reader.
*/
class Client:
  connector_/Connector
  options_/SessionOptions
  retry_/RetryPolicy
  wire_/Wire
  state_/ClientState_
  timeout_/Duration
  max-subscriptions_/int
  /** The $SubscribePacket for each filter that the application wants to be subscribed to. */
  subscriptions_/Map := {:}
  /** The $Operation_ for each packet identifier that is in use. */
  pending_/Map := {:}
  /** Operations of earlier connections that must be sent before any other. */
  resend_/Deque := Deque
  /** The number of publishes of this connection that the broker hasn't completely acknowledged. */
  in-flight_/int := 0
  /**
  The next packet identifier.

  Starts at a random one. The broker might still have the session of an earlier client with the
    same ID, for example from before a restart. If that client was interrupted while it sent a
    message with QoS 2, then the broker would ignore a new message with the same identifier.
  */
  next-id_/int := 1 + (random 0xffff)
  started_/bool := false
  owner_/Task? := null
  reader_/Task? := null
  connection_/PacketConnection_? := null
  connected-since_/int? := null
  dropped-messages_/int := 0
  /**
  Whether the broker has lost the session, and $prepare-session_ hasn't completely handled that yet.

  The next CONNACK then says that there is a session, but that is a new one.
  */
  is-session-lost_/bool := false
  /**
  Whether the client has sent CONNECT, but doesn't know the answer.

  If the broker lost the session, then this CONNECT has created a new one. In that case the next
    CONNACK doesn't tell us that the subscriptions are missing.
  */
  is-session-uncertain_/bool := false
  logger_/log.Logger
  /**
  The operation that was taken from the queue, but isn't in $pending_ yet.

  It has to wait here if the broker doesn't accept any more unacknowledged messages. It is
    also not lost if there isn't enough memory to send it.
  */
  unsent_/Operation_? := null

  /**
  Constructs a client. Nothing happens before the call to $start.

  The defaults of the memory limits are meant for an ESP32, which has about 100 KB of free
    memory, and needs up to 40 KB of that for TLS. A client with full queues then uses about
    25 KB, or up to 50 KB if the messages are almost as large as the largest packet.
    Increase the limits for larger messages, or if there is more memory.

  The $max-packet-size is the limit for a whole packet, in both directions. The client drops
    larger messages from the broker; see $dropped-messages.

  The $max-pending-bytes limits all operations that aren't completed yet. When they are
    exhausted, then $publish, $subscribe, and $unsubscribe wait. The number of operations
    is limited by $SessionOptions.max-pending.

  The inbox holds at most $max-incoming messages with together $max-incoming-bytes bytes
    (topics, payloads, and the properties of MQTT 5). When it is full, then the client stops reading; see $receive.
    One more message, which has been read already, is waiting for room.

  By default, the byte limits are 8 KB, but always large enough for the largest packet. The
    client also drops messages that are larger than $max-incoming-bytes.

  The client can be subscribed to at most $max-subscriptions (1 to 256) filters at the same time. The receipt of
    another subscription fails with a $CapacityError.

  The $io-timeout limits opening a connection, the handshake with the broker, each write, and
    a normal $close.

  A broker for MQTT 3.1.1 may have at most $ClientState_.MAX-UNRELEASED messages with QoS 2 in flight.
    Otherwise the client fails. Most brokers have a much lower limit.

  The $logger gets messages when the client connects, loses its connection, or drops a message.

  The $wire_ is for the clients of other protocol versions.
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
      --wire_/Wire?=null:
    if options.max-pending > 65_000 or max-subscriptions < 1 or max-subscriptions > 256 or io-timeout.in-us <= 0:
      throw "INVALID_ARGUMENT"
    if options.keep-alive.in-us < 0 or options.keep-alive.in-s > 0xffff:
      throw "INVALID_ARGUMENT"
    // MQTT encodes keepalive in whole seconds.
    if options.keep-alive.in-us % 1_000_000 != 0: throw "INVALID_ARGUMENT"
    connector_ = connector
    options_ = options
    retry_ = retry
    logger_ = logger.with-name "mqtt"
    this.wire_ = wire_ or (Wire --max-packet-size=max-packet-size --skips-large-messages)
    state_ = ClientState_ options.max-pending max-pending-bytes max-incoming max-incoming-bytes
    timeout_ = io-timeout
    max-subscriptions_ = max-subscriptions
    // Reject invalid CONNECT options before starting any background work.
    this.wire_.encode connect-packet_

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

  /** The current lifecycle state: created, connecting, online, reconnecting, closing, closed, or failed. */
  connection-state -> string:
    return state_.status

  /** The most recent attempt failure, retained even after recovery. */
  last-connection-error -> any:
    return state_.last-connection-error

  /**
  The number of messages that the client dropped because they were larger than its limits.

  The client acknowledges them. Otherwise the broker would send them again.
  */
  dropped-messages -> int:
    return dropped-messages_

  /** Starts the lifetime owner. Call exactly once. */
  start -> none:
    if started_: throw "ALREADY_STARTED"
    // In this order, so that the client can still be started or closed if there isn't
    // enough memory for the task.
    owner_ = task --background:: run_
    started_ = true

  /** Waits for an online connection, or throws if the client stops. */
  wait-connected -> none:
    check-started_
    state_.wait-online

  /** Waits for cleanup; throws the stored terminal failure, if any. */
  wait-closed -> none:
    check-started_
    state_.lifetime.wait

  /**
  Closes the client, and waits until its connection is closed.

  All its tasks have been canceled by then, but the one that reads might still have to handle that.

  Normal shutdown sends DISCONNECT if online, within the I/O timeout. Force
    aborts the attempt immediately. Accepted but unacknowledged operations fail
    with CLIENT_CLOSED; already completed receipts remain unchanged.
  If the client is still connecting, then this method doesn't wait for that, and closes the
    connection without DISCONNECT. If the broker has already accepted it, then it publishes the
    last will.

  Doesn't throw if the client has failed; see $wait-closed for that. Doesn't wait if it's called
    by the client itself, for example in an authenticator or a connector.

  Can be called from a canceled task, for example in a finally clause.
  */
  close --force/bool=false -> none:
    // Monitor calls throw in a canceled task. Without the critical section, the
    // owner task would keep running, and reconnecting, forever.
    critical-do --no-respect-deadline:
      state_.request-close
      if not started_:
        started_ = true
        state_.finish
        return
      if owner_ and (force or not connected-since_): owner_.cancel
      if identical Task.current owner_ or identical Task.current reader_: return
      if not force:
        deadline := Time.monotonic-us + timeout_.in-us
        if state_.lifetime.wait-done --deadline=deadline: return
        if owner_: owner_.cancel
      state_.lifetime.wait-done

  /**
  Accepts a publish, blocking only for bounded admission capacity.

  The payload is copied on admission. For QoS 1 and 2 the returned receipt completes when
    the broker has acknowledged the message; for QoS 0 it completes after the write.
    Reconnection may duplicate QoS 1 delivery, but not QoS 2 as long as the broker keeps the
    session. If the broker loses it, then the client sends all messages again that aren't
    completed. Timing out on the receipt does not cancel that delivery.
  */
  publish topic/string payload/io.Data --qos/int=1 --retain/bool=false -> Receipt:
    return submit-publish_ topic payload --qos=qos --retain=retain

  submit-publish_ topic/string payload/io.Data --qos/int --retain/bool
      --properties/Properties?=null -> Receipt:
    check-started_
    validate-topic topic
    if not 0 <= qos <= 2: throw "INVALID_ARGUMENT"
    size := topic.size + payload.byte-size + 9 + (properties ? properties.byte-size : 0)
    check-size_ size
    return state_.submit size:
      bytes := ByteArray.from payload
      packet := PublishPacket topic bytes --qos=qos --retain=retain --packet-id=null
          --properties=properties
      Operation_ packet size

  /**
  Subscribes to a filter; the receipt returns its granted QoS or throws.

  The client subscribes again if the broker loses the session. If the broker rejects that, then
    the client fails, since the application would otherwise wait for messages that never come.
  */
  subscribe filter/string --max-qos/int=1 -> Receipt:
    return submit-subscribe_ (TopicQos filter --max-qos=max-qos)

  submit-subscribe_ entry/TopicQos --properties/Properties?=null -> Receipt:
    check-started_
    validate-filter entry.topic
    if not 0 <= entry.max-qos <= 2: throw "INVALID_ARGUMENT"
    size := entry.topic.size + 10 + (properties ? properties.byte-size : 0)
    check-size_ size
    return state_.submit size:
      Operation_ (SubscribePacket [entry] --packet-id=1 --properties=properties) size

  /** Unsubscribes from a filter; the receipt completes on UNSUBACK. */
  unsubscribe filter/string -> Receipt:
    check-started_
    validate-filter filter
    size := filter.size + 9
    check-size_ size
    return state_.submit size:
      Operation_ (UnsubscribePacket [filter] --packet-id=1) size

  /**
  Receives a complete message. Drains accepted messages before reporting closure.

  Returns null after normal closure; throws the stored cause after failure.

  No message is dropped if the application is slower than the broker. When the inbox is
    full (see the constructor), then the client stops reading from the connection until
    this method takes a message. The broker has to keep the other messages. It only gets
    the acknowledgment for a message with QoS 1 or 2 when the message is in the inbox.

  While the client isn't reading, it doesn't see acknowledgments that the broker sent after
    the unread messages. It is fine to call $publish, $subscribe, or $unsubscribe between
    two calls to this method, but the task that receives must not wait for a receipt, unless
    it is the one of a QoS 0 publish, and no publish with a higher QoS is pending. With a full inbox, the acknowledgment might be behind
    a message that only this task can take. For the same reason these methods can block when
    too many operations are pending. Wait in a different task, or keep the receipt and check
    it later.
  Similarly, a broker may send the retained messages of a new subscription before it
    acknowledges the subscription. If they might not fit into the inbox, then receive them
    while another task waits for the receipt.

  If the application doesn't take any message from a full inbox for a whole keep-alive
    interval, then the client closes the connection, reports CONSUMER_STALLED as
    $last-connection-error, and connects again. If the application also takes no message
    during the next connection that gets stuck, then the client fails with a $CapacityError.
    All receipts, and all blocked calls, throw this error. Without keep-alive
    ($SessionOptions.keep-alive is zero) the client waits forever.
  Messages that the broker doesn't store for this client, like those with QoS 0, are lost
    when the connection is closed.

  Several tasks can receive at the same time. Each message goes to one of them.
  */
  receive -> Message?:
    check-started_
    return state_.receive: Message it

  check-started_:
    if not started_: throw "NOT_STARTED"

  check-size_ size/int:
    if size > wire_.max-packet-size: throw (CapacityError "packet bytes")

  // The following methods are the differences between the versions of the protocol. The
  // client in 'v5.toit' overrides them.

  connect-packet_ -> ConnectPacket:
    return ConnectPacket options_.client-id --clean-session=options_.clean-session
        --username=options_.username
        --password=options_.password
        --keep-alive=options_.keep-alive
        --last-will=options_.last-will

  /**
  Handles the answer to CONNECT. Throws if the broker refused the connection.

  Returns the keep-alive interval of this connection.
  */
  accept-connack_ ack/ConnAckPacket -> Duration:
    code := ack.return-code
    if code == ConnAckPacket.SERVER-UNAVAILABLE: throw (ConnectionError "SERVER_UNAVAILABLE" code)
    if code != 0: throw (MqttError "CONNECTION_REFUSED" --cause=code)
    return options_.keep-alive

  /** Completes the $request. The I/O timeout includes the time for this method. */
  prepare-handshake_ request/ConnectPacket -> none:

  /** Returns the answer to a $packet that the broker sent instead of CONNACK. */
  answer-handshake_ packet/Packet -> Packet:
    throw (ProtocolError "expected CONNACK")

  /** Returns how many publishes the broker accepts before it has acknowledged the first one. */
  receive-maximum_ -> int: return 0xffff

  /** Throws an $MqttError if the broker told us that it doesn't support the given $packet. */
  check-supported_ packet/Packet -> none:

  /** Creates the error for the receipt of an operation that the broker rejected. */
  rejection_ kind/string --code/int --acknowledgment/Packet --topic/string -> MqttError:
    return MqttError kind --cause=topic

  /** Handles a DISCONNECT packet of the broker. */
  handle-disconnect_ packet/DisconnectPacket -> none:
    throw (ProtocolError "unexpected packet")

  /** Tells the broker why we close the connection. The $failure is the reason. */
  report-failure_ connection/PacketConnection_ failure/any -> none:

  run_:
    terminal/any := null
    // Also runs when close cancels a connecting or sleeping owner.
    // Without 'finish', other tasks would wait for this client forever.
    defer: critical-do --no-respect-deadline:
      retry-out-of-memory_: release-connection_
      retry-out-of-memory_: state_.finish --failure=terminal
      pending_.clear
      subscriptions_.clear
      resend_.clear
      unsent_ = null
      owner_ = null
    // Nobody catches an exception of this task. It would end the program.
    failure := catch: terminal = run-attempts_
    if failure: terminal = failure
    if terminal: retry-out-of-memory_: logger_.error "client failed" --tags={"error": terminal}

  /** Connects until the client is closed. Returns the failure if it can't connect anymore. */
  run-attempts_ -> any:
    attempt := 0
    while not state_.stopping:
      failure := catch:
        state_.begin-attempt
        connect-and-run_
      if state_.stopping: break
      if connected-since_ and Time.monotonic-us - connected-since_ >= retry_.stable-after.in-us:
        attempt = 0
      connected-since_ = null
      delay/Duration? := null
      bookkeeping-failure := retry-out-of-memory_:
        // Closing the connection releases memory, and accepted operations stay pending.
        if is-memory-error_ failure: failure = ConnectionError "OUT_OF_MEMORY" failure
        if not failure: failure = ConnectionError "CONNECTION_CLOSED" null
        state_.record-failure failure
        delay = retry_.delay failure attempt
      if bookkeeping-failure: return bookkeeping-failure
      attempt++
      if not delay: return failure
      retry-out-of-memory_: logger_.warn "not connected" --tags={"error": failure, "retry-in": delay}
      retry-out-of-memory_: sleep delay
    return null

  connect-and-run_:
    defer: critical-do --no-respect-deadline:
      retry-out-of-memory_: release-connection_
    connection := open-connection_
    defer: | is-exception exception |
      if is-exception: report-failure_ connection exception.value

    request := connect-packet_
    was-uncertain := is-session-uncertain_
    ack := handshake_ connection request
    // If the broker refuses the connection, then it doesn't create a session.
    if ack.return-code != 0: is-session-uncertain_ = was-uncertain
    keep-alive := accept-connack_ ack
    if request.clean-session and ack.session-present: throw (ProtocolError "unexpected session")
    if state_.stopping: return

    connected-since_ = Time.monotonic-us
    prepare-session_ --had-session=ack.session-present --is-uncertain=was-uncertain
    start-reader_ connection state_.connect
    state_.set-online
    retry-out-of-memory_: logger_.info "connected" --tags={"session-present": ack.session-present}
    exchange-packets_ connection (KeepAlive_ keep-alive connected-since_)
    connection.write DisconnectPacket

  open-connection_ -> PacketConnection_:
    link/Link? := null
    // Closes the link if there isn't enough memory for the connection.
    defer: critical-do --no-respect-deadline:
      if link: retry-out-of-memory_: link.close
    failure := catch:
      with-timeout timeout_: link = connector_.open
    if failure: throw (ConnectionError "CONNECT_FAILED" failure)
    connection := PacketConnection_ link wire_ --write-timeout=timeout_
    connection_ = connection
    link = null  // Now owned by the connection.
    return connection

  handshake_ connection/PacketConnection_ request/ConnectPacket -> ConnAckPacket:
    response/Packet? := null
    failure := catch --unwind=(: it is MqttError):
      with-timeout timeout_:
        prepare-handshake_ request
        is-session-uncertain_ = true
        connection.write request
        response = connection.read
        while response and response is not ConnAckPacket:
          connection.write (answer-handshake_ response)
          response = connection.read
    if failure: throw (ConnectionError "HANDSHAKE_FAILED" failure)
    // The broker may close the connection without an answer, for example while it
    // restarts. That's not a protocol error, and is worth another attempt.
    if not response: throw (ConnectionError "CONNECTION_CLOSED" null)
    return response as ConnAckPacket

  /** The main loop of the owner while there is a connection. Returns when the client is closed. */
  exchange-packets_ connection/PacketConnection_ keepalive/KeepAlive_ -> none:
    while not state_.stopping:
      // A large message needs some time, but shows that the broker is there.
      keepalive.read (max state_.last-progress connection.last-read)
      if state_.paused and keepalive.is-stalled Time.monotonic-us:
        stalled := CapacityError "incoming messages"
        // If this already happened, and the application still hasn't taken a message, then
        // it probably waits for an operation whose acknowledgment is behind the unread
        // messages. Another connection would not help. This error ends the lifetime.
        if state_.record-stall: throw stalled
        throw (ConnectionError "CONSUMER_STALLED" stalled)
      if keepalive.ping-expired Time.monotonic-us:
        throw (ConnectionError "PING_TIMEOUT" null)
      if keepalive.ping-due Time.monotonic-us:
        connection.write PingReqPacket
        keepalive.wrote Time.monotonic-us --ping

      resend := next-resend_
      operation/Operation_? := resend ? resend_[resend] : unsent_
      if operation and can-send_ operation:
        send-operation_ operation connection
        if resend: resend_.remove --at=resend
        else: unsent_ = null
        keepalive.wrote Time.monotonic-us
        continue

      event := state_.next
          --deadline=(keepalive.next-deadline --paused=state_.paused)
          --operations=(not unsent_)
          --publishes=(resend_.is-empty and in-flight_ < receive-maximum_)
          --has-older=(not resend_.is-empty)
      if event is Operation_:
        unsent_ = event
      else if event is PacketEvent_:
        received := event as PacketEvent_
        if received.failure: throw received.failure
        if not received.packet: throw (ConnectionError "CONNECTION_CLOSED" null)
        if handle-packet_ received.packet connection keepalive:
          keepalive.wrote Time.monotonic-us

  start-reader_ connection/PacketConnection_ generation/int:
    reader_ = task --background::
      while not Task.current.is-canceled:
        packet/Packet? := null
        failure := catch: packet = connection.read
        if Task.current.is-canceled: break
        // The owner waits for this event. Without it, an acknowledgment would be lost.
        while not Task.current.is-canceled:
          event-failure := retry-out-of-memory_:
            state_.received (PacketEvent_ generation packet --failure=failure)
          if not is-memory-error_ event-failure: break
        if failure or not packet: break

  release-connection_:
    state_.disconnect
    if reader_:
      reader_.cancel
      reader_ = null
    if connection_:
      connection_.close
      connection_ = null

  allocate-id_ -> int:
    0xffff.repeat:
      id := next-id_
      next-id_ = id == 0xffff ? 1 : id + 1
      if not pending_.contains id: return id
    throw (CapacityError "packet identifiers")

  /** Whether the broker accepts the $operation now, or only after more acknowledgments. */
  can-send_ operation/Operation_ -> bool:
    return not is-acknowledged-publish_ operation or in-flight_ < receive-maximum_

  /** The index of the next operation in $resend_ that can be sent now, or null. */
  next-resend_ -> int?:
    resend_.size.repeat: if can-send_ resend_[it]: return it
    return null

  static is-acknowledged-publish_ operation/Operation_ -> bool:
    return operation.packet is PublishPacket and (operation.packet as PublishPacket).qos > 0

  /**
  Writes the packet of the $operation.

  The operation fails if it's impossible to send it, now or after reconnecting. That isn't
    a failure of the connection.
  */
  send-operation_ operation/Operation_ connection/PacketConnection_ -> none:
    packet := operation.packet
    failure := catch --unwind=(: not is-rejected_ it):
      check-supported_ packet
      if packet is PublishPacket and (packet as PublishPacket).qos == 0:
        // QoS 0 has no retry receipt: a failed write is an uncertain delivery.
        write-failure := catch: connection.write packet
        // In these cases nothing was sent. Without enough memory for the packet, the operation stays
        // in $unsent_ for the next connection.
        if write-failure is CapacityError or is-memory-error_ write-failure: throw write-failure
        state_.complete operation --failure=write-failure
        if write-failure:
          unsent_ = null
          throw write-failure
        return
      if packet is SubscribePacket and not operation.registered: remember-subscription_ operation
      // Only the first time. After a reconnect, there might already be a newer subscription.
      if packet is UnsubscribePacket and not operation.registered:
        filter := (packet as UnsubscribePacket).topics.first
        if subscriptions_.contains filter: operation.replaced = subscriptions_[filter]
        subscriptions_.remove filter
      if not operation.registered: register_ operation
      connection.write packet
      if packet is PublishPacket or packet is PubRelPacket:
        // The broker counts a message with QoS 2 until it has sent PUBCOMP.
        operation.in-flight = true
        in-flight_++
    if failure:
      state_.complete operation --failure=failure
      if operation.registered: pending_.remove packet.packet-id
      if packet is SubscribePacket: forget-subscription_ operation
      if operation.internal: throw failure

  static is-rejected_ failure/any -> bool:
    return failure is MqttError and failure is not ConnectionError and failure is not ProtocolError

  /**
  Assigns a packet identifier.

  Must happen before the packet is written, so that its acknowledgment finds the operation.
  */
  register_ operation/Operation_ -> none:
    id := allocate-id_
    // If there isn't enough memory for the entry, then the operation isn't changed. It is
    // still in $unsent_, and the next connection sends it.
    pending_[id] = operation
    operation.packet.packet-id = id
    operation.registered = true
    // If the write fails, then the operation is sent again because it's in $pending_.
    if identical operation unsent_: unsent_ = null

  remember-subscription_ operation/Operation_ -> none:
    packet := operation.packet as SubscribePacket
    filter := packet.topics.first.topic
    current/SubscribePacket? := subscriptions_.get filter
    if not current and subscriptions_.size >= max-subscriptions_: throw (CapacityError "subscriptions")
    // This can be the second attempt.
    if not identical current packet: operation.replaced = current
    subscriptions_[filter] = packet

  /**
  Doesn't subscribe again after reconnecting, unless there is a newer request.

  The broker still has the earlier subscription for the same filter.
  */
  forget-subscription_ operation/Operation_ -> none:
    packet := operation.packet as SubscribePacket
    filter := packet.topics.first.topic
    if not identical packet (subscriptions_.get filter):
      // A newer request must not go back to this one if it is rejected, too.
      pending_.do --values: | newer/Operation_ |
        if identical newer.replaced packet: newer.replaced = operation.replaced
      if unsent_ and identical unsent_.replaced packet: unsent_.replaced = operation.replaced
      return
    if operation.replaced: subscriptions_[filter] = operation.replaced
    else: subscriptions_.remove filter

  /**
  Collects everything that the broker of a new connection doesn't know yet.

  If $is-uncertain is true, then the session of the broker might be a new one.
  Can be repeated for the next connection, if it runs out of memory.
  */
  prepare-session_ --had-session/bool --is-uncertain/bool -> none:
    if not had-session: is-session-lost_ = true
    in-flight_ = 0
    resend_.clear
    changing := {}
    pending_.do --values: | operation/Operation_ |
      if is-session-lost_:
        if operation.packet is PubRelPacket: operation.packet = operation.replaced
        // The new session has no earlier subscriptions either.
        operation.replaced = null
      packet := operation.packet
      operation.in-flight = false
      if packet is SubscribePacket: changing.add (packet as SubscribePacket).topics.first.topic
      if packet is UnsubscribePacket: changing.add (packet as UnsubscribePacket).topics.first
      if packet is PublishPacket: (packet as PublishPacket).duplicate = true
      resend_.add operation
    if is-session-lost_: state_.forget-unreleased
    if is-session-lost_ or is-uncertain:
      // Subscribing again is harmless if the broker still has the subscription.
      subscriptions_.do: | filter/string subscription/SubscribePacket |
        if changing.contains filter: continue.do
        packet := SubscribePacket subscription.topics --packet-id=1 --properties=subscription.properties
        operation := Operation_ packet 0 --internal
        // Already now, so that it isn't lost if this connection ends before it is sent.
        register_ operation
        resend_.add operation
    is-session-lost_ = false
    is-session-uncertain_ = false

  /** Handles a $packet of the broker. Returns whether it wrote an answer. */
  handle-packet_ packet/Packet connection/PacketConnection_ keepalive/KeepAlive_ -> bool:
    if packet is PingRespPacket:
      keepalive.received-pong
    else if packet is PublishPacket:
      // The message is already in the inbox.
      return acknowledge_ packet --qos=(packet as PublishPacket).qos connection
    else if packet is SkippedMessagePacket:
      dropped-messages_++
      retry-out-of-memory_: logger_.warn "dropped a message that is too large"
      return acknowledge_ packet --qos=(packet as SkippedMessagePacket).qos connection
    else if packet is PubRelPacket:
      is-known := state_.release-message packet.packet-id
      connection.write
          PubCompPacket --packet-id=packet.packet-id --reason-code=(is-known ? 0 : PublishResponsePacket.UNKNOWN-ID)
      return true
    else if packet is AckPacket:
      operation/Operation_? := pending_.get packet.packet-id
      if operation: return handle-acknowledgment_ packet operation connection
      if packet is PubRecPacket:
        // Without an answer, the broker would wait forever.
        connection.write (PubRelPacket --packet-id=packet.packet-id --reason-code=PublishResponsePacket.UNKNOWN-ID)
        return true
    else if packet is DisconnectPacket:
      handle-disconnect_ (packet as DisconnectPacket)
    else:
      throw (ProtocolError "unexpected packet")
    return false

  /** Acknowledges a message of the broker. Returns whether that was necessary. */
  acknowledge_ packet/Packet --qos/int connection/PacketConnection_ -> bool:
    if qos == 0: return false
    connection.write
        qos == 1 ? (PubAckPacket --packet-id=packet.packet-id) : (PubRecPacket --packet-id=packet.packet-id)
    return true

  /** Handles the acknowledgment for an $operation. Returns whether it wrote an answer. */
  handle-acknowledgment_ packet/Packet operation/Operation_ connection/PacketConnection_ -> bool:
    sent := operation.packet
    result/int? := null
    failure/MqttError? := null
    if sent is PublishPacket:
      publish := sent as PublishPacket
      if publish.qos == 1 and packet is not PubAckPacket: throw (ProtocolError "expected PUBACK")
      if publish.qos == 2 and packet is not PubRecPacket: throw (ProtocolError "expected PUBREC")
      code := (packet as PublishResponsePacket).reason-code
      if is-failure_ code:
        failure = rejection_ "PUBLISH_REJECTED" --code=code --acknowledgment=packet --topic=publish.topic
      else if publish.qos == 2:
        // The broker owns the message now. Sending it again in the same session would duplicate it.
        operation.replaced = publish
        operation.packet = PubRelPacket --packet-id=packet.packet-id
        connection.write operation.packet
        return true
    else if sent is PubRelPacket and packet is PubRecPacket:
      // The broker didn't notice that we already answered.
      connection.write sent
      return true
    else if sent is PubRelPacket:
      // If the broker doesn't know the identifier, then it has already completed the message.
      if packet is not PubCompPacket: throw (ProtocolError "expected PUBCOMP")
    else if sent is SubscribePacket:
      if packet is not SubAckPacket: throw (ProtocolError "expected SUBACK")
      subscription := sent as SubscribePacket
      requested/TopicQos := subscription.topics.first
      codes := (packet as SubAckPacket).qos
      if codes.size != 1: throw (ProtocolError "SUBACK count")
      result = codes.first
      if is-failure_ result:
        forget-subscription_ operation
        failure = rejection_ "SUBSCRIPTION_REJECTED" --code=result --acknowledgment=packet
            --topic=requested.topic
        result = null
      else if result > requested.max-qos:
        throw (ProtocolError "SUBACK exceeds requested QoS")
    else:
      if packet is not UnsubAckPacket: throw (ProtocolError "expected UNSUBACK")
      codes := (packet as UnsubAckPacket).reason-codes
      if codes.size > 1: throw (ProtocolError "UNSUBACK count")
      if not codes.is-empty and is-failure_ codes.first:
        filter := (sent as UnsubscribePacket).topics.first
        if operation.replaced and not subscriptions_.contains filter: subscriptions_[filter] = operation.replaced
        failure = rejection_ "UNSUBSCRIPTION_REJECTED" --code=codes.first --acknowledgment=packet
            --topic=filter
    // First, so that the client sends the operation again if there isn't enough memory.
    state_.complete operation --value=result --failure=failure
    if operation.in-flight: in-flight_--
    pending_.remove packet.packet-id
    if failure and operation.internal: throw failure
    return false

  static is-failure_ code/int -> bool:
    return code >= SubAckPacket.FAILED-SUBSCRIPTION-QOS
