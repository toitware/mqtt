// Copyright (C) 2026 Toit contributors.
// Use of this source code is governed by an MIT-style license that can be
// found in the LICENSE file.

import io
import .client-state
import .completion
import .errors
import .link
import .packets
import .retry
import .session-options
import .topic-qos
import .topics
import .wire

export Message Receipt Completion_

/**
A bounded MQTT 3.1.1 client with one owner for its lifetime and session.

Start creates the owner task. Observe terminal failure through wait-closed, an
  operation receipt, or receive. Transient connection failures keep accepted
  operations pending. Application code never runs on the protocol reader.
*/
class Client:
  static CONSUMER-STALLED_ ::= "CONSUMER_STALLED"

  connector_/Connector
  options_/SessionOptions
  retry_/RetryPolicy
  wire_/Wire
  state_/ClientState_
  timeout_/Duration
  max-subscriptions_/int
  subscriptions_/Map := {:}
  pending_/Map := {:}
  next-id_/int := 1
  started_/bool := false
  owner_/Task? := null
  reader_/Task? := null
  connection_/PacketConnection_? := null
  connected-since_/int? := null

  /**
  Constructs a client. Nothing happens before the call to $start.

  The defaults of the memory limits are meant for an ESP32, which has about 100 KB of free
    memory, and needs up to 40 KB of that for TLS. A client with full queues then uses about
    25 KB, or up to 50 KB if the messages are almost as large as the largest packet.
    Increase the limits for larger messages, or if there is more memory.

  The $max-packet-size is the limit for a whole packet, in both directions. Receiving a
    larger packet ends the client with a $CapacityError.

  The $max-pending-bytes limit all operations that aren't completed yet. When they are
    exhausted, then $publish, $subscribe, and $unsubscribe wait. The number of operations
    is limited by $SessionOptions.max-pending.

  The inbox holds at most $max-incoming messages with together $max-incoming-bytes bytes
    (topics and payloads). When it is full, then the client stops reading; see $receive.
    One more message, which has been read already, is waiting for room.

  By default, the byte limits are 8 KB, but always large enough for the largest packet. If
    $max-incoming-bytes is smaller than a message, then this message ends the client, too.
  */
  constructor --connector/Connector --options/SessionOptions
      --retry/RetryPolicy=RetryPolicy
      --max-packet-size/int=8_192
      --max-pending-bytes/int=(max 8_192 max-packet-size)
      --max-incoming/int=16
      --max-incoming-bytes/int=(max 8_192 max-packet-size)
      --max-subscriptions/int=64
      --io-timeout/Duration=(Duration --s=10):
    if options.max-pending > 65_000 or max-subscriptions < 1 or max-subscriptions > 256 or io-timeout.in-us <= 0:
      throw "INVALID_ARGUMENT"
    if options.keep-alive.in-us < 0 or options.keep-alive.in-s > 0xffff:
      throw "INVALID_ARGUMENT"
    // MQTT encodes keepalive in whole seconds.
    if options.keep-alive.in-us % 1_000_000 != 0: throw "INVALID_ARGUMENT"
    connector_ = connector
    options_ = SessionOptions --client-id=options.client-id
        --clean-session=options.clean-session
        --username=options.username
        --password=options.password
        --keep-alive=options.keep-alive
        --last-will=options.last-will
        --max-pending=options.max-pending
    retry_ = retry
    wire_ = Wire --max-packet-size=max-packet-size
    state_ = ClientState_ options.max-pending max-pending-bytes max-incoming max-incoming-bytes
    timeout_ = io-timeout
    max-subscriptions_ = max-subscriptions
    // Reject invalid CONNECT options before starting any background work.
    wire_.encode connect-packet_

  /**
  The current lifecycle state: created, connecting, online, reconnecting, stalled, closing,
    closed, or failed.

  In the state "stalled" there is no connection, and the client waits for the application to
    call $receive.
  */
  connection-state -> string:
    return state_.status

  /** The most recent attempt failure, retained even after recovery. */
  last-connection-error -> any:
    return state_.last-connection-error

  /** Starts the lifetime owner. Call exactly once. */
  start -> none:
    if started_: throw "ALREADY_STARTED"
    started_ = true
    owner_ = task --background:: run_

  /**
  Waits for an online connection, or throws if the client stops.

  Don't call this method in the task that receives. If the client is stalled, then it only
    connects again after that task has emptied the inbox. See $receive.
  */
  wait-connected -> none:
    check-started_
    state_.wait-online

  /** Waits for cleanup; throws the stored terminal failure, if any. */
  wait-closed -> none:
    check-started_
    state_.lifetime.wait

  /**
  Requests shutdown. Use wait-closed to wait for cleanup.

  Normal shutdown sends DISCONNECT if online, within the I/O timeout. Force
    aborts the attempt immediately. Accepted but unacknowledged operations fail
    with CLIENT_CLOSED; already completed receipts remain unchanged.
  */
  close --force/bool=false -> none:
    state_.request-close
    if not started_:
      started_ = true
      state_.finish
    else if owner_ and (force or not connected-since_):
      owner_.cancel

  /**
  Accepts a publish, blocking only for bounded admission capacity. Throws instead of
    blocking if the client is stalled; see $receive.

  The payload is copied on admission. For QoS 1 the returned receipt completes
    on PUBACK; for QoS 0 it completes after the write. Reconnection may duplicate
    QoS 1 delivery. Timing out on the receipt does not cancel that delivery.
  */
  publish topic/string payload/io.Data --qos/int=1 --retain/bool=false -> Receipt:
    check-started_
    validate-topic topic
    if qos != 0 and qos != 1: throw "INVALID_ARGUMENT"
    size := topic.size + payload.byte-size + 9
    check-size_ size
    return state_.submit size:
      bytes := ByteArray.from payload
      packet := PublishPacket topic bytes --qos=qos --retain=retain --packet-id=(qos == 1 ? 1 : null)
      Operation_ packet size

  /** Subscribes to a filter; the receipt returns its granted QoS or throws. */
  subscribe filter/string --max-qos/int=1 -> Receipt:
    check-started_
    validate-filter filter
    if max-qos != 0 and max-qos != 1: throw "INVALID_ARGUMENT"
    size := filter.size + 10
    check-size_ size
    return state_.submit size:
      Operation_ (SubscribePacket [TopicQos filter --max-qos=max-qos] --packet-id=1) size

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
    the acknowledgment for a QoS 1 message when the message is in the inbox.

  While the client isn't reading, it doesn't see acknowledgments that the broker sent after
    the unread messages. It is fine to call $publish, $subscribe, or $unsubscribe between
    two calls to this method, but the task that receives must not wait for a receipt, unless
    it is the one of a QoS 0 publish. With a full inbox, the acknowledgment might be behind
    a message that only this task can take. For the same reason these methods can block when
    too many operations are pending. Wait in a different task, or keep the receipt and check
    it later.
  Similarly, a broker may send the retained messages of a new subscription before it
    acknowledges the subscription. The same is true for the messages that it stored for a
    session that is resumed ($SessionOptions.clean-session is false), even if the
    subscription isn't new. If they might not fit into the inbox, then receive them while
    another task waits for the receipt.

  If the application doesn't take any message from a full inbox for a whole keep-alive
    interval, then the client is stalled: it closes the connection, reports CONSUMER_STALLED
    as $last-connection-error, and connects again when the application has taken all
    messages from the inbox. This doesn't count as an attempt of the $RetryPolicy, but a
    policy without any attempts ends the client.
  While the client is stalled, $Receipt.wait throws a $ConnectionError of the kind
    CONSUMER_STALLED, and so do $publish, $subscribe, and $unsubscribe if too many operations
    are pending. So a task that waits for a receipt instead of receiving can continue. All
    accepted operations stay pending, and are sent (again) on the next connection. There is
    no need to repeat them.
  Without keep-alive ($SessionOptions.keep-alive is zero) the client never closes the
    connection because of the application, and such a task waits forever.

  The broker publishes the last will when a stalled client disconnects. Messages that the
    broker doesn't store for this client are lost: those with QoS 0, and all of them if
    $SessionOptions.clean-session is true. Then the client also subscribes again, and gets
    retained messages from the start. Use a session that isn't clean if processing the
    messages of a full inbox can take longer than the keep-alive interval.

  Several tasks can receive at the same time. Each message goes to one of them.
  */
  receive -> Message?:
    check-started_
    return state_.receive

  check-started_:
    if not started_: throw "NOT_STARTED"

  check-size_ size/int:
    if size > wire_.max-packet-size: throw (CapacityError "packet bytes")

  connect-packet_ -> ConnectPacket:
    return ConnectPacket options_.client-id --clean-session=options_.clean-session
        --username=options_.username
        --password=options_.password
        --keep-alive=options_.keep-alive
        --last-will=options_.last-will

  run_:
    terminal/any := null
    attempt := 0
    try:
      while not state_.stopping:
        state_.begin-attempt
        failure := catch: connect-and-run_
        if state_.stopping: break
        if not failure: failure = ConnectionError "CONNECTION_CLOSED" null
        if connected-since_ and Time.monotonic-us - connected-since_ >= retry_.stable-after.in-us:
          attempt = 0
        connected-since_ = null
        state_.record-failure failure
        is-stall := failure is ConnectionError and failure.kind == CONSUMER-STALLED_
        // The connection was fine. Neither the stall nor the time until the application
        // continues may use up the attempts.
        if is-stall: attempt = 0
        delay := retry_.delay failure attempt
        if delay == null:
          terminal = failure
          break
        if is-stall: state_.wait-for-consumer failure
        else: attempt++
        sleep delay
    finally:
      // Also runs when close cancels a connecting or sleeping owner.
      critical-do:
        release-connection_
        state_.finish --failure=terminal
        pending_.clear
        subscriptions_.clear
        owner_ = null

  connect-and-run_:
    try:
      link/Link? := null
      failure := catch:
        with-timeout timeout_: link = connector_.open
      if failure: throw (ConnectionError "CONNECT_FAILED" failure)
      connection_ = PacketConnection_ link wire_ --write-timeout=timeout_
      response/Packet? := null
      failure = catch:
        with-timeout timeout_:
          connection_.write connect-packet_
          response = connection_.read
      if failure:
        if failure is MqttError: throw failure
        throw (ConnectionError "HANDSHAKE_FAILED" failure)
      if response is not ConnAckPacket: throw (ProtocolError "expected CONNACK")
      ack := response as ConnAckPacket
      if ack.return-code == 3: throw (ConnectionError "SERVER_UNAVAILABLE" ack.return-code)
      if ack.return-code != 0: throw (MqttError "CONNECTION_REFUSED" --cause=ack.return-code)
      if options_.clean-session and ack.session-present: throw (ProtocolError "unexpected session")
      if state_.stopping: return
      connected-since_ = Time.monotonic-us
      keepalive := KeepAlive_ options_.keep-alive connected-since_
      start-reader_ connection_ state_.connect
      restore-session_ ack.session-present keepalive
      state_.set-online
      while not state_.stopping:
        keepalive.read state_.last-progress
        if state_.paused and keepalive.is-stalled Time.monotonic-us:
          throw (ConnectionError CONSUMER-STALLED_ (CapacityError "incoming messages"))
        if keepalive.ping-expired Time.monotonic-us:
          throw (ConnectionError "PING_TIMEOUT" null)
        if keepalive.ping-due Time.monotonic-us:
          connection_.write PingReqPacket
          keepalive.wrote Time.monotonic-us --ping
        event := state_.next --deadline=(keepalive.next-deadline --paused=state_.paused)
        if event is Operation_:
          send-operation_ event keepalive
        else if event is PacketEvent_:
          received := event as PacketEvent_
          if received.failure: throw received.failure
          if not received.packet: throw (ConnectionError "CONNECTION_CLOSED" null)
          handle-packet_ received.packet keepalive
      connection_.write DisconnectPacket
    finally:
      critical-do: release-connection_

  start-reader_ connection/PacketConnection_ generation/int:
    reader_ = task --background::
      while not Task.current.is-canceled:
        packet/Packet? := null
        failure := catch: packet = connection.read
        if Task.current.is-canceled: break
        state_.received (PacketEvent_ generation packet --failure=failure)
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

  send-operation_ operation/Operation_ keepalive/KeepAlive_:
    packet := operation.packet
    if packet is PublishPacket:
      publish := packet as PublishPacket
      if publish.qos == 0:
        // QoS 0 has no retry receipt: a failed write is an uncertain delivery.
        failure := catch: connection_.write packet
        state_.complete operation --failure=failure
        if failure: throw failure
        keepalive.wrote Time.monotonic-us
        return
      packet = publish.with --packet-id=allocate-id_
      pending_[(packet as PublishPacket).packet-id] = operation
    else if packet is SubscribePacket:
      subscribe := packet as SubscribePacket
      filter := subscribe.topics.first.topic
      if not subscriptions_.contains filter and subscriptions_.size >= max-subscriptions_:
        state_.complete operation --failure=(CapacityError "subscriptions")
        return
      subscriptions_[filter] = subscribe.topics.first.max-qos
      packet = SubscribePacket subscribe.topics --packet-id=allocate-id_
      pending_[(packet as SubscribePacket).packet-id] = operation
    else:
      unsubscribe := packet as UnsubscribePacket
      subscriptions_.remove unsubscribe.topics.first
      packet = UnsubscribePacket unsubscribe.topics --packet-id=allocate-id_
      pending_[(packet as UnsubscribePacket).packet-id] = operation
    operation.packet = packet
    connection_.write packet
    keepalive.wrote Time.monotonic-us

  restore-session_ had-session/bool keepalive/KeepAlive_:
    changing := {}
    pending_.do --values: | operation/Operation_ |
      packet := operation.packet
      if packet is SubscribePacket: changing.add (packet as SubscribePacket).topics.first.topic
      if packet is UnsubscribePacket: changing.add (packet as UnsubscribePacket).topics.first
      if packet is PublishPacket:
        packet = (packet as PublishPacket).with --duplicate
      connection_.write packet
      keepalive.wrote Time.monotonic-us
    if had-session: return
    subscriptions_.do: | filter/string qos/int |
      if changing.contains filter: continue.do
      packet := SubscribePacket [TopicQos filter --max-qos=qos] --packet-id=1
      send-operation_ (Operation_ packet 0 --internal) keepalive

  handle-packet_ packet/Packet keepalive/KeepAlive_:
    if packet is PingRespPacket:
      keepalive.received-pong
      return
    if packet is PublishPacket:
      // The message is already in the inbox. Only now may the broker forget it.
      publish := packet as PublishPacket
      if publish.qos == 1:
        connection_.write (PubAckPacket --packet-id=publish.packet-id)
        keepalive.wrote Time.monotonic-us
      return
    if packet is not AckPacket: throw (ProtocolError "unexpected packet")
    id := (packet as AckPacket).packet-id
    operation/Operation_? := pending_.get id
    if not operation: return
    sent := operation.packet
    if sent is PublishPacket:
      if packet is not PubAckPacket: throw (ProtocolError "expected PUBACK")
    else if sent is SubscribePacket:
      if packet is not SubAckPacket: throw (ProtocolError "expected SUBACK")
      ack := packet as SubAckPacket
      if ack.qos.size != 1: throw (ProtocolError "SUBACK count")
      filter := (sent as SubscribePacket).topics.first.topic
      if ack.qos.first == 0x80:
        failure := MqttError "SUBSCRIPTION_REJECTED" --cause=filter
        pending_.remove id
        subscriptions_.remove filter
        state_.complete operation --failure=failure
        if operation.internal: throw failure
        return
      if ack.qos.first > (sent as SubscribePacket).topics.first.max-qos:
        throw (ProtocolError "SUBACK exceeds requested QoS")
      subscriptions_[filter] = ack.qos.first
    else:
      if packet is not UnsubAckPacket: throw (ProtocolError "expected UNSUBACK")
      subscriptions_.remove (sent as UnsubscribePacket).topics.first
    pending_.remove id
    state_.complete operation --value=(packet is SubAckPacket ? (packet as SubAckPacket).qos.first : null)
