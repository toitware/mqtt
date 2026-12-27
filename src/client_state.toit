// Copyright (C) 2026 Toit contributors.
// Use of this source code is governed by an MIT-style license that can be
// found in the LICENSE file.

import .completion
import .errors
import .packets

/** A complete incoming message, owned by its receiver. */
class Message:
  topic/string
  payload/ByteArray
  qos/int
  retain/bool
  duplicate/bool
  constructor packet/PublishPacket:
    topic = packet.topic
    payload = packet.payload
    qos = packet.qos
    retain = packet.retain
    duplicate = packet.duplicate

class Operation_:
  packet/Packet := ?
  receipt/Completion_ := Completion_
  bytes/int
  internal/bool
  constructor .packet .bytes --.internal=false:

class PacketEvent_:
  generation/int
  packet/Packet?
  failure/any
  constructor .generation .packet --.failure=null:

  is-message -> bool: return packet is PublishPacket

  /** The number of bytes that are charged to the inbox. */
  bytes -> int:
    if not is-message: return 0
    return (packet as PublishPacket).topic.size + packet.payload.size

/**
The admission and notification boundary. No network or user callback runs here.

Accepted operations remain charged until completion, including while disconnected.
  All blocking predicates include terminal/closing state.

Incoming messages are charged to the inbox when the reader hands them over, and stay
  charged until the application takes them. If the inbox is full, then the reader waits
  with one message in its hands, and doesn't read from the connection. All other packets
  are for the owner, which never waits for the application. They only need a small queue,
  and a full inbox doesn't delay those that arrived before the reader had to wait.
*/
monitor ClientState_:
  static MAX-CONTROL-EVENTS_ ::= 16

  max-operations_/int
  max-bytes_/int
  max-incoming_/int
  max-incoming-bytes_/int
  events_/Deque := Deque
  control-events_/int := 0
  active_/List := []
  bytes_/int := 0
  incoming_/Deque := Deque
  /** The number of messages in $incoming_ and in $events_. */
  incoming-count_/int := 0
  /** The size of the messages in $incoming_ and in $events_. */
  incoming-bytes_/int := 0
  generation_/int := 0
  /** Whether the reader waits for the application. */
  paused/bool := false
  /** When the reader last received a packet, or the application made room for a paused reader. */
  last-progress/int := 0
  /** Why nobody may wait for the broker, if the client itself waits for the application. */
  stall_/ConnectionError? := null
  stopping/bool := false
  terminal_/bool := false
  failure_/any := null
  online_/bool := false
  status/string := "created"
  last-connection-error/any := null
  lifetime/Completion_ := Completion_

  constructor .max-operations_ .max-bytes_ .max-incoming_ .max-incoming-bytes_:
    if max-operations_ < 1 or max-bytes_ < 1 or max-incoming_ < 1 or max-incoming-bytes_ < 1:
      throw "INVALID_ARGUMENT"

  submit bytes/int [create] -> Receipt:
    if bytes > max-bytes_: throw (CapacityError "outgoing bytes")
    await: stopping or stall_ or (can-submit_ bytes)
    check-open_
    if not can-submit_ bytes: throw stall_
    operation/Operation_ := create.call
    if stall_: operation.receipt.interrupt stall_
    active_.add operation
    bytes_ += bytes
    events_.add operation
    return operation.receipt

  can-submit_ bytes/int -> bool:
    return active_.size < max-operations_ and bytes_ + bytes <= max-bytes_

  /** Accepts the packets of a new connection. Returns its generation. */
  connect -> int:
    last-progress = Time.monotonic-us
    return ++generation_

  /**
  Ends the current connection, and wakes its reader.

  Drops the packets that weren't handled yet. The broker didn't get an acknowledgment
    for them, and sends them again.
  */
  disconnect:
    generation_++
    online_ = false
    paused = false
    control-events_ = 0
    events_.size.repeat:
      event := events_.remove-first
      if event is Operation_: events_.add event
      else: release_ event

  /**
  Hands a packet of the reader to the owner.

  Waits while there isn't enough room. Drops the event if its connection has ended.
  */
  received event/PacketEvent_:
    if event.generation != generation_: return
    last-progress = Time.monotonic-us
    if event.bytes > max-incoming-bytes_:
      // Waiting would not help.
      event = PacketEvent_ event.generation null --failure=(CapacityError "incoming message bytes")
    if event.is-message and not has-room_ event: paused = true
    await: stopping or event.generation != generation_ or has-room_ event
    if stopping or event.generation != generation_: return
    paused = false
    events_.add event
    if event.is-message:
      incoming-count_++
      incoming-bytes_ += event.bytes
    else:
      control-events_++

  has-room_ event/PacketEvent_ -> bool:
    if not event.is-message: return control-events_ < MAX-CONTROL-EVENTS_
    return incoming-count_ < max-incoming_ and incoming-bytes_ + event.bytes <= max-incoming-bytes_

  release_ event/PacketEvent_:
    if event.is-message:
      incoming-count_--
      incoming-bytes_ -= event.bytes

  /** Returns the next event for the owner. A message is in the inbox when this method returns. */
  next --deadline/int?=null -> any:
    if deadline == null:
      await: stopping or not events_.is-empty
    else:
      try-await --deadline=deadline: stopping or not events_.is-empty
    if stopping or events_.is-empty: return null
    event := events_.remove-first
    if event is PacketEvent_:
      received := event as PacketEvent_
      if received.is-message: incoming_.add (Message (received.packet as PublishPacket))
      else: control-events_--
    return event

  complete operation/Operation_ --value=null --failure=null:
    if not operation.internal and active_.contains operation:
      active_.remove operation
      bytes_ -= operation.bytes
    operation.receipt.complete value --failure=failure

  receive -> Message?:
    await: terminal_ or not incoming_.is-empty
    if not incoming_.is-empty:
      message/Message := incoming_.remove-first
      incoming-count_--
      incoming-bytes_ -= message.topic.size + message.payload.size
      if paused: last-progress = Time.monotonic-us
      return message
    if failure_: throw failure_
    return null

  /**
  Waits until the application has taken all messages from the inbox, or the client is stopping.

  The application might be waiting for an operation instead, but nothing completes while there
    is no connection. Therefore, everything that waits throws the $failure. The operations
    stay pending.
  */
  wait-for-consumer failure/ConnectionError -> none:
    if stopping: return
    status = "stalled"
    stall_ = failure
    active_.do: it.receipt.interrupt failure
    // With less, a new connection could get stuck immediately. The message that didn't fit
    // might need the whole inbox.
    await: stopping or incoming_.is-empty
    if stopping: return
    status = "reconnecting"
    stall_ = null
    active_.do: it.receipt.interrupt null

  begin-attempt:
    if not stopping: status = "connecting"

  record-failure failure/any:
    last-connection-error = failure
    if not stopping: status = "reconnecting"

  set-online:
    online_ = true
    status = "online"

  wait-online:
    await: stopping or online_
    check-open_

  request-close:
    if not terminal_: status = "closing"
    stopping = true
    online_ = false

  finish --failure=null:
    if terminal_: return
    stopping = true
    terminal_ = true
    online_ = false
    failure_ = failure
    status = failure ? "failed" : "closed"
    operation-failure := failure or MqttError "CLIENT_CLOSED"
    active_.do: it.receipt.complete --failure=operation-failure
    active_.clear
    events_.clear
    bytes_ = 0
    lifetime.complete --failure=failure

  check-open_:
    if stopping: throw (failure_ or MqttError "CLIENT_CLOSED")
