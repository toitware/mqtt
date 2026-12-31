// Copyright (C) 2026 Toit contributors.
// Use of this source code is governed by an MIT-style license that can be
// found in the LICENSE file.

import .completion_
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
  /**
  The packet to send, and to send again after reconnecting.

  Once the broker owns a message with QoS 2, this is the $PubRelPacket.
  */
  packet/Packet := ?
  /**
  What this operation has replaced, in case that it has to be undone.

  The $PublishPacket of a message with QoS 2 whose $packet is a $PubRelPacket: a broker that
    lost the session might also have lost the message. Or the earlier $SubscribePacket for
    the same filter, which is still valid if the broker rejects this operation.
  */
  replaced/Packet? := null
  /** Whether the packet was given an identifier, and might have been written. */
  registered/bool := false
  /** Whether this message counts as unacknowledged for the broker of the current connection. */
  in-flight/bool := false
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
    return is-message ? (packet as PublishPacket).content-size : 0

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
  /** Brokers usually have at most 10 to 100 unacknowledged messages for each client. */
  static MAX-UNRELEASED ::= 256

  max-operations_/int
  max-bytes_/int
  max-incoming_/int
  max-incoming-bytes_/int
  /** Accepted operations that the owner hasn't taken yet. */
  operations_/Deque := Deque
  /** The $PacketEvent_ objects that the owner hasn't taken yet. */
  packets_/Deque := Deque
  /** Whether it's the turn of $operations_. Neither kind of event can starve the other. */
  prefer-operation_/bool := false
  control-events_/int := 0
  active_/List := []
  bytes_/int := 0
  /** The inbox: a $PublishPacket for each complete message. */
  incoming_/Deque := Deque
  /** The number of messages in $incoming_ and in $packets_. */
  incoming-count_/int := 0
  /** The size of the messages in $incoming_ and in $packets_. */
  incoming-bytes_/int := 0
  /**
  The identifiers of messages with QoS 2 that the broker might send again.

  They belong to the session, and are kept while there is no connection.
  */
  unreleased_/Set := {}
  generation_/int := 0
  /** Whether the reader waits for the application. */
  paused/bool := false
  /** When the reader last received a packet, or the application made room for a paused reader. */
  last-progress/int := 0
  stalled_/bool := false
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
    await: stopping or (active_.size < max-operations_ and bytes_ + bytes <= max-bytes_)
    check-open_
    operation/Operation_ := create.call
    active_.add operation
    defer: | is-exception _ | if is-exception: active_.remove operation
    operations_.add operation
    bytes_ += bytes
    return operation.receipt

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
    while not packets_.is-empty: release_ packets_.remove-first

  /**
  Hands a packet of the reader to the owner.

  Waits while there isn't enough room. Drops the event if its connection has ended.
  */
  received event/PacketEvent_:
    if event.generation != generation_: return
    last-progress = Time.monotonic-us
    if event.bytes > max-incoming-bytes_:
      // Waiting would not help.
      message := event.packet as PublishPacket
      event = PacketEvent_ event.generation
          SkippedMessagePacket --qos=message.qos --packet-id=message.packet-id
    if event.is-message and not has-room_ event: paused = true
    await: stopping or event.generation != generation_ or has-room_ event
    if stopping or event.generation != generation_: return
    paused = false
    packets_.add event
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

  /**
  Returns the next event for the owner: an $Operation_ or a $PacketEvent_.

  If $operations is false, then only returns packets.
  If $publishes is false, then the broker doesn't accept any message with QoS 1 or 2 now. All
    other operations can overtake them, but messages stay in order.
  If $has-older is true, then older messages than the ones in the queue still have to be sent again.

  Returns null at the $deadline, and when the client is stopping.
  A message is in the inbox when this method returns.
  */
  next --deadline/int?=null --operations/bool=true --publishes/bool=true --has-older/bool=false -> any:
    if deadline == null:
      await: stopping or has-event_ operations publishes has-older
    else:
      try-await --deadline=deadline: stopping or has-event_ operations publishes has-older
    if stopping or not has-event_ operations publishes has-older: return null
    ready := operations ? (ready-operation_ publishes has-older) : null
    if ready and (prefer-operation_ or packets_.is-empty):
      prefer-operation_ = false
      return operations_.remove --at=ready
    prefer-operation_ = true
    event/PacketEvent_ := packets_.remove-first
    if event.is-message: deliver_ event
    else: control-events_--
    return event

  /** Adds a message to the inbox, unless it has QoS 2 and was already there. */
  deliver_ event/PacketEvent_:
    message := event.packet as PublishPacket
    if message.qos == 2 and unreleased_.contains message.packet-id:
      release_ event
      return
    // If there isn't enough memory, then the broker must send the message again.
    defer: | is-exception _ |
      if is-exception:
        release_ event
        if message.qos == 2: unreleased_.remove message.packet-id
    if message.qos == 2:
      if unreleased_.size >= MAX-UNRELEASED: throw (CapacityError "unreleased messages")
      unreleased_.add message.packet-id
    incoming_.add message

  /** Notes that the broker won't send the message again. Returns whether it was known. */
  release-message id/int -> bool:
    unreleased_.remove id --if-absent=: return false
    return true

  /** Forgets the messages of the last session. The identifiers now stand for different ones. */
  forget-unreleased -> none:
    unreleased_.clear

  has-event_ operations/bool publishes/bool has-older/bool -> bool:
    return not packets_.is-empty or (operations and (ready-operation_ publishes has-older) != null)

  /** The index of the first operation that can be sent, or null. See $next. */
  ready-operation_ publishes/bool has-older/bool -> int?:
    if publishes: return operations_.is-empty ? null : 0
    is-first := not has-older
    operations_.size.repeat: | index/int |
      packet := (operations_[index] as Operation_).packet
      if packet is not PublishPacket: return index
      if is-first and (packet as PublishPacket).qos == 0: return index
      is-first = false
    return null

  complete operation/Operation_ --value=null --failure=null:
    // First, since this can run out of memory. The operation must not get lost.
    operation.receipt.complete value --failure=failure
    if not operation.internal and active_.contains operation:
      active_.remove operation
      bytes_ -= operation.bytes

  /** Returns what the $convert block makes of the next message. If it throws, then nothing is lost. */
  receive [convert] -> Message?:
    await: terminal_ or not incoming_.is-empty
    if not incoming_.is-empty:
      message/PublishPacket := incoming_.first
      result/Message := convert.call message
      incoming_.remove-first
      incoming-count_--
      incoming-bytes_ -= message.content-size
      stalled_ = false
      if paused: last-progress = Time.monotonic-us
      return result
    if failure_: throw failure_
    return null

  /**
  Remembers that a connection was given up because the application takes no messages.

  Returns whether that already happened since the application last took a message.
  */
  record-stall -> bool:
    result := stalled_
    stalled_ = true
    return result

  begin-attempt:
    if not stopping: status = "connecting"

  record-failure failure/any:
    last-connection-error = failure
    if not stopping: status = "reconnecting"

  set-online:
    online_ = true
    status = "online"

  is-online -> bool: return online_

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
    online_ = false
    failure_ = failure
    status = failure ? "failed" : "closed"
    operation-failure := failure or MqttError "CLIENT_CLOSED"
    active_.do: it.receipt.complete --failure=operation-failure
    active_.clear
    operations_.clear
    packets_.clear
    bytes_ = 0
    lifetime.complete --failure=failure
    // Last, so that this can be called again if there isn't enough memory.
    terminal_ = true

  check-open_:
    if stopping: throw (failure_ or MqttError "CLIENT_CLOSED")
