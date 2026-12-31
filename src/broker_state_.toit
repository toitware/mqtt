// Copyright (C) 2026 Toit contributors.
// Use of this source code is governed by an MIT-style license that can be
// found in the LICENSE file.

import uuid show Uuid
import .errors
import .last-will
import .link
import .packets
import .payload-store
import .properties
import .shared-subscriptions_
import .topic-qos
import .topics

/** Explicit limits for an embedded broker. All counts include offline state. */
class BrokerLimits:
  /**
  The number of connected clients.

  In addition, one more connection can wait for its CONNECT packet. So a client whose old
    connection is broken can replace it, even if there are no others left.
  */
  connections/int
  sessions/int
  /**
  The number of subscriptions of each session.

  Independently of that, a single packet can have at most 64 filters. The broker closes the
    connection if there are more.
  */
  subscriptions/int
  filter-bytes/int
  queued-per-session/int
  /**
  The number of messages with QoS 2 for which a client hasn't completed the handshake.

  Clients that use MQTT 5 learn this limit. All others lose their connection if they exceed it. So
    it must be at least as large as the number of messages that such a client has in flight, for
    example the `max-pending` of its session options.
  */
  unreleased-per-session/int
  deliveries/int
  retained/int
  payload-bytes/int
  /**
  The size of the largest packet of a client.

  Clients that use MQTT 5 learn this limit. All others lose their connection if they exceed it, or
    $topic-bytes, and a client that sends the same message again after reconnecting never gets rid
    of it. So these limits must be large enough for the messages of such clients.
  */
  packet-bytes/int
  /** The size of the longest topic or filter. See $packet-bytes. */
  topic-bytes/int
  client-id-bytes/int
  session-expiry/Duration
  handshake-timeout/Duration
  write-timeout/Duration
  /**
  The longest time without any packet of a client.

  If one and a half keep-alive intervals of the client are shorter, then these are the limit.
    Clients that use MQTT 5 learn how often they have to send something. All others need a
    keep-alive that is shorter than this time.
  */
  idle-timeout/Duration
  constructor --.connections=4 --.sessions=8 --.subscriptions=16
      --.filter-bytes=2048 --.queued-per-session=16
      --.unreleased-per-session=64 --.deliveries=64
      --.retained=16 --.payload-bytes=32_768 --.packet-bytes=4096
      --.topic-bytes=256 --.client-id-bytes=128
      --.session-expiry=(Duration --h=1)
      --.handshake-timeout=(Duration --s=5)
      --.write-timeout=(Duration --s=5)
      --.idle-timeout=(Duration --m=10):
    [connections, sessions, subscriptions, filter-bytes, queued-per-session,
      unreleased-per-session,
      deliveries, retained, payload-bytes, packet-bytes, topic-bytes, client-id-bytes].do:
      if it < 1: throw "INVALID_ARGUMENT"
    if queued-per-session > 0xffff: throw "INVALID_ARGUMENT"
    if session-expiry.in-us < 0 or handshake-timeout.in-us <= 0 or write-timeout.in-us <= 0 or idle-timeout.in-us <= 0:
      throw "INVALID_ARGUMENT"

/** A message in the store. All its deliveries share this object. */
class StoredMessage_:
  topic/string
  qos/int
  /** Whether the publisher set the retain flag. */
  retain/bool
  /** The number of bytes in front of the payload that contain the MQTT 5 properties. */
  properties-size/int
  payload-size/int
  /** The time the message is useful after it was published. */
  expiry-us/int?
  /** When the message expires. Set when it is published. */
  expires-at/int? := null
  /** The key of the properties and the payload. Null while there is no reference to them. */
  key/int? := null

  constructor .topic .qos --.retain --.properties-size --.payload-size --.expiry-us:

  /** The number of bytes in the store. */
  size -> int: return properties-size + payload-size

  is-expired now/int -> bool: return expires-at != null and now >= expires-at

class Delivery_:
  message/StoredMessage_
  qos/int
  retain/bool
  /** The MQTT 5 identifiers of the subscriptions that match the message. */
  subscription-ids/List
  /** The complete filter, if the message is for a shared subscription. */
  share/string?
  id/int? := null
  /** Whether the client owns a message with QoS 2. It isn't in the store anymore. */
  is-released/bool := false
  sent-generation/int := -1
  constructor .message .qos --.retain --.subscription-ids --.share=null:

  /** Whether the client doesn't need the message anymore. It must get the ones that it might know. */
  is-expired now/int -> bool: return sent-generation == -1 and message.is-expired now

class Subscription_:
  entry/TopicQos
  /** The MQTT 5 identifier that the client chose for this subscription. */
  id/int?
  /** Whether other sessions also receive messages for it. See $SharedSubscriptions. */
  is-shared/bool
  constructor .entry .id --.is-shared:

  qos -> int: return entry.max-qos

class BrokerSession_:
  id/string
  /** The authenticated username of the client, if it has one. Nobody else can use the session. */
  owner/string?
  /** How long the session survives without a connection. */
  expiry-us/int := 0
  /** The number of unacknowledged messages that the client accepts. */
  receive-maximum/int := 0xffff
  /** The $Subscription_ for each filter. */
  subscriptions/Map := {:}
  deliveries/List := []
  /** The identifiers of messages with QoS 2 that the client might send again. */
  unreleased/Set := {}
  connection/PacketConnection_? := null
  generation/int := 0
  next-id/int := 1
  disconnected-at/int := 0
  /** The last time that the client took or acknowledged a message, or had none in its queue. */
  progress-at/int := 0
  will/StoredMessage_? := null
  will-delay-us/int := 0
  constructor .id --.owner:

  expires-at -> int: return disconnected-at + expiry-us

  /** The time to publish the will of a disconnected session. It never outlives the session. */
  will-at -> int?: return will and disconnected-at + (min will-delay-us expiry-us)

  /** The next message to send, or null if there is none, or the client must first acknowledge others. */
  next-delivery -> Delivery_?:
    in-flight := 0
    deliveries.do: | delivery/Delivery_ |
      if delivery.sent-generation != generation:
        needs-room := delivery.qos > 0 and not delivery.is-released
        return needs-room and in-flight >= receive-maximum ? null : delivery
      if delivery.qos > 0: in-flight++
    return null

/** The result of $BrokerState_.attach. */
class Attachment_:
  session/BrokerSession_
  /** The connection. Any other generation of the session is a different connection. */
  generation/int
  /** Whether the session existed already. */
  resumed/bool
  constructor .session .generation --.resumed:

/**
Owns routing metadata, payload references, and atomic resource admission.

No socket operation runs under this monitor. Storage operations are serialized
  here; the backend must not invoke MQTT methods. A subscriber cannot block a
  publisher by doing network I/O while holding the state lock.

All versions of the protocol share this state, and can exchange messages. A client that
  uses MQTT 3.1.1 simply never sets the MQTT 5 options.
*/
monitor BrokerState_:
  limits_/BrokerLimits
  pool_/PayloadPool_
  /** Null if the broker doesn't support shared subscriptions, which only exist in MQTT 5. */
  shared_/SharedSubscriptions?
  sessions_/Map := {:}
  /** The $StoredMessage_ for each topic that has a retained message. */
  retained_/Map := {:}
  delivery-count_/int := 0
  dropped-wills/int := 0
  dropped-messages/int := 0
  closed_/bool := false
  constructor .limits_ store/PayloadStore .shared_=null:
    pool_ = PayloadPool_ store limits_.payload-bytes

  /**
  Attaches a new connection to the session of the client.

  If the session has another connection, then the generation of that one isn't valid
    anymore. Its writer notices that, and closes it.

  Throws if the session belongs to a different $owner.
  */
  attach request/ConnectPacket connection/PacketConnection_ now/int --owner/string?=null -> Attachment_:
    expire_ now
    id := request.client-id
    if id.size > limits_.client-id-bytes: throw (IdentifierError "too long")
    if id == "":
      while true:
        // Nobody must be able to guess the identifier, and take over the session.
        id = "anonymous-$Uuid.random"
        if not sessions_.contains id: break
    session/BrokerSession_? := sessions_.get id
    if not (session and session.connection):
      connected := 0
      sessions_.do --values: if it.connection: connected++
      if connected >= limits_.connections: throw (CapacityError "connections")
    if session and session.owner != owner: throw (IdentifierError "used by someone else")
    // A session that isn't kept ends with its connection.
    resumed := session != null and not request.clean-session and session.expiry-us > 0
    if session:
      session.generation++
      session.connection = null
      // If this attempt fails, then the session stays disconnected. The old connection
      // doesn't set the time anymore, since the generation has changed.
      session.disconnected-at = now
      drop-unacknowledged_ session
      finish-will_ session now --publish=(not resumed or session.will-delay-us == 0)
      if not resumed:
        discard_ session
        session = null
    created := not session
    if not session:
      if sessions_.size >= limits_.sessions: throw (CapacityError "sessions")
      session = BrokerSession_ id --owner=owner
      sessions_[id] = session
    defer: | is-exception _ |
      if is-exception:
        finish-will_ session now --no-publish
        session.connection = null
        if created: discard_ session
    if request.last-will: store-will_ session request.last-will now
    session.progress-at = now
    session.expiry-us = requested-expiry-us_ request
    session.receive-maximum = 0xffff
    if request.properties:
      session.receive-maximum = request.properties[Properties.RECEIVE-MAXIMUM] or 0xffff
    result := Attachment_ session (++session.generation) --resumed=resumed
    session.connection = connection
    return result

  /** MQTT 3.1.1 clients don't choose a time; their sessions are either kept or not. */
  requested-expiry-us_ request/ConnectPacket -> int:
    if request.properties: return limited-expiry-us_ (request.properties[Properties.SESSION-EXPIRY] or 0)
    return request.clean-session ? 0 : limits_.session-expiry.in-us

  limited-expiry-us_ seconds/int -> int:
    return min limits_.session-expiry.in-us (seconds * 1_000_000)

  /** Changes the expiry of a session. MQTT 5 clients can do that when they disconnect. */
  set-expiry session/BrokerSession_ generation/int seconds/int:
    check-current_ session generation
    if session.expiry-us == 0 and seconds != 0: throw (ProtocolError "session expiry was zero")
    session.expiry-us = limited-expiry-us_ seconds

  detach session/BrokerSession_ generation/int now/int --graceful/bool:
    if session.generation != generation: return
    session.connection = null
    session.disconnected-at = now
    // Otherwise the will is published later; see $expire.
    if graceful or session.will-at == now: finish-will_ session now --publish=(not graceful)
    drop-unacknowledged_ session
    if session.expiry-us == 0: discard_ session

  /** QoS 0 messages do not survive loss of their connection. */
  drop-unacknowledged_ session/BrokerSession_:
    session.deliveries.copy.do: | delivery/Delivery_ |
      if delivery.qos == 0: remove-delivery_ session delivery

  store-will_ session/BrokerSession_ will/LastWill now/int:
    check-topic_ will.topic
    content := content_ will.payload will.properties
    message := new-message_ will.topic will.qos will.payload will.properties --retain=will.retain
        --content=content
    make-room_ 0 --bytes=content.size now
    message.key = pool_.add content 1
    session.will = message
    delay := will.properties ? will.properties[Properties.WILL-DELAY] : null
    session.will-delay-us = (delay or 0) * 1_000_000

  finish-will_ session/BrokerSession_ now/int --publish/bool:
    will := session.will
    if not will: return
    if publish:
      failure := catch: route_ will null now --publisher=session
      if failure:
        if failure is not CapacityError and not is-memory-error_ failure: throw failure
        // A disconnected publisher cannot retry its will. This loss is observable.
        dropped-wills++
    // Last, so that this function can be called again if it is interrupted.
    pool_.release will.key
    session.will = null

  publish packet/PublishPacket now/int:
    publish_ packet now --publisher=null

  publish-from session/BrokerSession_ generation/int packet/PublishPacket now/int:
    check-current_ session generation
    if packet.qos == 2:
      // The message was already published.
      if session.unreleased.contains packet.packet-id: return
      if session.unreleased.size >= limits_.unreleased-per-session:
        throw (CapacityError "unreleased messages")
      // First, since this is the only step that can be undone if there isn't enough memory.
      session.unreleased.add packet.packet-id
    defer: | is-exception _ |
      if is-exception and packet.qos == 2: session.unreleased.remove packet.packet-id
    publish_ packet now --publisher=session

  /** Notes that the client won't send the message again. Returns whether it was known. */
  release-message session/BrokerSession_ generation/int id/int -> bool:
    check-current_ session generation
    session.unreleased.remove id --if-absent=: return false
    return true

  publish_ packet/PublishPacket now/int --publisher/BrokerSession_?:
    check-topic_ packet.topic
    content := content_ packet.payload packet.properties
    message := new-message_ packet.topic packet.qos packet.payload packet.properties
        --retain=packet.retain
        --content=content
    route_ message content now --publisher=publisher

  /** The bytes for the store. The properties are in front of the payload, and use the same budget. */
  static content_ payload/ByteArray properties/Properties? -> ByteArray:
    return properties ? properties.forwarded-bytes + payload : payload

  static new-message_ topic/string qos/int payload/ByteArray properties/Properties? -> StoredMessage_
      --retain/bool --content/ByteArray:
    expiry := properties ? properties[Properties.MESSAGE-EXPIRY] : null
    return StoredMessage_ topic qos --retain=retain
        --payload-size=payload.size
        --properties-size=(content.size - payload.size)
        --expiry-us=(expiry and expiry * 1_000_000)

  /**
  Queues the $message for all subscribers.

  Throws if one of them doesn't have enough room. The publisher can then send it again later. But
    a subscriber doesn't get the message, and the publisher doesn't notice, if the message has
    QoS 0 for this subscriber, or if the subscriber is blocked; see $is-blocked_.

  The $content is null if the message is already in the store.
  */
  route_ message/StoredMessage_ content/ByteArray? now/int --publisher/BrokerSession_?=null:
    if message.expiry-us: message.expires-at = now + message.expiry-us
    recipients := []
    sessions_.do --values: | session/BrokerSession_ |
      delivery := match_ session message --is-publisher=(identical session publisher)
      if not delivery or (delivery.qos == 0 and not session.connection): continue.do
      if not has-room_ session delivery.qos now --others=recipients.size:
        if delivery.qos > 0 and not is-blocked_ session now: throw (CapacityError "queued deliveries")
        dropped-messages++
        continue.do
      recipients.add [session, delivery]
    if shared_:
      dropped-messages += shared_.add-recipients message recipients
          --is-blocked=: is-blocked_ it now
          --has-room=: | session/BrokerSession_ qos/int |
            // The session might already receive this message for another subscription.
            added := 0
            recipients.do: if identical it[0] session: added++
            has-room_ session qos now --others=recipients.size --added=added
    old/StoredMessage_? := message.retain ? (retained_.get message.topic) : null
    keep := message.retain and message.payload-size > 0
    if keep and not old and retained_.size >= limits_.retained: throw (CapacityError "retained topics")
    // Now that nothing else can reject the message, it may replace others.
    may-drop := message.qos > 0 or message.retain
    // The old retained message goes away at the end. For a moment the store has both.
    replaced := old and (pool_.references old.key) == 1 ? old.size : 0
    bytes := content and (keep or not recipients.is-empty) ? content.size - replaced : 0
    if not make-room_ recipients.size --bytes=bytes --drop=may-drop now:
      if may-drop: throw (CapacityError "stored payload bytes")
      dropped-messages += recipients.size
      return
    // All recipients have room. From here on, only the memory can run out.
    if keep or not recipients.is-empty:
      // This function has its own reference, which it releases at the end.
      if content: message.key = pool_.add content 1 --replaced=replaced
      else: pool_.retain message.key
      defer: pool_.release message.key
      recipients.do: | entry/List |
        add-delivery_ entry[0] entry[1]
      if keep: with-reference_ message: retained_[message.topic] = message
    if old:
      if keep: pool_.release old.key
      else: remove-retained_ old

  remove-retained_ message/StoredMessage_ -> none:
    // This can run out of memory after the entry is gone.
    failure := retry-out-of-memory_: retained_.remove message.topic
    if failure and (retained_.contains message.topic): throw failure
    pool_.release message.key

  /** Returns the delivery for a $session, or null if it has no subscription for the $message. */
  static match_ session/BrokerSession_ message/StoredMessage_ --is-publisher/bool -> Delivery_?:
    qos := -1
    retain := false
    ids := []
    session.subscriptions.do --values: | subscription/Subscription_ |
      if subscription.is-shared: continue.do
      if not matches subscription.entry.topic message.topic: continue.do
      if is-publisher and subscription.entry.no-local: continue.do
      qos = max qos (min message.qos subscription.qos)
      if subscription.entry.retain-as-published: retain = message.retain
      if subscription.id: ids.add subscription.id
    return qos < 0 ? null : Delivery_ message qos --retain=retain --subscription-ids=ids

  add-delivery_ session/BrokerSession_ delivery/Delivery_:
    if delivery.qos > 0: delivery.id = allocate-id_ session
    if session.deliveries.is-empty: session.progress-at = Time.monotonic-us
    with-reference_ delivery.message: session.deliveries.add delivery
    delivery-count_++

  /**
  Calls the $block, which stores the $message somewhere, and counts that as a reference.

  Counts first. If there isn't enough memory, then nothing may refer to a payload that is
    already gone.
  */
  with-reference_ message/StoredMessage_ [block] -> none:
    pool_.retain message.key
    try:
      block.call
    finally: | is-exception _ |
      if is-exception: pool_.release message.key

  subscribe session/BrokerSession_ generation/int packet/SubscribePacket now/int -> List:
    check-current_ session generation
    id := packet.properties ? packet.properties[Properties.SUBSCRIPTION-ID] : null
    return packet.topics.map: | entry/TopicQos |
      is-shared := shared_ and packet.properties != null and shared_.is-shared entry.topic
      subscription := Subscription_ entry id --is-shared=(is-shared == true)
      failure := catch: subscribe_ session subscription now
      if failure and failure is not CapacityError: throw failure
      failure ? SubAckPacket.FAILED-SUBSCRIPTION-QOS : subscription.qos

  subscribe_ session/BrokerSession_ subscription/Subscription_ now/int:
    filter := subscription.entry.topic
    check-topic_ filter
    is-new := not session.subscriptions.contains filter
    if is-new:
      if session.subscriptions.size >= limits_.subscriptions: throw (CapacityError "subscriptions")
      size := filter.size
      session.subscriptions.do --keys: size += it.size
      if size > limits_.filter-bytes: throw (CapacityError "subscription bytes")
    handling := subscription.entry.retain-handling
    retained := []
    if not subscription.is-shared and (handling == 0 or (handling == 1 and is-new)):
      retained = retained_.values.filter: | message/StoredMessage_ |
        (matches filter message.topic) and not message.is-expired now
    if session.deliveries.size + retained.size > limits_.queued-per-session or not make-room_ retained.size now:
      throw (CapacityError "queued deliveries")
    ids := subscription.id ? [subscription.id] : []
    retained.do: | message/StoredMessage_ |
      add-delivery_ session
          Delivery_ message (min subscription.qos message.qos) --retain --subscription-ids=ids
    session.subscriptions[filter] = subscription
    if subscription.is-shared:
      defer: | is-exception _ |
        if is-exception: session.subscriptions.remove filter
      shared_.add session filter
    else if shared_:
      // The client might have used MQTT 5 before.
      shared_.remove session filter

  /** Returns the reason codes for MQTT 5 clients. */
  unsubscribe session/BrokerSession_ generation/int packet/UnsubscribePacket -> List:
    check-current_ session generation
    return packet.topics.map: | filter/string |
      existed := session.subscriptions.contains filter
      failure := retry-out-of-memory_:
        // First, since the group must not contain a session without the subscription.
        if shared_: shared_.remove session filter
        session.subscriptions.remove filter
      if failure: throw failure
      existed ? 0 : 0x11  // "No subscription existed".

  /**
  Waits for the next message for the client.

  Returns the $Delivery_ and its packet, or null if the connection isn't the current one of the
    session anymore.
  */
  next session/BrokerSession_ generation/int -> List?:
    while true:
      await: not is-current_ session generation or session.next-delivery != null
      if not is-current_ session generation: return null
      delivery := session.next-delivery
      message := delivery.message
      now := Time.monotonic-us
      if delivery.is-expired now:
        remove-delivery_ session delivery
        continue
      duplicate := delivery.sent-generation != -1 and delivery.qos > 0
      delivery.sent-generation = generation
      if delivery.is-released: return [delivery, PubRelPacket --packet-id=delivery.id]
      content := pool_.get message.key
      properties := session.connection.wire.message-properties content[..message.properties-size]
          --expiry-us=(message.expires-at and (max 0 (message.expires-at - now)))
          --subscription-ids=delivery.subscription-ids
      packet := PublishPacket message.topic content[message.properties-size..]
          --qos=delivery.qos
          --retain=delivery.retain
          --packet-id=delivery.id
          --duplicate=duplicate
          --properties=properties
      return [delivery, packet]

  /** Releases a message that doesn't need an acknowledgment, or that the client can't $accept. */
  sent session/BrokerSession_ generation/int delivery/Delivery_ --accept/bool:
    if session.generation != generation: return
    session.progress-at = Time.monotonic-us
    if not accept: dropped-messages++
    if (delivery.qos == 0 or not accept) and session.deliveries.contains delivery:
      remove-delivery_ session delivery

  /** Handles an acknowledgment. Returns the answer, or null if there is none. */
  ack session/BrokerSession_ generation/int packet/PublishResponsePacket -> Packet?:
    check-current_ session generation
    id := packet.packet-id
    delivery/Delivery_? := null
    session.deliveries.do: if it.id == id and it.sent-generation == generation: delivery = it
    if delivery: session.progress-at = Time.monotonic-us
    if packet is PubRecPacket:
      // The client waits for an answer, even if it's for a message that we don't know.
      if not delivery or delivery.qos != 2:
        return PubRelPacket --packet-id=id --reason-code=PublishResponsePacket.UNKNOWN-ID
      if packet.reason-code < 0x80:
        if not delivery.is-released:
          delivery.is-released = true
          pool_.release delivery.message.key
        return PubRelPacket --packet-id=id
    else if delivery and (packet is PubCompPacket) != delivery.is-released:
      throw (ProtocolError "unexpected acknowledgment")
    else if delivery and delivery.qos == 2 and packet is PubAckPacket:
      throw (ProtocolError "PUBACK for a message with QoS 2")
    if delivery: remove-delivery_ session delivery
    return null

  is-current_ session/BrokerSession_ generation/int -> bool:
    return session.generation == generation and session.connection != null

  check-current_ session/BrokerSession_ generation/int:
    if not is-current_ session generation: throw (ConnectionError "REPLACED_CONNECTION" null)

  check-topic_ topic/string:
    if topic.size > limits_.topic-bytes: throw (CapacityError "topic bytes")

  /**
  Whether the $session can take a message, if the same message is also for $others sessions.

  The $added messages are already for this session, but not in its queue yet.
  Doesn't drop anything, but takes into account what $make-room_ can drop.
  */
  has-room_ session/BrokerSession_ qos/int now/int --others/int --added/int=0 -> bool:
    if session.deliveries.size + added >= limits_.queued-per-session: return false
    count := others + 1
    return (is-room_ count 0) or (qos > 0 and (can-make-room_ count 0 now))

  /**
  Whether nobody knows when the client of the $session will take its messages.

  It is either offline, or has deliveries but hasn't acknowledged anything for some time. A
    publisher can't wait for such a client. Otherwise one client could stop all others.
  */
  is-blocked_ session/BrokerSession_ now/int -> bool:
    if not session.connection: return true
    // A client without deliveries has nothing to acknowledge.
    if session.deliveries.is-empty: return false
    return now - session.progress-at >= limits_.write-timeout.in-us

  /**
  Makes room for $count more messages in queues, and $bytes more in the store.

  If $drop is true, then drops messages for blocked sessions if that's necessary, and if it helps.
  Returns whether there is enough room.
  */
  make-room_ count/int --bytes/int=0 --drop/bool=true now/int -> bool:
    if is-room_ count bytes: return true
    if not drop or not can-make-room_ count bytes now: return false
    while not is-room_ count bytes:
      if not drop-blocked_ now: return false
    return true

  is-room_ count/int bytes/int -> bool:
    return delivery-count_ + count <= limits_.deliveries and pool_.bytes + bytes <= limits_.payload-bytes

  /**
  Whether there would be enough room without the messages that $drop-blocked_ can drop.

  Otherwise a message that is rejected anyway would cost other clients theirs.
  */
  can-make-room_ count/int bytes/int now/int -> bool:
    count -= limits_.deliveries - delivery-count_
    bytes -= limits_.payload-bytes - pool_.bytes
    // A payload is only gone when nobody needs it anymore.
    dropped := bytes > 0 ? {:} : null
    sessions_.do --values: | session/BrokerSession_ |
      if not is-blocked_ session now: continue.do
      for i := session.deliveries.size - 1; i >= 0; i--:
        delivery/Delivery_ := session.deliveries[i]
        if delivery.sent-generation != -1: break
        count--
        if dropped:
          message := delivery.message
          references := (dropped.get message.key --if-absent=: 0) + 1
          dropped[message.key] = references
          if references == (pool_.references message.key): bytes -= message.size
        if count <= 0 and bytes <= 0: return true
    return false

  /**
  Drops the newest message of the blocked session that has the most messages.

  Returns false if there is no such session. Never drops messages that the client might know.
  */
  drop-blocked_ now/int -> bool:
    victim/BrokerSession_? := null
    sessions_.do --values: | session/BrokerSession_ |
      if session.deliveries.is-empty or not is-blocked_ session now: continue.do
      if session.deliveries.last.sent-generation != -1: continue.do
      if not victim or session.deliveries.size > victim.deliveries.size: victim = session
    if not victim: return false
    remove-delivery_ victim victim.deliveries.last
    dropped-messages++
    return true

  allocate-id_ session/BrokerSession_ -> int:
    0xffff.repeat:
      id := session.next-id
      session.next-id = id == 0xffff ? 1 : id + 1
      if not (session.deliveries.any: it.id == id): return id
    throw (CapacityError "packet identifiers")

  remove-delivery_ session/BrokerSession_ delivery/Delivery_:
    // First, so that the session never has a delivery without a payload.
    session.deliveries.remove delivery
    delivery-count_--
    if not delivery.is-released: pool_.release delivery.message.key

  discard_ session/BrokerSession_:
    // If there isn't enough memory for the rest, then $expire_ or the next connection finish it.
    session.expiry-us = 0
    if shared_: session.subscriptions.do --keys: shared_.remove session it
    session.deliveries.copy.do: | delivery/Delivery_ |
      // The session must go away, even if there isn't enough memory to save its messages.
      if shared_ and delivery.share: catch: reassign_ delivery
      remove-delivery_ session delivery
    sessions_.remove session.id

  /** Gives a shared message to another session, if there is one. */
  reassign_ delivery/Delivery_ -> none:
    heir := shared_.reassign delivery --has-room=: | session/BrokerSession_ _ |
      session.deliveries.size < limits_.queued-per-session
    if not heir: return
    add-delivery_ heir[0] heir[1]

  expire_ now/int:
    sessions_.values.do: | session/BrokerSession_ |
      if session.connection: continue.do
      is-expired := now >= session.expires-at
      if is-expired or (session.will and now >= session.will-at): finish-will_ session now --publish
      if is-expired: discard_ session
    sessions_.do --values: | session/BrokerSession_ |
      if not (session.deliveries.any: it.is-expired now): continue.do
      (session.deliveries.filter: it.is-expired now).do: remove-delivery_ session it
    retained_.values.do: | message/StoredMessage_ |
      if message.is-expired now: remove-retained_ message

  /** Ends expired sessions, removes expired retained messages, and publishes delayed wills. */
  expire now/int:
    expire_ now

  /** Waits until there is something to do for $expire. Returns false if the broker was closed. */
  wait-expired -> bool:
    while not closed_:
      time := next-expiry_
      if time and time <= Time.monotonic-us: return true
      if time: try-await --deadline=time: closed_ or next-expiry_ != time
      else: await: closed_ or next-expiry_ != null
    return false

  /** The next time that $expire has something to do. */
  next-expiry_ -> int?:
    result/int? := null
    consider := : | time/int? | if time and (not result or time < result): result = time
    sessions_.do --values: | session/BrokerSession_ |
      if not session.connection:
        consider.call session.expires-at
        consider.call session.will-at
      session.deliveries.do: | delivery/Delivery_ |
        if delivery.sent-generation == -1: consider.call delivery.message.expires-at
    retained_.do --values: | message/StoredMessage_ | consider.call message.expires-at
    return result

  stats -> Map:
    return {"sessions": sessions_.size, "deliveries": delivery-count_, "retained": retained_.size,
      "payload-bytes": pool_.bytes, "dropped-wills": dropped-wills,
      "dropped-messages": dropped-messages}

  close:
    closed_ = true
    sessions_.do --values:
      it.connection = null
    sessions_.clear
    retained_.clear
    delivery-count_ = 0
    pool_.close
