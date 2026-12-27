// Copyright (C) 2026 Toit contributors.
// Use of this source code is governed by an MIT-style license that can be
// found in the LICENSE file.

import .broker-state_
import .errors
import .topics

/** The sessions that share the messages for one filter. */
class Share_:
  /** The filter for topics, without the name of the group. */
  filter/string
  sessions/List := []
  /** The index of the session that is asked first for the next message. */
  next_/int := 0
  constructor .filter:

  /** Calls the $block with each session, and starts with a different one each time. */
  do [block] -> none:
    if sessions.is-empty: return
    start := next_ % sessions.size
    next_ = start + 1
    sessions.size.repeat: block.call sessions[(start + it) % sessions.size]

/**
The shared subscriptions of an MQTT 5 broker.

All clients that subscribe to `$share/<group>/<filter>` together receive each message once.

Used and protected by $BrokerState_.
*/
class SharedSubscriptions:
  static PREFIX_ ::= "\$share/"

  /** The $Share_ for each complete filter, including the prefix and the group. */
  shares_/Map ::= {:}

  is-shared filter/string -> bool: return filter.starts-with PREFIX_

  /** Checks the name of the group. The complete $filter must be valid already. */
  static validate filter/string -> none:
    if not filter.starts-with PREFIX_: return
    group-end := filter.index-of "/" PREFIX_.size
    if group-end <= PREFIX_.size or group-end == filter.size - 1: throw "INVALID_ARGUMENT"
    group := filter[PREFIX_.size..group-end]
    if group.contains "+" or group.contains "#": throw "INVALID_ARGUMENT"

  add session/BrokerSession_ filter/string -> none:
    share := shares_.get filter --init=:
      Share_ filter[(filter.index-of "/" PREFIX_.size) + 1..]
    if not share.sessions.contains session: share.sessions.add session

  remove session/BrokerSession_ filter/string -> none:
    share/Share_? := shares_.get filter
    if not share: return
    share.sessions.remove session
    if share.sessions.is-empty: shares_.remove filter

  /**
  Chooses one session of each matching group for the $message.

  Adds a list with the session and its delivery to the $recipients.
  The $has-room block returns whether a session can take one more message with the given QoS.
  If no session of a group has room, then throws if the message has QoS 1 or 2, unless
    $is-blocked returns true for all of these sessions. Otherwise the group doesn't get the message.
    Returns the number of these groups.
  */
  add-recipients message/StoredMessage_ recipients/List [--has-room] [--is-blocked] -> int:
    dropped := 0
    shares_.do: | filter/string share/Share_ |
      if matches share.filter message.topic:
        recipient := choose_ filter share message has-room --if-full=: | qos/int |
          if qos > 0 and not (share.sessions.every: is-blocked.call it): throw (CapacityError "queued deliveries")
          dropped++
          null
        if recipient: recipients.add recipient
    return dropped

  /**
  Finds another session for a shared message whose session ended before it was acknowledged.

  Returns a list with the session and its new delivery, or null.
  */
  reassign delivery/Delivery_ [--has-room] -> List?:
    share/Share_? := shares_.get delivery.share
    if not share: return null
    // Another client must not get a message with QoS 2 that this one might have received.
    if delivery.qos == 2 and delivery.sent-generation != -1: return null
    return choose_ delivery.share share delivery.message has-room --if-full=: null

  /** Calls $if-full with the highest QoS if there are only sessions without room. */
  static choose_ filter/string share/Share_ message/StoredMessage_ [has-room] [--if-full] -> List?:
    offline/List? := null
    full-qos := -1
    share.do: | session/BrokerSession_ |
      subscription/Subscription_ := session.subscriptions[filter]
      qos := min message.qos subscription.qos
      if qos == 0 and not session.connection: continue.do
      if not has-room.call session qos:
        full-qos = max full-qos qos
        continue.do
      recipient := [
        session,
        Delivery_ message qos
            --retain=(subscription.entry.retain-as-published and message.retain)
            --subscription-ids=(subscription.id ? [subscription.id] : [])
            --share=filter,
      ]
      // Prefer sessions that can handle the message now.
      if session.connection: return recipient
      if not offline: offline = recipient
    if offline or full-qos < 0: return offline
    return if-full.call full-qos
