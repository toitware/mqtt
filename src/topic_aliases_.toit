// Copyright (C) 2026 Toit contributors.
// Use of this source code is governed by an MIT-style license that can be
// found in the LICENSE file.

import .errors
import .packets
import .properties
import .reason

/**
The topic aliases of one MQTT 5 connection.

A sender can replace a topic with a number, once it has sent both of them together. Each
  direction has its own numbers.
*/
class TopicAliases:
  /** The number of aliases that the peer may use. */
  max-incoming/int
  /**
  The longest topic that is completely remembered for the peer.

  Longer ones are cut, but are still longer than this limit. So the receiver rejects each message
    with such a topic, as it would without aliases. If this class threw, then the peer would lose
    its connection, and would send the same message on the next one.
  */
  max-topic-size/int
  /** The number of aliases that the peer accepts. */
  max-outgoing/int := 0

  /** Topics by alias. */
  incoming_/Map ::= {:}
  /** Aliases by topic. */
  outgoing_/Map ::= {:}

  constructor --.max-incoming --.max-topic-size:

  /** Returns a received $packet with its real topic, and without the alias. */
  resolve packet/PublishPacket -> PublishPacket:
    alias := packet.properties[Properties.TOPIC-ALIAS]
    if not alias: return packet
    if not 1 <= alias <= max-incoming: throw (ViolationError ReasonCode.TOPIC-ALIAS-INVALID "topic alias")
    topic := packet.topic
    if topic == "":
      topic = incoming_.get alias --if-absent=: throw (ProtocolError "unknown topic alias")
    else:
      // The longest rune has four bytes.
      incoming_[alias] = topic.size <= max-topic-size + 4
          ? topic
          : topic.copy 0 (max-topic-size + 4) --force-valid
    return packet.with topic (packet.properties.with {Properties.TOPIC-ALIAS: null})

  /**
  Returns the $packet with an alias, or null if there isn't one for its topic.

  Call $remember once the packet is encoded.
  */
  shorten packet/PublishPacket -> PublishPacket?:
    // The alias itself needs three bytes.
    if packet.topic.size <= 3: return null
    alias := outgoing_.get packet.topic
    topic := ""
    if not alias:
      // The first topics keep their aliases. Replacing them would only help if few topics
      // are in use at the same time.
      if outgoing_.size >= max-outgoing: return null
      alias = outgoing_.size + 1
      topic = packet.topic
    return packet.with topic ((packet.properties or Properties).with {Properties.TOPIC-ALIAS: alias})

  /** Notes that the peer knows the alias of a packet returned by $shorten. */
  remember packet/PublishPacket -> none:
    if packet.topic != "": outgoing_[packet.topic] = packet.properties[Properties.TOPIC-ALIAS]
