// Copyright (C) 2026 Toit contributors.
// Use of this source code is governed by a Zero-Clause BSD license that can
// be found in the tests/LICENSE file.

import expect show *
import log
import monitor
import mqtt
import mqtt.packets as mqtt
import mqtt.transport as mqtt

/**
Tests that a task can subscribe to a topic while another task is still
  unsubscribing from it.
*/

LOGGER ::= log.default.with-level log.ERROR-LEVEL

main:
  with-timeout --ms=10_000: test

test:
  transport := SlowTransport
  received := monitor.Channel 5
  client := mqtt.Client --transport=transport --logger=LOGGER
      --routes={"topic": :: received.send "old callback"}
  client.start --client-id="client"
      --background
      --catch-all-callback=(:: received.send "no callback")

  unsubscribed := monitor.Latch
  task::
    client.unsubscribe "topic"
    unsubscribed.set true
  // The unsubscribe packet waits for space in the send buffer.
  transport.unsubscribing.get
  task::
    sleep --ms=20
    transport.can-unsubscribe.set true
  client.subscribe "topic":: received.send "new callback"
  unsubscribed.get

  // The broker has a subscription, as the subscribe packet was last.
  transport.add-response
      mqtt.PublishPacket "topic" "message".to-byte-array --qos=0 --retain=false --packet-id=null
  expect-equals "new callback" received.receive
  client.close --force

/** A transport to a broker that is slow to receive the unsubscribe packet. */
class SlowTransport implements mqtt.Transport:
  static UNSUBSCRIBE-TYPE_ ::= 10

  unsubscribing ::= monitor.Latch
  can-unsubscribe ::= monitor.Latch
  signal_ ::= monitor.Signal
  responses_ ::= Deque
  is-closed_/bool := false

  constructor:
    add-response (mqtt.ConnAckPacket --session-present=true --return-code=0)

  add-response packet/mqtt.Packet -> none:
    responses_.add packet.serialize
    signal_.raise

  write bytes/ByteArray -> int:
    if bytes[0] >> 4 == UNSUBSCRIBE-TYPE_:
      unsubscribing.set true
      can-unsubscribe.get
    return bytes.size

  read -> ByteArray?:
    signal_.wait: is-closed_ or not responses_.is-empty
    return is-closed_ ? null : responses_.remove-first

  close -> none:
    is-closed_ = true
    signal_.raise

  is-closed -> bool: return is-closed_
  supports-reconnect -> bool: return false
  reconnect -> none: unreachable
  disconnect -> none: unreachable
