// Copyright (C) 2026 Toit contributors.
// Use of this source code is governed by a Zero-Clause BSD license that can
// be found in the tests/LICENSE file.

import expect show *
import mqtt.last-will show LastWill
import mqtt.packets show *
import mqtt.properties show Properties
import mqtt.topic-qos show TopicQos
import mqtt.v5-broker show *
import mqtt.wire-v5_ show WireV5
import system
import .support.peer

/**
Tests that the broker recovers when the memory was used up for a while.

Clients connect, publish, and disconnect in the meantime. Whatever happens to them, afterwards
  nothing of them may be left. When this happens depends on the scheduler. So there are
  several rounds.

Not part of the test suite: in the current SDKs, a task that ends while there is no memory can end
  the whole program. That's not a problem of this package.
*/

class Cell:
  next/any
  data/any
  constructor .next .data=null:

ballast/Cell? := null

/** Fills the heap completely. */
fill-memory -> none:
  [4_000, 400, 40].do: | size/int |
    catch: while true: ballast = Cell ballast (ByteArray size)
  catch: while true: ballast = Cell ballast

/** Ignores all exceptions. Contrary to 'catch', that works without any memory. */
ignore-failure [block] -> none:
  try:
    block.call
  finally: | is-exception _ |
    if is-exception: return

/** Calls itself, so that the stack of this task is big enough for everything that follows. */
grow-stack depth/int -> int:
  if depth == 0: return 0
  return 1 + (grow-stack depth - 1)

wire ::= WireV5 --max-packet-size=16_384

connect-packet id/string --will/LastWill?=null -> ByteArray:
  return wire.encode
      ConnectPacket id --clean-session --username=null --password=null --keep-alive=Duration.ZERO
          --last-will=will
          --properties=(Properties.from-map {Properties.SESSION-EXPIRY: 1})

round -> none:
  listener := MemoryListener
  broker := Broker listener
  broker.start
  subscriber := Peer --wire=wire
  listener.add subscriber.client-link
  subscriber.send-bytes (connect-packet "subscriber")
  subscriber.receive
  subscriber.send (SubscribePacket [TopicQos "a", TopicQos "\$share/group/a"] --packet-id=1)
  subscriber.receive
  peers := List 3: | index/int |
    peer := Peer --wire=wire
    peer.send-bytes (connect-packet "peer-$index" --will=(LastWill "a" #[1]))
    peer.send
        PublishPacket "a" (ByteArray 1_000) --qos=(1 + index % 2) --retain --packet-id=1
    peer

  used := (system.process-stats --gc)[system.STATS-INDEX-ALLOCATED-MEMORY]
  set-max-heap-size_ used + 10_000 + (random 60_000)
  peers.do: | peer/Peer | ignore-failure: listener.add peer.client-link
  30.repeat:
    end := Time.monotonic-us + (random 12_000)
    while Time.monotonic-us < end:
      ignore-failure: fill-memory
      ignore-failure: yield
    if it == 15: peers.do: | peer/Peer | ignore-failure: peer.close
    ballast = null
    ignore-failure: sleep --ms=2
  set-max-heap-size_ 0

  peers.do: it.close
  subscriber.close
  expect-null broker.stats["failure"]
  broker.close
  // Hangs if the broker has lost track of a client.
  with-timeout --ms=8_000: broker.wait-closed

main:
  grow-stack 300
  10.repeat: round
