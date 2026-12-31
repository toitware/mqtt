// Copyright (C) 2026 Toit contributors.
// Use of this source code is governed by a Zero-Clause BSD license that can
// be found in the tests/LICENSE file.

import expect show *
import log
import mqtt.full-client as mqtt
import mqtt.transport as mqtt

/**
Tests that the task that sends the pings doesn't end the program if there isn't
  enough memory for a message of the system. Then even 'yield' throws.
*/

class FakeTransport implements mqtt.Transport:
  write data/ByteArray -> int: throw "UNEXPECTED"
  read -> ByteArray?: throw "UNEXPECTED"
  close -> none:
  supports-reconnect -> bool: return false
  reconnect -> none: throw "UNEXPECTED"
  disconnect -> none:
  is-closed -> bool: return false

/** A checker that never has enough memory. */
class FailingChecker extends mqtt.ActivityChecker_:
  count /int := 0

  constructor connection/mqtt.Connection_:
    super connection --keep-alive=(Duration --s=1)

  check -> Duration:
    grow-stack (count++ == 0 ? 300 : 0)
    throw "OUT_OF_MEMORY"

class Cell:
  next /any
  data /any
  constructor .next .data=null:

ballast /Cell? := null

/** Fills the heap completely. */
fill-memory -> none:
  [10_000, 1_000, 100].do: | size/int |
    catch: while true: ballast = Cell ballast (ByteArray size)
  catch: while true: ballast = Cell ballast

/** Calls itself, so that the stack is big enough for everything that follows. */
grow-stack depth/int -> int:
  if depth == 0: return 0
  return 1 + (grow-stack depth - 1)

main:
  set-max-heap-size_ 200_000
  grow-stack 300
  transport := mqtt.ActivityMonitoringTransport_.private_ FakeTransport
  connection := mqtt.Connection_ transport --keep-alive=null --logger=log.default
  checker := FailingChecker connection
  checker-task := task --background:: checker.run
  while checker.count == 0: yield

  // Nobody handles this message. It only matters that it can't be received.
  process-send_ Process.current.id 77 (List 40: List 50: "text $it")
  fill-memory
  50.repeat: catch: yield
  ballast = null

  count := checker.count
  while checker.count < count + 5: yield
  checker-task.cancel
