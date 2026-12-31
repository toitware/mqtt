// Copyright (C) 2026 Toit contributors.
// Use of this source code is governed by a Zero-Clause BSD license that can
// be found in the tests/LICENSE file.

import expect show *
import mqtt.errors show retry-out-of-memory_

/**
Tests that $retry-out-of-memory_ doesn't throw if there isn't enough memory for a message
  of the system. Then sleeping fails, and even 'yield' throws.
*/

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

/** Nobody waits forever. */
gives-up:
  start := Time.monotonic-us
  failure := retry-out-of-memory_: throw "OUT_OF_MEMORY"
  expect-equals "OUT_OF_MEMORY" failure
  expect (4_900_000 <= Time.monotonic-us - start <= 10_000_000)
  // Other exceptions aren't repeated.
  calls := 0
  failure = retry-out-of-memory_:
    calls++
    throw "OTHER"
  expect-equals "OTHER" failure
  expect-equals 1 calls

main:
  gives-up
  set-max-heap-size_ 200_000
  grow-stack 300
  retry-out-of-memory_: null

  // Nobody handles this message. It only matters that it can't be received.
  process-send_ Process.current.id 77 (List 40: List 50: "text $it")
  fill-memory
  calls := 0
  failure := retry-out-of-memory_:
    if calls++ == 5: ballast = null
    if ballast: throw "OUT_OF_MEMORY"
  expect-null failure
  expect-equals 6 calls
