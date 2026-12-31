// Copyright (C) 2026 Toit contributors.
// Use of this source code is governed by a Zero-Clause BSD license that can
// be found in the tests/LICENSE file.

import expect show *
import monitor
import mqtt.completion_ show *
import mqtt.errors show *
import mqtt.retry show *

main:
  // One terminal failure is visible to every observer, including late observers.
  receipt := Completion_
  failure := ConnectionError "READ_FAILED" "reset"
  receipt.complete --failure=failure
  3.repeat:
    expect-identical failure (catch: receipt.wait)
  receipt.complete "too late"
  expect-identical failure (catch: receipt.wait)

  // Completion wakes existing observers, not just observers arriving later.
  live := Completion_
  done := monitor.Semaphore
  3.repeat:
    task::
      expect-equals 7 live.wait
      done.up
  yield
  live.complete 7
  3.repeat: done.down

  // A waiter's deadline does not cancel the underlying operation.
  pending := Completion_
  expect-not-null (catch: with-timeout --ms=1: pending.wait)
  expect-not pending.is-complete
  pending.complete 42
  expect-equals 42 pending.wait

  // Timing tests advance timestamps, not wall-clock sleeps.
  keepalive := KeepAlive_ (Duration --s=1) 0
  expect-not (keepalive.ping-due 999_999)
  expect (keepalive.ping-due 1_000_000)
  keepalive.wrote 1_000_000 --ping
  expect-not (keepalive.ping-due 1_500_000)
  expect (keepalive.ping-expired 2_000_000)
  keepalive.received-pong
  expect-not (keepalive.ping-expired 2_000_000)

  // Our own packets don't tell whether the broker is still there.
  silent := KeepAlive_ (Duration --s=1) 0
  silent.wrote 900_000
  expect-equals 1_000_000 silent.next-deadline
  expect (silent.ping-due 1_000_000)
  // Packets of the broker don't tell it that we are still here.
  silent.read 900_000
  expect-equals 1_900_000 silent.next-deadline
  silent.read 1_800_000
  expect-equals 1_900_000 silent.next-deadline
  expect (silent.ping-due 1_900_000)

  expect-null (KeepAlive_ Duration.ZERO 0).next-deadline
  expect-null ((KeepAlive_ Duration.ZERO 0).next-deadline --paused)
  expect-not ((KeepAlive_ Duration.ZERO 0).is-stalled 9_000_000)

  // The answer to a ping can be behind other packets, which also show that the broker is there.
  busy := KeepAlive_ (Duration --s=1) 0
  busy.wrote 1_000_000 --ping
  busy.read 1_800_000
  expect-not (busy.ping-expired 2_000_000)
  // The broker doesn't have to know that its answer is delayed. It needs another ping.
  expect-equals 2_000_000 busy.next-deadline
  expect (busy.ping-due 2_000_000)
  busy.wrote 2_000_000 --ping
  expect-equals 2_800_000 busy.next-deadline
  expect (busy.ping-expired 2_800_000)

  // A paused reader is stalled an interval after the last packet, whatever is written.
  paused := KeepAlive_ (Duration --s=1) 0
  paused.read 500_000
  paused.wrote 1_400_000
  expect-equals 1_500_000 (paused.next-deadline --paused)
  expect-not (paused.is-stalled 1_499_999)
  expect (paused.is-stalled 1_500_000)

  retry := RetryPolicy --attempts=3
  expect-equals (Duration --s=1) (retry.delay failure 0)
  expect-equals (Duration --s=4) (retry.delay failure 2)
  expect-null (retry.delay failure 3)
  // Delays don't overflow.
  slow := RetryPolicy --initial-delay=(Duration --h=3) --maximum-delay=(Duration --h=200_000)
  expect-equals (Duration --h=6) (slow.delay failure 1)
  [30, 63, 1000].do: expect-equals (Duration --h=200_000) (slow.delay failure it)
  // Trying again immediately is possible, but only once.
  eager := RetryPolicy --initial-delay=Duration.ZERO
  expect-equals [0, 1, 2, 4] (List 4: (eager.delay failure it).in-ms)
  expect-equals (Duration --s=30) (eager.delay failure 1000)
  never := RetryPolicy --initial-delay=Duration.ZERO --maximum-delay=Duration.ZERO
  expect-equals Duration.ZERO (never.delay failure 1000)
  expect-null (retry.delay (ProtocolError "bad flags") 0)
