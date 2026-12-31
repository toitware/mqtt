// Copyright (C) 2026 Toit contributors.
// Use of this source code is governed by an MIT-style license that can be
// found in the LICENSE file.

import .errors

/** A bounded exponential delay policy with optional unlimited attempts. */
class RetryPolicy:
  attempts/int
  initial-delay/Duration
  maximum-delay/Duration
  stable-after/Duration

  /**
  Constructs a policy.

  The client gives up after $attempts retries without success, so after one more connection attempt
    than that. If it is -1, then the client never gives up.
  The client waits $initial-delay before the first retry, and then twice as long each time, but at
    most $maximum-delay.
  Starts from the beginning, with the number of attempts and with the delay, if a connection lasted
    at least $stable-after.
  Only failures of the connection are retried. Others, like a wrong password, end the client.
  */
  constructor --.attempts=-1
      --.initial-delay=(Duration --s=1)
      --.maximum-delay=(Duration --s=30)
      --.stable-after=(Duration --s=30):
    if attempts < -1 or initial-delay.in-us < 0 or maximum-delay < initial-delay or stable-after.in-us < 0:
      throw "INVALID_ARGUMENT"

  /** Returns the next delay, or null if this failure is terminal. */
  delay failure/any attempt/int -> Duration?:
    if failure is not ConnectionError: return null
    if attempts >= 0 and attempt >= attempts: return null
    // Doubles step by step, since a single multiplication could overflow.
    delay := initial-delay.in-us
    (min attempt 63).repeat:
      if delay > maximum-delay.in-us / 2: return maximum-delay
      // The client may try again immediately, but not again and again.
      delay = max 1_000 delay * 2
    return Duration --us=(min maximum-delay.in-us delay)

/**
Tracks keepalive using timestamps; it performs no I/O and owns no task.

A ping is due if nothing was written for the interval, so that the broker knows
  that we are still here, but also if nothing was received, so that we know that
  the broker is.
*/
class KeepAlive_:
  interval_/int
  last-write_/int := ?
  last-read_/int := ?
  ping-deadline_/int? := null

  constructor duration/Duration now/int:
    interval_ = duration.in-us
    last-write_ = now
    last-read_ = now

  /**
  The time of the next ping.

  If the broker hasn't answered the last ping yet, then there is no need for another one because
    nothing was read. But it still needs to know that we are here.
  */
  next-ping_ -> int:
    return (ping-deadline_ ? last-write_ : (min last-write_ last-read_)) + interval_

  /** The next time to check this object. If $paused, then including $is-stalled. */
  next-deadline --paused/bool=false -> int?:
    if interval_ == 0: return null
    result := ping-deadline_ ? (min ping-deadline_ next-ping_) : next-ping_
    return paused ? (min result (last-read_ + interval_)) : result

  /** Whether nothing was read for the whole interval. */
  is-stalled now/int -> bool:
    return interval_ != 0 and now >= last-read_ + interval_

  ping-expired now/int -> bool:
    return ping-deadline_ != null and now >= ping-deadline_

  ping-due now/int -> bool:
    return interval_ != 0 and now >= next-ping_

  wrote now/int --ping/bool=false:
    last-write_ = now
    if ping and not ping-deadline_: ping-deadline_ = now + interval_

  /**
  Notes that a packet was read at the given time.

  Every packet shows that the broker is there. The answer to a ping can be behind many
    messages, if the application needs time for them.
  */
  read time/int:
    last-read_ = time
    if ping-deadline_: ping-deadline_ = max ping-deadline_ (time + interval_)

  received-pong:
    ping-deadline_ = null
