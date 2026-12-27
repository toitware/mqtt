// Copyright (C) 2026 Toit contributors.
// Use of this source code is governed by an MIT-style license that can be
// found in the LICENSE file.

/**
An operation's persistent result, observable by any number of tasks.

A timeout or cancellation while waiting does not cancel delivery. MQTT may already
  have delivered a message even when its acknowledgement has not arrived.
*/
interface Receipt:
  /**
  Waits for completion, returning the result or throwing its failure.

  Also throws while the application takes no messages from the full inbox of the client. The
    kind of that error is CONSUMER_STALLED. It isn't the result: the operation stays pending,
    and this method can be called again. See the `receive` method of the client.
  */
  wait -> any
  is-complete -> bool

/** The owner's writable end of a receipt. */
monitor Completion_ implements Receipt:
  done_/bool := false
  value_/any := null
  failure_/any := null
  interruption_/any := null

  /** See $Receipt.wait. */
  wait -> any:
    await: done_ or interruption_
    if not done_: throw interruption_
    if failure_: throw failure_
    return value_

  /**
  Lets all calls to $wait throw the $error, now and later, but doesn't complete the operation.

  Ends that if the $error is null.
  */
  interrupt error/any -> none:
    interruption_ = error

  /** Whether this operation has completed. */
  is-complete -> bool:
    return done_

  complete value=null --failure=null -> none:
    if done_: return
    value_ = value
    failure_ = failure
    done_ = true
