// Copyright (C) 2026 Toit contributors.
// Use of this source code is governed by an MIT-style license that can be
// found in the LICENSE file.

/** A failure with its original cause and the operation that detected it. */
class MqttError:
  kind/string
  cause/any
  constructor .kind --.cause=null:
  stringify -> string:
    return cause ? "$kind: $cause" : kind

/** A malformed or unsupported MQTT packet. */
class ProtocolError extends MqttError:
  constructor cause:
    super "PROTOCOL_ERROR" --cause=cause

/** A packet that can't be decoded. */
class MalformedError extends ProtocolError:
  constructor cause:
    super cause

/** The first packet of a client asks for a version that the broker doesn't support. */
class UnsupportedVersionError extends ProtocolError:
  constructor level/int:
    super "unsupported protocol level $level"

/** A client identifier that the broker doesn't accept. */
class IdentifierError extends ProtocolError:
  constructor reason/string:
    super "client identifier: $reason"

/** A failure of one connection attempt. */
class ConnectionError extends MqttError:
  constructor origin/string cause:
    super origin --cause=cause

/** A configured resource limit was reached. */
class CapacityError extends MqttError:
  constructor resource/string:
    super "CAPACITY_EXCEEDED" --cause=resource

/**
Whether the $failure is a failed allocation.

Running out of memory is often temporary. For example, a TLS handshake needs a lot of
  memory for a short time. It doesn't mean that a packet or the storage is broken.
*/
is-memory-error_ failure/any -> bool:
  // There might not be enough stack for `==`. This also compares the contents, and isn't a call.
  return identical failure "ALLOCATION_FAILED"
      or identical failure "OUT_OF_MEMORY"
      or identical failure "MALLOC_FAILED"

/**
How long $retry-out-of-memory_ waits for memory.

A number, since a global $Duration would only be created when it is first used, without memory.
*/
MAX-MEMORY-WAIT-US_ ::= 5_000_000

/**
Calls the $block, and calls it again if there isn't enough memory.

Waits in between, so that other tasks can release memory. Gives up after a few seconds, also in a
  task that is canceled.
Returns the exception of the last call, or null.

Use this for everything that must not be skipped, like closing a connection, or
  telling the owner of a task that it ended. The block must tolerate that an earlier call was
  interrupted.
*/
retry-out-of-memory_ [block] -> any:
  if not Task_.current: reserve-stack-for-handler_ 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0  // Never true.
  end/int? := null
  while true:
    try:
      failure := catch: block.call
      if not is-memory-error_ failure: return failure
      now := Time.monotonic-us
      if not end: end = now + MAX-MEMORY-WAIT-US_
      if now >= end: return failure
      critical-do --no-respect-deadline: sleep --ms=10
    finally: | is-exception exception |
      // Without memory for a larger stack, even 'catch' throws.
      now := Time.monotonic-us
      if is-exception and not end: end = now + MAX-MEMORY-WAIT-US_
      if is-exception and now < end and is-memory-error_ exception.value:
        // Even 'yield' can fail, because it handles messages first. Without switching to other tasks,
        // they could never release any memory.
        self := Task_.current
        next := self.next-running_
        if not identical self next: task-transfer-to_ next false
        continue

/**
Reserves stack for code that handles an exception.

If the stack can't grow, because there is no memory, then not even small functions can be called
  there. The interpreter checks at the start of each function whether there is enough stack for
  everything that it pushes, which includes the arguments of this call. If not, then the function
  fails before it has changed anything.
Must be in a branch that is never taken. The SDK does the same with its `reserve-stack_`.
*/
reserve-stack-for-handler_ -> any
    a0 a1 a2 a3 a4 a5 a6 a7 a8 a9 a10 a11 a12 a13 a14 a15 a16 a17 a18 a19 a20 a21 a22 a23:
  unreachable

/**
Returns the $text, unless it contains characters that could forge or hide lines of a log.

These are the control characters, and the line and paragraph separators of Unicode. For everything
  in the log that comes from the peer.
*/
printable_ text/string? -> string?:
  if not text: return null
  text.do --runes: | rune/int |
    if rune < ' ' or 0x7f <= rune <= 0x9f or rune == 0x2028 or rune == 0x2029: return "(not printable)"
  return text
