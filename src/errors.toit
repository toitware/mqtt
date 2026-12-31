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
  return failure == "ALLOCATION_FAILED" or failure == "OUT_OF_MEMORY" or failure == "MALLOC_FAILED"

/** How long $retry-out-of-memory_ waits for memory. */
MAX-MEMORY-WAIT_ ::= Duration --s=5
/** The number of times that $retry-out-of-memory_ tolerates that it can't even wait. */
MAX-MEMORY-ATTEMPTS_ ::= 10_000

/**
Calls the $block, and calls it again if there isn't enough memory.

Waits in between, so that other tasks can release memory. Gives up after a few seconds.
Returns the exception of the last call, or null.

Use this for everything that must not be skipped, like closing a connection, or
  telling the owner of a task that it ended. The block must tolerate that an earlier call was
  interrupted.
*/
retry-out-of-memory_ [block] -> any:
  end/int? := null
  attempts := 0
  while true:
    try:
      failure := catch: block.call
      if not is-memory-error_ failure: return failure
      now := Time.monotonic-us
      if not end: end = now + MAX-MEMORY-WAIT_.in-us
      if now >= end: return failure
      critical-do --no-respect-deadline: sleep --ms=10
    finally: | is-exception exception |
      // Without memory for a larger stack, even 'catch' throws.
      if is-exception and is-memory-error_ exception.value and attempts++ < MAX-MEMORY-ATTEMPTS_:
        // Even 'yield' can fail, because it handles messages first. Without switching to other tasks,
        // they could never release any memory.
        self := Task_.current
        next := self.next-running_
        if not identical self next: task-transfer-to_ next false
        continue
