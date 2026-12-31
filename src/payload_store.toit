// Copyright (C) 2026 Toit contributors.
// Use of this source code is governed by an MIT-style license that can be
// found in the LICENSE file.

import .errors

/**
Stores payloads independently of routing metadata.

The broker serializes access and owns every key. Put must publish a complete
  payload or throw. The broker doesn't change the bytes that it gets. A backend must not call back into
  the broker. Keys are scoped to one broker lifetime. Limits are enforced by the
  broker before put, regardless of whether the backend uses RAM or external storage.

Any exception stops the broker, except for those of failed allocations. If put or get don't
  have enough memory, then only the current operation fails. The broker calls remove again, with
  the same key. It gives up, and stops, if there still isn't enough memory after a few seconds.
*/
interface PayloadStore:
  put key/int bytes/ByteArray -> none
  get key/int -> ByteArray
  remove key/int -> none

/** Stores payloads in memory within the broker's configured budget. */
class MemoryPayloadStore implements PayloadStore:
  data_/Map := {:}
  put key/int bytes/ByteArray -> none:
    data_[key] = ByteArray.from bytes
  get key/int -> ByteArray:
    return data_[key]
  remove key/int -> none:
    data_.remove key

/** A storage failure invalidates broker ownership and stops its lifetime. */
class StorageError extends MqttError:
  constructor cause:
    super "STORAGE_FAILED" --cause=cause

class PayloadPool_:
  store_/PayloadStore
  limit_/int
  bytes/int := 0
  entries_/Map := {:}
  next_/int := 1
  constructor .store_ .limit_:

  check size/int --replaced/int=0:
    if bytes + size - replaced > limit_: throw (CapacityError "stored payload bytes")

  /** If the caller is about to release another payload, then $replaced is the size of that one. */
  add payload/ByteArray references/int --replaced/int=0 -> int:
    check payload.size --replaced=replaced
    key := next_++
    // First, so that the store doesn't have a payload without an entry.
    entries_[key] = [payload.size, references]
    failure := use-store_: store_.put key payload
    if failure:
      retry-out-of-memory_: entries_.remove key
      throw (is-memory-error_ failure ? failure : StorageError failure)
    bytes += payload.size
    return key

  /**
  Calls the $block, which uses the store. Returns its exception, or null.

  A store can take some time, for example to write a file. Deadlines and cancellations of the
    application must not interrupt it, because then nobody would know what the store contains.
  */
  static use-store_ [block] -> any:
    result/any := null
    // `catch` throws if the deadline has passed. So it must be inside.
    critical-do --no-respect-deadline: result = catch: block.call
    return result

  /** Removes the payload from the store. Returns the exception, or null. */
  remove_ key/int -> any:
    result/any := null
    critical-do --no-respect-deadline: result = retry-out-of-memory_: store_.remove key
    return result

  /** The number of references to the payload with this $key. */
  references key/int -> int: return entries_[key][1]

  retain key/int:
    entries_[key][1]++

  get key/int -> ByteArray:
    result/ByteArray? := null
    failure := use-store_: result = store_.get key
    if failure: throw (is-memory-error_ failure ? failure : StorageError failure)
    if result.size != entries_[key][0]: throw (StorageError "payload length changed")
    return result

  release key/int:
    // Nobody else releases this reference later.
    failure/any := null
    critical-do --no-respect-deadline: failure = retry-out-of-memory_: release_ key
    if failure: throw failure

  /** Must tolerate that an earlier call ran out of memory. */
  release_ key/int:
    entry := entries_.get key
    // Removing an entry can run out of memory after the entry is gone.
    if not entry: return
    if entry[1] > 1:
      entry[1]--
      return
    if entry[1] == 1:
      failure := remove_ key
      if failure: throw (StorageError failure)
      entry[1] = 0
      bytes -= entry[0]
    entries_.remove key

  close:
    failure/any := null
    entries_.keys.do: | key |
      error := remove_ key
      if error and not failure: failure = error
    entries_.clear
    bytes = 0
    if failure: throw (StorageError failure)
