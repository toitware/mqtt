// Copyright (C) 2026 Toit contributors.
// Use of this source code is governed by a Zero-Clause BSD license that can
// be found in the tests/LICENSE file.

import expect show *
import host.file
import host.directory
import system
import mqtt.file-payload-store show *
import mqtt.payload-store show *
import mqtt.packets show *
import mqtt.topic-qos show *
import mqtt.broker show Broker BrokerLimits
import .support.peer

/** A real filesystem adapter, using a fresh test-owned directory. */
class DiskFiles implements PayloadFiles:
  directory/string
  fail-rename := false
  reads := 0
  constructor .directory:
  write name/string bytes/ByteArray -> none:
    file.write-contents bytes --path="$directory/$name"
  read name/string --max-size/int -> ByteArray:
    reads++
    path := "$directory/$name"
    stream := file.Stream.for-read path
    try:
      bytes := stream.in.read-bytes max-size
      if stream.in.try-ensure-buffered 1: throw "OVERSIZED_FILE"
      return bytes
    finally:
      stream.close
  rename from/string to/string -> none:
    if fail-rename: throw "DISK_FAILED"
    file.rename "$directory/$from" "$directory/$to"
  remove name/string -> none:
    path := "$directory/$name"
    if file.is-file path: file.delete path

class FailingReads extends MemoryPayloadStore:
  get key/int -> ByteArray:
    throw "SD_REMOVED"

background-storage-failure-stops-broker:
  listener := MemoryListener
  broker := Broker listener --store=FailingReads
  broker.start
  broker.publish "a" #[1] --retain
  peer := Peer
  listener.add peer.client-link
  peer.send (ConnectPacket "reader" --clean-session=true --username=null --password=null
      --keep-alive=Duration.ZERO
      --last-will=null)
  expect peer.receive is ConnAckPacket
  peer.send (SubscribePacket [TopicQos "a"] --packet-id=1)
  failure := catch: broker.wait-closed
  expect failure is StorageError
  expect-equals "SD_REMOVED" failure.cause
  expect-identical failure (catch: broker.wait-closed)

/** The cache is optional. If there is no memory for it, then the bytes come from the store. */
low-memory-disables-cache:
  store := CachedPayloadStore MemoryPayloadStore --ram-bytes=400_000
  payload := ByteArray 400_000
  // Enough for a single copy.
  used := (system.process-stats --gc)[system.STATS-INDEX-ALLOCATED-MEMORY]
  set-max-heap-size_ used + 600_000
  try:
    store.put 1 payload
    expect-equals 0 store.cached-bytes
  finally:
    set-max-heap-size_ 0
  expect-equals 400_000 (store.get 1).size
  expect-equals 400_000 store.cached-bytes

/** A map that runs out of memory after removing an entry. The SDK does that when it shrinks the map. */
class FailingMap extends Map:
  failures/int := 1
  remove key/any -> none:
    super key
    if failures-- > 0: throw "OUT_OF_MEMORY"

/** The limit for all payloads must not shrink each time. */
removing-is-repeated:
  pool := PayloadPool_ MemoryPayloadStore 10
  pool.entries_ = FailingMap
  key := pool.add #[1, 2, 3] 2
  pool.release key
  expect-equals 3 pool.bytes
  pool.release key
  expect-equals 0 pool.bytes

/** The files don't have to tolerate that a file is removed twice. */
class StrictFiles implements PayloadFiles:
  files/Map ::= {:}
  write name/string bytes/ByteArray -> none: files[name] = bytes
  read name/string --max-size/int -> ByteArray: return files[name]
  rename from/string to/string -> none:
    files[to] = files[from]
    files.remove from
  remove name/string -> none: files.remove name --if-absent=: throw "NOT_FOUND"

no-pending-file-without-memory:
  files := FullFiles
  store := FilePayloadStore files
  expect-equals "OUT_OF_MEMORY" (catch: store.put 1 #[1])
  expect files.files.is-empty

class FullFiles extends StrictFiles:
  failures/int := 2
  rename from/string to/string -> none: fail_
  remove name/string -> none:
    fail_
    super name
  fail_ -> none: if failures-- > 0: throw "OUT_OF_MEMORY"

removing-a-file-is-repeated:
  store := FilePayloadStore StrictFiles
  store.entries_ = FailingMap
  cached := CachedPayloadStore store
  cached.cache_ = FailingMap
  pool := PayloadPool_ cached 10
  key := pool.add #[1, 2, 3] 1
  pool.release key
  expect-equals 0 pool.bytes
  expect-equals 0 cached.cached-bytes

class SlowStore extends MemoryPayloadStore:
  failure/string? := null
  put key/int bytes/ByteArray -> none:
    sleep --ms=20
    if failure: throw failure
    super key bytes
  remove key/int -> none:
    super key
    sleep --ms=20
    // Only once.
    if failure:
      failure = null
      throw "OUT_OF_MEMORY"

/** The application gives up while the store is busy. That must not hide a failure. */
slow-store-with-a-timeout:
  store := SlowStore
  broker := Broker MemoryListener --store=store
  broker.start
  broker.publish "a" #[1, 2, 3] --retain
  store.failure = "OUT_OF_MEMORY"
  catch: with-timeout --ms=5: broker.publish "a" #[] --retain
  expect-equals 0 broker.stats["retained"]
  expect-equals 0 broker.stats["payload-bytes"]
  store.failure = "SD_REMOVED"
  catch: with-timeout --ms=5: broker.publish "a" #[1] --retain
  expect broker.stats["failure"] is StorageError
  broker.close

  store = SlowStore
  broker = Broker MemoryListener --store=store
  broker.start
  store.failure = "SD_REMOVED"
  publisher := task:: catch: broker.publish "a" #[1] --retain
  sleep --ms=5
  publisher.cancel
  expect (catch: with-timeout --ms=1_000: broker.wait-closed) is StorageError

main:
  no-pending-file-without-memory
  slow-store-with-a-timeout
  removing-is-repeated
  removing-a-file-is-repeated
  low-memory-disables-cache
  with-timeout --ms=5_000: background-storage-failure-stops-broker
  path := directory.mkdtemp "/tmp/mqtt-store-"
  try:
    files := DiskFiles path
    disk := FilePayloadStore files
    store := CachedPayloadStore disk --ram-bytes=3
    store.put 1 #[1, 2, 3]
    store.put 2 #[4, 5, 6]
    expect-equals 3 store.cached-bytes
    expect-equals #[1, 2, 3] (store.get 1)
    expect-equals 1 files.reads
    expect-equals #[1, 2, 3] (store.get 1)
    expect-equals 1 files.reads
    store.remove 1
    store.remove 2
    expect-equals 0 store.cached-bytes

    // A failed publication leaves no complete or temporary payload file.
    files.fail-rename = true
    expect-not-null (catch: disk.put 3 #[1])
    expect-not (file.is-file "$path/3.pending")
    expect-not (file.is-file "$path/3.payload")
    files.fail-rename = false

    // Detect corruption, including corrupt length before reading into memory.
    disk.put 4 #[1, 2]
    files.write "4.payload" #[9, 9]
    expect-not-null (catch: disk.get 4)
    files.write "4.payload" #[1, 2, 3]
    expect-not-null (catch: disk.get 4)
    disk.remove 4

    // Broker admission is bounded even when the payload lives on disk.
    broker := Broker MemoryListener --store=(CachedPayloadStore disk --ram-bytes=0)
        --limits=(BrokerLimits --payload-bytes=3)
    broker.start
    broker.publish "retained" #[1, 2, 3] --retain
    expect-equals 3 broker.stats["payload-bytes"]
    expect-not-null (catch: broker.publish "other" #[4] --retain)
    broker.close
    broker.wait-closed
    expect-not (file.is-file "$path/1.payload")
  finally:
    directory.rmdir path --recursive
