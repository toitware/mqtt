// Copyright (C) 2026 Toitware ApS.
// Use of this source code is governed by a Zero-Clause BSD license that can
// be found in the tests/LICENSE file.

import expect show *
import mqtt
import mqtt.transport as mqtt

/**
Tests that clients that were never started can be closed, and that closing
  them closes the transport.
*/

class FakeTransport implements mqtt.Transport:
  is-closed /bool := false

  write data/ByteArray -> int: throw "UNEXPECTED"
  read -> ByteArray?: throw "UNEXPECTED"
  close -> none: is-closed = true
  supports-reconnect -> bool: return false
  reconnect -> none: throw "UNEXPECTED"
  disconnect -> none: close

main:
  test-full-client
  test-client
  test-simple-client

test-full-client:
  transport := FakeTransport
  client := mqtt.FullClient --transport=transport
  client.close
  expect client.is-closed
  expect transport.is-closed
  // Closing again is a no-op.
  client.close

  transport = FakeTransport
  client = mqtt.FullClient --transport=transport
  client.close --force
  expect client.is-closed
  expect transport.is-closed

test-client:
  transport := FakeTransport
  client := mqtt.Client --transport=transport
  client.close
  expect client.is-closed
  expect transport.is-closed

test-simple-client:
  transport := FakeTransport
  client := mqtt.SimpleClient --transport=transport
  client.close
  expect transport.is-closed
