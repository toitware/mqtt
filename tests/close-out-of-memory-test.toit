// Copyright (C) 2026 Toit contributors.
// Use of this source code is governed by a Zero-Clause BSD license that can
// be found in the tests/LICENSE file.

import expect show *
import log
import monitor
import mqtt
import mqtt.full-client as mqtt
import mqtt.packets as mqtt
import mqtt.transport as mqtt
import net
import net.tcp
import net.udp

import .scripted-broker

/**
Tests that a client that ends because there isn't enough memory closes its
  connection, although closing can run out of memory, too.
*/

/** A log target that needs more memory than there is. */
class FailingTarget implements log.Target:
  is-failing /bool := false

  log level/int message/string names/List? keys/List? values/List? -> none:
    if is-failing: throw "OUT_OF_MEMORY"

/** A network that can't be closed at once. */
class FailingNetwork implements net.Interface:
  static open-count /int := 0
  static failures /int := 0

  network_ /net.Client := net.open

  constructor:
    open-count++

  tcp-connect host/string port/int -> tcp.Socket:
    return network_.tcp-connect host port

  close -> none:
    if failures > 0:
      failures--
      throw "OUT_OF_MEMORY"
    network_.close
    open-count--

  name -> string: return "failing"
  address -> net.IpAddress: return network_.address
  is-closed -> bool: return network_.is-closed
  resolve host/string -> List: unreachable
  udp-open -> udp.Socket: unreachable
  udp-open --port/int? -> udp.Socket: unreachable
  tcp-connect address/net.SocketAddress -> tcp.Socket: unreachable
  tcp-listen port/int -> tcp.ServerSocket: unreachable
  on-closed lambda/Lambda? -> none: unreachable

/** A checker that never has enough memory. */
class FailingChecker extends mqtt.ActivityChecker_:
  constructor connection/mqtt.Connection_:
    super connection --keep-alive=(Duration --s=1)

  check -> Duration: throw "OUT_OF_MEMORY"

class FakeTransport implements mqtt.Transport:
  write data/ByteArray -> int: throw "UNEXPECTED"
  read -> ByteArray?: throw "UNEXPECTED"
  close -> none:
  supports-reconnect -> bool: return false
  reconnect -> none: throw "UNEXPECTED"
  disconnect -> none:
  is-closed -> bool: return false

main:
  test-handler-fails --log-failure --network-failures=0
  test-handler-fails --no-log-failure --network-failures=1
  test-handler-fails --no-log-failure --network-failures=5
  test-activity-checker

test-handler-fails --log-failure/bool --network-failures/int:
  broker := ScriptedBroker:: | connection/ScriptedConnection |
    connection.accept
    connection.serve: | packet/mqtt.Packet |
      if packet is mqtt.PublishPacket:
        connection.write (mqtt.PublishPacket "topic" #[1, 2, 3] --qos=0 --retain=false --packet-id=null)
  target := FailingTarget
  error := monitor.Latch
  client := mqtt.Client
      --host="localhost"
      --port=broker.port
      --logger=(log.Logger log.DEBUG-LEVEL target)
      --net-open=:: FailingNetwork
  client.start
      --client-id="client"
      --background
      --on-error=:: error.set it
  // The task that handles the packets fails, for example because a packet is too big.
  client.subscribe "topic":: | topic payload |
    target.is-failing = log-failure
    FailingNetwork.failures = network-failures
    throw "OUT_OF_MEMORY"
  client.publish "topic" "message" --qos=0
  expect-equals "OUT_OF_MEMORY" (with-timeout --ms=5_000: error.get)
  expect client.is-closed
  wait-until --timeout=(Duration --s=3):
    broker.open-count == 0 and FailingNetwork.open-count == 0
  broker.close

/** The checker must let other tasks run, as only these can release memory. */
test-activity-checker:
  transport := mqtt.ActivityMonitoringTransport_.private_ FakeTransport
  connection := mqtt.Connection_ transport --keep-alive=null --logger=log.default
  checker := task::
    (FailingChecker connection).run
  10.repeat: yield
  checker.cancel
