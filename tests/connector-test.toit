// Copyright (C) 2026 Toit contributors.
// Use of this source code is governed by a Zero-Clause BSD license that can
// be found in the tests/LICENSE file.

import expect show *
import mqtt.link show *
import net
import net.tcp
import net.udp

/** A network that never manages to connect. */
class SilentNetwork implements net.Interface:
  is-closed/bool := false

  tcp-connect host/string port/int -> tcp.Socket:
    sleep --ms=100_000
    unreachable

  close -> none:
    // Closing a network is an RPC, so the task has to wait.
    sleep --ms=1
    is-closed = true

  name -> string: return "silent"
  address -> net.IpAddress: unreachable
  resolve host/string -> List: unreachable
  udp-open -> udp.Socket: unreachable
  udp-open --port/int? -> udp.Socket: unreachable
  tcp-connect address/net.SocketAddress -> tcp.Socket: unreachable
  tcp-listen port/int -> tcp.ServerSocket: unreachable
  on-closed lambda/Lambda? -> none: unreachable

network-is-closed-after-timeout:
  network := SilentNetwork
  connector := TcpConnector --host="localhost" --net-open=:: network
  expect-throw DEADLINE-EXCEEDED-ERROR:
    with-timeout --ms=20: connector.open
  expect network.is-closed

network-is-closed-after-cancelation:
  network := SilentNetwork
  connector := TcpConnector --host="localhost" --net-open=:: network
  attempt := task:: connector.open
  sleep --ms=20
  attempt.cancel
  sleep --ms=20
  expect network.is-closed

main:
  with-timeout --ms=5_000:
    network-is-closed-after-timeout
    network-is-closed-after-cancelation
