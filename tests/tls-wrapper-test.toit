// Copyright (C) 2026 Toit contributors.
// Use of this source code is governed by a Zero-Clause BSD license that can
// be found in the tests/LICENSE file.

import expect show *
import monitor
import mqtt
import net
import net.tcp

/**
A TLS implementation that records how it is used and doesn't encrypt.
*/
class RecordingTls implements mqtt.TlsWrapper:
  server-names/List ::= []

  wrap socket/tcp.Socket --server-name/string -> tcp.Socket:
    server-names.add server-name
    return socket

main:
  network := net.open
  try:
    with-server network: test-transport it --server-name=null --expected="localhost"
    with-server network: test-transport it --server-name="broker.example" --expected="broker.example"
    with-server network: test-client it
    test-invalid-arguments
  finally:
    network.close

with-server network/net.Interface [block]:
  server := network.tcp-listen 0
  try:
    block.call server
  finally:
    server.close

/**
Accepts one connection on the $server and returns the first bytes the
  client sent.
*/
accept-first-bytes server/tcp.ServerSocket -> monitor.Latch:
  latch := monitor.Latch
  task::
    socket := server.accept
    if socket:
      latch.set socket.in.read
      socket.close
  return latch

test-transport server/tcp.ServerSocket --server-name/string? --expected/string:
  received := accept-first-bytes server
  tls := RecordingTls
  transport := mqtt.TcpTransport.tls
      --host="localhost"
      --port=server.local-address.port
      --server-name=server-name
      --tls=tls
  expect-equals [expected] tls.server-names
  transport.write #[1, 2, 3]
  expect-equals #[1, 2, 3] received.get
  transport.close

test-client server/tcp.ServerSocket:
  accepted := monitor.Latch
  task::
    socket := server.accept
    accepted.set (socket != null)
    if socket: socket.close
  tls := RecordingTls
  // The client connects when it is constructed.
  client := mqtt.Client.tls
      --host="localhost"
      --port=server.local-address.port
      --tls=tls
  expect accepted.get
  expect-equals ["localhost"] tls.server-names
  // Don't close the client: closing a client that was never started
  // currently fails in 'FullClient.tear-down_'.

test-invalid-arguments:
  expect-throw "INVALID_ARGUMENT":
    mqtt.TcpTransport.tls --host="localhost" --tls=RecordingTls --root-certificates=["root"]
  expect-throw "INVALID_ARGUMENT":
    mqtt.Client.tls --host="localhost" --tls=RecordingTls --root-certificates=["root"]
