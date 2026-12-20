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

/**
A TLS implementation that fails after $fail-after_ calls to $wrap.
*/
class FailingTls implements mqtt.TlsWrapper:
  fail-after_/int
  calls_/int := 0

  constructor --fail-after/int=0:
    fail-after_ = fail-after

  wrap socket/tcp.Socket --server-name/string -> tcp.Socket:
    calls_++
    if calls_ > fail-after_:
      throw "WRAP_FAILED"
    return socket

main:
  network := net.open
  try:
    with-server network: test-transport it --server-name=null --expected="localhost"
    with-server network: test-transport it --server-name="broker.example" --expected="broker.example"
    with-server network: test-client it
    with-server network: test-default-tls-with-root-certificates it
    with-server network: test-wrap-failure it
    with-server network: test-reconnect-wrap-failure it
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

accept-next server/tcp.ServerSocket -> tcp.Socket:
  while true:
    socket := server.accept
    if socket: return socket

accept-one server/tcp.ServerSocket -> monitor.Latch:
  accepted := monitor.Latch
  task::
    socket := accept-next server
    accepted.set true
    socket.close
  return accepted

test-default-tls-with-root-certificates server/tcp.ServerSocket:
  // Omitting --tls must still accept --root-certificates (and use DefaultTlsWrapper_).
  accepted := accept-one server
  transport := mqtt.TcpTransport.tls
      --host="localhost"
      --port=server.local-address.port
      --root-certificates=["root"]
  try:
    expect accepted.get
  finally:
    transport.close

  accepted = accept-one server
  mqtt.Client.tls
      --host="localhost"
      --port=server.local-address.port
      --root-certificates=["root"]
  expect accepted.get

  accepted = accept-one server
  simple-client := mqtt.SimpleClient.tls
      --host="localhost"
      --port=server.local-address.port
  try:
    expect accepted.get
  finally:
    simple-client.close --force

test-wrap-failure server/tcp.ServerSocket:
  closed := monitor.Latch
  task::
    socket := server.accept
    if socket:
      try:
        closed.set (socket.in.read == null)
      finally:
        socket.close
  expect-throw "WRAP_FAILED":
    mqtt.TcpTransport.tls
        --host="localhost"
        --port=server.local-address.port
        --tls=FailingTls
  expect (with-timeout --ms=2000: closed.get)

test-reconnect-wrap-failure server/tcp.ServerSocket:
  first-accepted := monitor.Latch
  second-closed := monitor.Latch
  task::
    first := accept-next server
    first-accepted.set true
    first.close
    second := accept-next server
    try:
      second-closed.set (second.in.read == null)
    finally:
      second.close
  transport := mqtt.TcpTransport.tls
      --host="localhost"
      --port=server.local-address.port
      --tls=(FailingTls --fail-after=1)
  try:
    expect first-accepted.get
    expect-throw "WRAP_FAILED":
      transport.reconnect
    expect (with-timeout --ms=2000: second-closed.get)
  finally:
    transport.close

test-invalid-arguments:
  expect-throw "INVALID_ARGUMENT":
    mqtt.TcpTransport.tls --host="localhost" --tls=RecordingTls --root-certificates=["root"]
  expect-throw "INVALID_ARGUMENT":
    mqtt.Client.tls --host="localhost" --tls=RecordingTls --root-certificates=["root"]
  expect-throw "INVALID_ARGUMENT":
    mqtt.TcpTransport.tls --host="localhost" --tls=mqtt.SdkTlsWrapper --root-certificates=["root"]
  expect-throw "INVALID_ARGUMENT":
    mqtt.Client.tls --host="localhost" --tls=mqtt.SdkTlsWrapper --root-certificates=["root"]
