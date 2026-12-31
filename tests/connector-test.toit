// Copyright (C) 2026 Toit contributors.
// Use of this source code is governed by a Zero-Clause BSD license that can
// be found in the tests/LICENSE file.

import expect show *
import monitor show Latch
import mqtt
import mqtt.link show *
import mqtt.packets show *
import mqtt.v5 as v5
import mqtt.v5-broker as server
import mqtt.wire_ show Wire
import net
import net.tcp
import net.udp

/** A network that never manages to connect. */
class SilentNetwork implements net.Interface:
  is-closed/bool := false
  port/int? := null

  tcp-connect host/string port/int -> tcp.Socket:
    this.port = port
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

default-ports:
  [[null, false, 1883], [null, true, 8883], [7, true, 7]].do: | entry/List |
    network := SilentNetwork
    connector := TcpConnector --host="localhost" --port=entry[0] --secure=entry[1] --net-open=:: network
    catch: with-timeout --ms=5: connector.open
    expect-equals entry[2] network.port

clients-with-a-host:
  network := net.open
  defer: network.close
  socket := network.tcp-listen 0
  port := socket.local-address.port
  broker := server.Broker (TcpListener socket)
  broker.start
  defer: broker.close
  [
    mqtt.Client --host="localhost" --port=port --options=(mqtt.SessionOptions --client-id="a"),
    v5.Client --host="localhost" --port=port --options=(v5.SessionOptions --client-id="b"),
  ].do: | client |
    client.start
    defer: client.close
    (client.publish "a" "b").wait

/** A client that replaces its own connection hasn't failed. */
takeover-is-not-a-failure:
  network := net.open
  defer: network.close
  socket := network.tcp-listen 0
  broker := server.Broker (TcpListener socket)
  broker.start
  defer: broker.close
  links := List 2:
    link := (TcpConnector --host="localhost" --port=socket.local-address.port).open
    connection := PacketConnection_ link Wire --write-timeout=(Duration --s=1)
    connection.write
        ConnectPacket "same"
            --clean-session
            --username=null
            --password=null
            --keep-alive=(Duration --s=60)
            --last-will=null
    expect-equals 0 (connection.read as ConnAckPacket).return-code
    connection
  // The broker closes the first connection.
  catch: while links[0].read: null
  sleep --ms=20
  expect-equals 0 broker.stats["client-errors"]
  links.do: it.close

class EmptyLink implements Link:
  read -> ByteArray?: return #[]
  write bytes/ByteArray -> int: return bytes.size
  close -> none:

/** Without a check, the client would never let any other task run. */
empty-read-is-an-error:
  connection := PacketConnection_ EmptyLink Wire --write-timeout=(Duration --s=1)
  expect-equals "READ_FAILED: INVALID_READ" "$(catch: connection.read)"

/** Closes the client from one of its own tasks, after the application has done that. */
class ClosingConnector implements Connector:
  client/mqtt.Client? := null
  is-opening/Latch ::= Latch
  failure/any := "NOT_CALLED"
  open -> Link:
    is-opening.set true
    try:
      sleep --ms=10_000
    finally:
      // The task was canceled.
      critical-do: failure = catch: client.close
    unreachable

close-again-from-the-connector:
  connector := ClosingConnector
  client := mqtt.Client --connector=connector --options=(mqtt.SessionOptions --client-id="c")
  connector.client = client
  client.start
  connector.is-opening.get
  client.close
  while connector.failure == "NOT_CALLED": sleep --ms=1
  expect-null connector.failure
  expect-equals "closed" client.connection-state

/** A server that can't be closed at first. */
monitor FullServer implements tcp.ServerSocket:
  attempts := 0
  is-closed := false
  /** What accept returns when the server is closed. Otherwise it throws. */
  last-socket/tcp.Socket? := null
  local-address -> net.SocketAddress: unreachable
  accept -> tcp.Socket?:
    await: is-closed
    if last-socket: return last-socket
    throw "CLOSED"
  close -> none:
    if attempts++ == 0: throw "OUT_OF_MEMORY"
    is-closed = true

closing-a-listener-is-repeated:
  socket := FullServer
  broker := server.Broker (TcpListener socket)
  broker.start
  sleep --ms=10
  broker.close
  expect socket.is-closed

/** The client of this connection must not wait for an answer. */
client-connects-while-closing:
  network := net.open
  defer: network.close
  real := network.tcp-listen 0
  defer: real.close
  peer := network.tcp-connect "localhost" real.local-address.port
  defer: peer.close
  socket := FullServer
  socket.last-socket = real.accept
  listener := TcpListener socket
  accepted := Latch
  task:: accepted.set listener.accept
  sleep --ms=5
  listener.close
  expect-null accepted.get
  expect-null (with-timeout --ms=1_000: peer.in.read)

main:
  with-timeout --ms=5_000:
    network-is-closed-after-timeout
    close-again-from-the-connector
    closing-a-listener-is-repeated
    client-connects-while-closing
    network-is-closed-after-cancelation
    takeover-is-not-a-failure
    empty-read-is-an-error
    default-ports
    clients-with-a-host
