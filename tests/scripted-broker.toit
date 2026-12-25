// Copyright (C) 2026 Toit contributors.
// Use of this source code is governed by a Zero-Clause BSD license that can
// be found in the tests/LICENSE file.

import log
import monitor
import mqtt.packets as mqtt
import net
import net.tcp

/**
A TCP server that runs a script for each connection.

It is used to test the clients with brokers that misbehave or lose the
  connection at a specific point.
*/
class ScriptedBroker:
  network_ /net.Client
  server_ /tcp.ServerSocket
  task_ /Task? := null

  /** The number of accepted connections. */
  connection-count /int := 0
  /** The number of connections that are currently open. */
  open-count /int := 0

  /**
  Runs the $script for each connection.
  The $script is called with a $ScriptedConnection. The connection is closed
    when the script returns.
  */
  constructor script/Lambda:
    network_ = net.open
    server_ = network_.tcp-listen 0
    task_ = task --background::
      while true:
        socket := server_.accept
        // Old SDKs (for example v2.0.0-alpha.170) sometimes return null.
        if not socket: continue
        socket.no-delay = true
        connection := ScriptedConnection socket connection-count++
        open-count++
        task --background::
          try:
            // The client may close the connection at any time.
            catch: script.call connection
          finally:
            connection.close
            open-count--

  port -> int:
    return server_.local-address.port

  close -> none:
    task_.cancel
    server_.close
    network_.close

class ScriptedConnection:
  socket_ /tcp.Socket
  /** The index of this connection. The first connection has index 0. */
  index /int

  constructor .socket_ .index:

  /** Reads the next packet, including its payload. */
  read -> mqtt.Packet?:
    packet := mqtt.Packet.deserialize socket_.in
    if packet is mqtt.PublishPacket: (packet as mqtt.PublishPacket).payload
    return packet

  write packet/mqtt.Packet -> none:
    write-bytes packet.serialize

  write-bytes bytes/ByteArray -> none:
    socket_.out.write bytes

  close -> none:
    socket_.close

  /** Reads the connect packet and responds to it. */
  accept --session-present/bool=true --return-code/int=0 -> none:
    packet := read
    if packet is not mqtt.ConnectPacket: throw "unexpected packet: $packet"
    write (mqtt.ConnAckPacket --session-present=session-present --return-code=return-code)

  /** Responds to all packets until the client disconnects. */
  serve --ack/bool=true -> none:
    serve --ack=ack: null

  /**
  Variant of $(serve --ack).
  Calls the $on-packet block with each packet before responding to it.
  */
  serve --ack/bool=true [on-packet] -> none:
    while packet := read:
      on-packet.call packet
      if packet is mqtt.DisconnectPacket: return
      if packet is mqtt.PingReqPacket:
        write mqtt.PingRespPacket
      else if packet is mqtt.PublishPacket:
        id := (packet as mqtt.PublishPacket).packet-id
        if id and ack: write (mqtt.PubAckPacket --packet-id=id)
      else if packet is mqtt.SubscribePacket:
        subscribe := packet as mqtt.SubscribePacket
        write (mqtt.SubAckPacket --packet-id=subscribe.packet-id --qos=(subscribe.topics.map: it.max-qos))
      else if packet is mqtt.UnsubscribePacket:
        write (mqtt.UnsubAckPacket --packet-id=(packet as mqtt.UnsubscribePacket).packet-id)

/** Waits until the $condition is true. Throws if that takes too long. */
wait-until --timeout/Duration=(Duration --s=10) [condition] -> none:
  with-timeout timeout:
    while not condition.call: sleep --ms=5
