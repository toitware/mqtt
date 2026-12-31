// Copyright (C) 2026 Toit contributors.
// Use of this source code is governed by an MIT-style license that can be
// found in the LICENSE file.

import io
import monitor
import net
import net.tcp
import tls
import .errors
import .packets
import .wire_

/**
A single connection's byte stream. A closed link is never reopened.

Reading returns at least one byte, or null at the end of the stream.
Close is idempotent, does not throw, and unblocks pending reads and writes.
  Writes may be partial but must make progress or throw.
*/
interface Link:
  read -> ByteArray?
  write bytes/ByteArray -> int
  close -> none

/** Creates a fresh, owned link for each attempt; cleans up failed attempts. */
interface Connector:
  open -> Link

/** Accepts independent links. Close unblocks accept; null means the listener ended. */
interface Listener:
  accept -> Link?
  close -> none

/** Opens a fresh TCP connection, optionally with TLS. */
class TcpConnector implements Connector:
  host_/string
  port_/int
  net-open_/Lambda
  use-tls_/bool
  roots_/List
  server-name_/string?
  certificate_/tls.Certificate?

  /**
  Connects to the $host. If $secure is true, then uses TLS.

  The $port is by default 1883, or 8883 for TLS.
  The broker must have a certificate for the $server-name, which is by default the $host. It must be
    signed by one of the $root-certificates, or by one of the roots that the program has installed.
  The $certificate is for brokers that authenticate their clients with TLS.
  The $net-open lambda opens the network for each connection. The connector closes it afterwards.
  */
  constructor --host/string --port/int?=null --net-open/Lambda=(:: net.open)
      --secure/bool=false --root-certificates/List=[] --server-name/string?=null
      --certificate/tls.Certificate?=null:
    host_ = host
    port_ = port or (secure ? 8883 : 1883)
    net-open_ = net-open
    use-tls_ = secure
    roots_ = root-certificates
    server-name_ = server-name
    certificate_ = certificate

  open -> Link:
    network/net.Interface? := null
    socket/tcp.Socket? := null
    defer: | is-exception _ |
      // Closing the network is an RPC. If the attempt ran into a timeout, then it
      // would be aborted, and the network would never be released.
      if is-exception: critical-do --no-respect-deadline:
        if socket: retry-out-of-memory_: socket.close
        if network: retry-out-of-memory_: network.close

    network = net-open_.call
    socket = network.tcp-connect host_ port_
    if use-tls_:
      socket = tls.Socket.client socket --server-name=(server-name_ or host_)
          --root-certificates=roots_
          --certificate=certificate_
    socket.no-delay = true
    return SocketLink socket --network=network

/** Adapts a socket, optionally taking ownership of its network interface. */
class SocketLink implements Link:
  socket_/tcp.Socket
  network_/net.Interface?
  closed_ := false
  constructor .socket_ --network/net.Interface?=null:
    network_ = network
  read -> ByteArray?: return socket_.in.read
  write bytes/ByteArray -> int:
    return socket_.out.try-write bytes 0 bytes.size
  close -> none:
    if closed_: return
    failure := retry-out-of-memory_: socket_.close
    network-failure := network_ ? (retry-out-of-memory_: network_.close) : null
    // If there was no memory for a long time, then the next call tries it again.
    closed_ = not is-memory-error_ failure and not is-memory-error_ network-failure

/** Adapts a listening socket; its network interface remains owned by the caller. */
class TcpListener implements Listener:
  socket_/tcp.ServerSocket
  closed_/bool := false
  constructor .socket_:
  accept -> Link?:
    while not closed_:
      socket/tcp.Socket? := null
      failure := catch: socket = socket_.accept
      if closed_:
        // A client can connect while the listener is closed.
        if socket: retry-out-of-memory_: socket.close
        return null
      if failure: throw failure
      // The native listener can return null after a readiness race.
      if socket:
        // The broker often sends a small packet right after an acknowledgment. If this fails, then
        // the connection is probably already gone, and the first read notices that.
        catch: socket.no-delay = true
        link/Link? := null
        try:
          link = SocketLink socket
          return link
        finally:
          // Without memory for the link, nobody else would close the socket.
          if not link: critical-do --no-respect-deadline: retry-out-of-memory_: socket.close
    return null
  close -> none:
    closed_ = true
    retry-out-of-memory_: socket_.close

class LinkReader_ extends io.Reader:
  link_/Link
  /** The last time that data arrived. */
  last-read/int := 0
  constructor .link_:
  read_ -> ByteArray?:
    data := link_.read
    // Otherwise the caller would ask again and again, without ever waiting.
    if data and data.is-empty: throw "INVALID_READ"
    last-read = Time.monotonic-us
    return data

class LinkWriter_ extends io.Writer:
  link_/Link
  constructor .link_:
  try-write_ data/io.Data from/int to/int -> int:
    bytes/ByteArray := ?
    if data is ByteArray:
      // Don't copy the rest of the data after every partial write.
      bytes = (data as ByteArray)[from..to]
    else:
      bytes = ByteArray (to - from)
      data.write-to-byte-array bytes --at=0 from to
    count := link_.write bytes
    if count <= 0 or count > bytes.size: throw "INVALID_WRITE_PROGRESS"
    return count

/** One connection's codec and writer lock, with no reconnection policy. */
class PacketConnection_:
  link/Link
  /** The codec. The broker only knows which version a client uses after its first packet. */
  wire/Wire := ?
  /** How the client is authenticated. Only used by the broker for MQTT 5. */
  authentication/any := null
  reader_/LinkReader_
  writer_/io.Writer
  writing_/monitor.Mutex := monitor.Mutex
  write-timeout_/Duration

  constructor .link .wire --write-timeout/Duration:
    write-timeout_ = write-timeout
    reader_ = LinkReader_ link
    writer_ = LinkWriter_ link

  /** The last time that data arrived, even if it wasn't a complete packet. */
  last-read -> int: return reader_.last-read

  /** Reads a packet; see $Wire.read. */
  read --expected-kind/int?=null -> Packet?:
    failure := catch --unwind=(: it is MqttError):
      return wire.read reader_ --expected-kind=expected-kind
    throw (ConnectionError "READ_FAILED" failure)

  write packet/Packet -> none:
    bytes := wire.encode packet
    failure := catch:
      with-timeout write-timeout_:
        writing_.do: writer_.write bytes
    if failure: throw (ConnectionError "WRITE_FAILED" failure)

  close -> none:
    link.close
