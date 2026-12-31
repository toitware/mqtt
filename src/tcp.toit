// Copyright (C) 2021 Toitware ApS. All rights reserved.
// Use of this source code is governed by an MIT-style license that can be
// found in the LICENSE file.

import io
import monitor
import net
import net.tcp
import tls

import .broker
import .transport
import .packets

/**
A TLS implementation for $TcpTransport.

By default, TLS transports use the SDK's `tls` library. Give an
  implementation of this interface to use a different TLS implementation,
  for example one written in Toit, which also works with firmware built
  without the SDK's native TLS support.

The TLS implementation is responsible for verifying the server's
  certificate.
*/
interface TlsWrapper:
  /**
  Wraps the connected TCP $socket in a TLS client connection.

  The $server-name is the name the server's certificate must be valid for.
    It should also be sent in the server name indication (SNI) extension.

  The returned socket may perform the TLS handshake lazily, on its first
    read or write. On success it owns the underlying socket. If wrapping
    throws, the transport closes the underlying socket.
  */
  wrap socket/tcp.Socket --server-name/string -> tcp.Socket

/**
A $TlsWrapper that uses the SDK's `tls` library.

This is the default TLS implementation of TLS transports.
*/
class SdkTlsWrapper implements TlsWrapper:
  certificate_/tls.Certificate?
  root-certificates_/List

  /**
  Constructs a TLS implementation that uses the SDK's `tls` library.

  The $certificate is for the rare case where the client authenticates itself.

  When $root-certificates is nonempty, only those roots are used to verify
    the server. Otherwise the installed roots are used.
  */
  constructor --certificate/tls.Certificate?=null --root-certificates/List=[]:
    certificate_ = certificate
    root-certificates_ = root-certificates

  wrap socket/tcp.Socket --server-name/string -> tcp.Socket:
    return tls.Socket.client socket
        --server-name=server-name
        --certificate=certificate_
        --root-certificates=root-certificates_

// Distinguish an omitted --tls from an explicitly configured SdkTlsWrapper.
// Keep construction in the default argument so custom clients can omit SDK TLS.
class DefaultTlsWrapper_ extends SdkTlsWrapper:
  constructor --certificate/tls.Certificate?=null --root-certificates/List=[]:
    super --certificate=certificate --root-certificates=root-certificates


/**
A transport for backing an MQTT client with TCP or TLS/TCP.

Supports reconnecting to the same server if constructed with the connection information.
*/
class TcpTransport implements Transport BrokerTransport:
  socket_ /tcp.Socket? := null
  socket-reader_ /io.Reader? := null
  socket-writer_ /io.Writer? := null

  constructor socket/tcp.Socket:
    set-socket_ socket

  /** Deprecated. Use $(constructor --net-open --host) instead. */
  constructor network/net.Interface --host/string --port/int=1883:
    return ReconnectingTransport_ network --net-open=null --host=host --port=port

  constructor --host/string --port/int=1883 --net-open/Lambda=(:: net.open):
    return ReconnectingTransport_ null --net-open=net-open --host=host --port=port

  /** Deprecated. Use $(TcpTransport.tls --net-open --host) instead. */
  constructor.tls network/net.Interface --host/string --port/int=8883
      --root-certificates/List=[]
      --server-name/string?=null
      --certificate/tls.Certificate?=null
      --tls/TlsWrapper=(DefaultTlsWrapper_ --certificate=certificate --root-certificates=root-certificates):
    check-tls-arguments_ tls --certificate=certificate --root-certificates=root-certificates
    return ReconnectingTlsTransport_ network --net-open=null --host=host --port=port
      --server-name=server-name
      --tls=tls

  /**
  Constructs a transport that connects to the given $host:$port over TLS.

  The connection uses the SDK's `tls` library ($SdkTlsWrapper) with the given
    $certificate and $root-certificates, unless a different $tls
    implementation is given. A $tls implementation can't be combined with
    a $certificate or $root-certificates. Programs that give a $tls
    implementation don't contain the SDK's TLS code (when compiled with
    `-O2`).

  The $server-name is the name the server's certificate must be valid for.
    It defaults to the $host.
  */
  constructor.tls --host/string --port/int=8883 --net-open/Lambda=(:: net.open)
      --root-certificates/List=[]
      --server-name/string?=null
      --certificate/tls.Certificate?=null
      --tls/TlsWrapper=(DefaultTlsWrapper_ --certificate=certificate --root-certificates=root-certificates):
    check-tls-arguments_ tls --certificate=certificate --root-certificates=root-certificates
    return ReconnectingTlsTransport_ null --net-open=net-open --host=host --port=port
      --server-name=server-name
      --tls=tls

  static check-tls-arguments_ wrapper/TlsWrapper --certificate/tls.Certificate? --root-certificates/List -> none:
    if wrapper is not DefaultTlsWrapper_ and (certificate or not root-certificates.is-empty):
      throw "INVALID_ARGUMENT"

  constructor.from-subclass_:

  set-socket_ socket/tcp.Socket?:
    socket_ = socket
    if socket_:
      socket-reader_ = socket_.in
      socket-writer_ = socket_.out

  write bytes/ByteArray -> int:
    return socket-writer_.try-write bytes 0 bytes.size

  read -> ByteArray?:
    return socket-reader_.read

  close:
    if socket_: socket_.close
    socket_ = null
    socket-reader_ = null
    socket-writer_ = null

  is-closed -> bool:
    return socket_ == null

  supports-reconnect -> bool:
    return false

  reconnect -> none:
    throw "UNSUPPORTED"

  disconnect -> none:
    throw "UNSUPPORTED"

class ReconnectingTransport_ extends TcpTransport:
  // Reconnection information.
  network_ /net.Interface? := null
  host_    /string
  port_    /int
  open_    /Lambda?

  reconnecting-mutex_ /monitor.Mutex := monitor.Mutex

  constructor .network_ --net-open/Lambda? --host/string --port/int=1883:
    if not network_ and not net-open: throw "Either network or net_open must be provided"
    if network_ and net-open: throw "Only one of network or net_open must be provided"
    host_ = host
    port_ = port
    open_ = net-open
    super.from-subclass_
    success := false
    try:
      reconnect
      success = true
    finally:
      if not success: close

  close -> none:
    super
    // Only close the network if we were the ones who opened it.
    if open_ and network_:
      // Clear the field first. Another task could reconnect, and thus open a new
      // network, while this one is closing.
      network := network_
      network_ = null
      is-done := false
      try:
        network.close
        is-done = true
      finally:
        // If there wasn't enough memory, then the next call must still find the network.
        if not is-done and not network_: network_ = network

  reconnect:
    if not network_: network_ = open_.call
    old-socket := socket_
    reconnecting-mutex_.do:
      if not identical old-socket socket_: return
      if old-socket: old-socket.close

      // TODO(florian): we dynamically try to call `no_delay = true` or
      // `set_no_delay true`. The first is for newer Toit versions, the latter
      // for older versions.
      // Eventually we should stop supporting old versions.
      socket /any := new-connection_
      // Send messages immediately.
      exception := catch:
        socket.no-delay = true
      if exception:
        socket.set-no-delay true

      // Set the new socket_ at the very end. This way we will try to
      // reconnect again if we are interrupted by a timeout.
      set-socket_ socket

  new-connection_ -> tcp.Socket:
    return network_.tcp-connect host_ port_

  supports-reconnect -> bool:
    return true

  disconnect:
    if not open_: return
    if network_:
      network := network_
      network_ = null
      network.close

class ReconnectingTlsTransport_ extends ReconnectingTransport_:
  server-name_ /string?
  tls_ /TlsWrapper

  constructor network/net.Interface? --net-open/Lambda? --host/string --port/int
      --server-name/string?
      --tls/TlsWrapper:
    server-name_ = server-name
    tls_ = tls
    super network --net-open=net-open --host=host --port=port

  new-connection_ -> tcp.Socket:
    socket := network_.tcp-connect host_ port_
    wrapped/tcp.Socket? := null
    try:
      wrapped = tls_.wrap socket --server-name=(server-name_ or host_)
      return wrapped
    finally:
      if not wrapped: catch: socket.close
