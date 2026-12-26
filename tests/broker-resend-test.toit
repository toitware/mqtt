// Copyright (C) 2026 Toit contributors.
// Use of this source code is governed by a Zero-Clause BSD license that can
// be found in the tests/LICENSE file.

import expect show *
import io
import log
import monitor
import mqtt
import mqtt.broker
import mqtt.packets as mqtt

/**
Tests that the broker sends all messages of a session again when its client
  reconnects, also if acknowledgments arrive while it is still sending.
*/

LOGGER ::= log.default.with-level log.ERROR-LEVEL
MESSAGE-COUNT ::= 20

main:
  with-timeout --ms=20_000:
    test-resend

/** The client acknowledges messages while the broker is still sending older ones again. */
test-resend:
  transport := FakeServerTransport
  start-broker transport

  client := transport.connect "client" --no-clean-session
  client.send (mqtt.SubscribePacket [mqtt.TopicQos "topic" --max-qos=1] --packet-id=1)
  publisher := transport.connect "publisher"
  MESSAGE-COUNT.repeat:
    publisher.send
        mqtt.PublishPacket "topic" #[it] --qos=1 --retain=false --packet-id=(it + 1)
  // The client receives all messages, but the connection breaks before it acknowledges them.
  expect-equals MESSAGE-COUNT (receive-messages client).size
  client.close

  client = transport.connect "client" --no-clean-session
  payloads := receive-messages client --acknowledge
  expect-list-equals (List MESSAGE-COUNT: it) payloads

/** Receives $MESSAGE-COUNT messages and returns the first bytes of their payloads. */
receive-messages client/FakeClient --acknowledge/bool=false -> List:
  result := []
  catch --unwind=(: it != DEADLINE-EXCEEDED-ERROR):
    with-timeout --ms=1_000:
      while result.size < MESSAGE-COUNT:
        packet := client.receive
        if packet is not mqtt.PublishPacket: continue
        publish := packet as mqtt.PublishPacket
        result.add publish.payload[0]
        if acknowledge: client.send (mqtt.PubAckPacket --packet-id=publish.packet-id)
  return result

start-broker transport/FakeServerTransport -> none:
  task --background::
    (broker.Broker transport --logger=LOGGER).start

class FakeServerTransport implements broker.ServerTransport:
  connections_ ::= monitor.Channel 1

  /** Connects a client and waits until the broker has accepted it. */
  connect id/string --clean-session/bool=true -> FakeClient:
    client := FakeClient
    connections_.send client
    client.send
        mqtt.ConnectPacket id
            --clean-session=clean-session
            --username=null
            --password=null
            --keep-alive=Duration.ZERO
            --last-will=null
    // The acknowledgment must come before any message.
    expect (client.receive is mqtt.ConnAckPacket)
    return client

  listen callback/Lambda -> none:
    while true: callback.call (BrokerSide_ connections_.receive)

  close -> none:

/** The client side of an in-memory connection. */
class FakeClient extends io.Reader:
  to-broker_ ::= Pipe_
  from-broker_ ::= Pipe_

  send packet/mqtt.Packet -> none:
    to-broker_.write packet.serialize

  receive -> mqtt.Packet?:
    return mqtt.Packet.deserialize this

  read_ -> ByteArray?:
    return from-broker_.read

  close -> none:
    to-broker_.close
    from-broker_.close

class BrokerSide_ implements broker.BrokerTransport:
  client_/FakeClient
  constructor .client_:

  write bytes/ByteArray -> int:
    // Like a socket that has to wait for space in its send buffer.
    sleep --ms=1
    client_.from-broker_.write bytes
    return bytes.size

  read -> ByteArray?:
    return client_.to-broker_.read

  close -> none:
    client_.close

class Pipe_:
  signal_ ::= monitor.Signal
  chunks_ ::= Deque
  is-closed_/bool := false

  write bytes/ByteArray -> none:
    if is-closed_: throw "CLOSED"
    chunks_.add bytes
    signal_.raise

  read -> ByteArray?:
    signal_.wait: is-closed_ or not chunks_.is-empty
    return chunks_.is-empty ? null : chunks_.remove-first

  close -> none:
    is-closed_ = true
    signal_.raise
