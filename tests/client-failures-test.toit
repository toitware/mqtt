// Copyright (C) 2026 Toit contributors.
// Use of this source code is governed by a Zero-Clause BSD license that can
// be found in the tests/LICENSE file.

import expect show *
import mqtt
import mqtt.completion_ show Completion_
import mqtt.packets show *
import mqtt.wire_ show Wire
import system
import .support.peer

class DelayedWrite implements mqtt.Link:
  wrapped/mqtt.Link
  sent := Completion_
  release := Completion_
  fail/bool
  constructor .wrapped --.fail=false:
  read -> ByteArray?: return wrapped.read
  write bytes/ByteArray -> int:
    count := wrapped.write bytes
    if bytes[0] >> 4 == PublishPacket.TYPE:
      sent.complete
      if fail: throw "RESET_AFTER_WRITE"
      release.wait
    return count
  close -> none:
    release.complete
    wrapped.close

class Offline implements mqtt.Connector:
  attempted := Completion_
  count := 0
  open -> mqtt.Link:
    count++
    attempted.complete
    throw "OFFLINE"

new-client connector/mqtt.Connector --retry/mqtt.RetryPolicy?=null -> mqtt.Client:
  retry = retry or mqtt.RetryPolicy --attempts=2
      --initial-delay=Duration.ZERO
      --maximum-delay=Duration.ZERO
  return mqtt.Client --connector=connector --retry=retry
      --options=(mqtt.SessionOptions --client-id="fault-test" --keep-alive=Duration.ZERO)

ack-before-write-returns:
  peer := Peer
  link := DelayedWrite peer.client-link
  connector := ScriptConnector
  connector.links.add link
  client := new-client connector
  client.start
  peer.accept
  client.wait-connected
  receipt := client.publish "x" #[1]
  packet := peer.receive as PublishPacket
  link.sent.wait
  peer.send (PubAckPacket --packet-id=packet.packet-id)
  expect-not receipt.is-complete
  link.release.complete
  receipt.wait
  client.close --force
  client.wait-closed

ambiguous-write-is-replayed:
  first := Peer
  second := Peer
  connector := ScriptConnector
  connector.links.add (DelayedWrite first.client-link --fail)
  connector.links.add second.client-link
  client := new-client connector
  client.start
  first.accept
  client.wait-connected
  receipt := client.publish "x" #[1]
  original := first.receive as PublishPacket
  second.accept --session-present
  replay := second.receive as PublishPacket
  expect replay.duplicate
  expect-equals original.packet-id replay.packet-id
  second.send (PubAckPacket --packet-id=replay.packet-id)
  receipt.wait
  client.close --force
  client.wait-closed

out-of-memory-is-retried:
  connector := ScriptConnector
  peers := [Peer, Peer]
  peers.do: connector.links.add it.client-link
  client := mqtt.Client --connector=connector
      --options=(mqtt.SessionOptions --client-id="fault-test" --keep-alive=Duration.ZERO)
      --retry=(mqtt.RetryPolicy --attempts=1 --initial-delay=(Duration --ms=50))
      --max-packet-size=1_000_000
      --max-pending-bytes=1_000_000
  client.start
  peers[0].accept
  client.wait-connected
  receipt := client.publish "x" (ByteArray 400_000)
  // There is enough memory for the message, but not for the encoded packet.
  used := (system.process-stats --gc)[system.STATS-INDEX-ALLOCATED-MEMORY]
  set-max-heap-size_ used + 200_000
  try:
    expect-null peers[0].receive
  finally:
    set-max-heap-size_ 0
  expect-equals "ALLOCATION_FAILED" client.last-connection-error.cause
  // The client connects again, and the message isn't lost.
  peers[1].accept
  wire := Wire --max-packet-size=1_000_000
  packet := wire.read (PeerReader_ peers[1].link)
  expect-equals 400_000 (packet as PublishPacket).payload.size
  peers[1].send (PubAckPacket --packet-id=(packet as PublishPacket).packet-id)
  receipt.wait
  client.close --force
  client.wait-closed

class FailingLink implements mqtt.Link:
  wrapped/mqtt.Link
  failures/int := 0
  constructor .wrapped:
  read -> ByteArray?: return wrapped.read
  write bytes/ByteArray -> int: return wrapped.write bytes
  close -> none:
    if failures > 0:
      failures--
      throw "OUT_OF_MEMORY"
    wrapped.close

class FailingRetry extends mqtt.RetryPolicy:
  failures/int := 2
  constructor:
    super --initial-delay=Duration.ZERO --maximum-delay=Duration.ZERO
  delay failure/any attempt/int -> Duration?:
    if failures > 0:
      failures--
      throw "OUT_OF_MEMORY"
    return super failure attempt

class FailingClient extends mqtt.Client:
  failures/int := 1
  constructor connector/mqtt.Connector:
    super --connector=connector
        --options=(mqtt.SessionOptions --client-id="fault-test" --keep-alive=Duration.ZERO)
        --retry=(mqtt.RetryPolicy --initial-delay=Duration.ZERO --maximum-delay=Duration.ZERO)
  allocate-id_ -> int:
    if failures > 0:
      failures--
      throw "OUT_OF_MEMORY"
    return super

/** The connection is closed, and the client tells everybody that it is closed. */
out-of-memory-while-closing:
  peer := Peer
  link := FailingLink peer.client-link
  connector := ScriptConnector
  connector.links.add link
  client := new-client connector
  client.start
  peer.accept
  client.wait-connected
  link.failures = 2
  client.close --force
  with-timeout --ms=5_000: client.wait-closed
  expect-equals 0 link.failures
  expect-null (peer.receive)

/** An exception outside of a connection attempt would end the program. */
out-of-memory-between-attempts:
  peers := [Peer, Peer]
  connector := ScriptConnector
  peers.do: connector.links.add it.client-link
  client := new-client connector --retry=FailingRetry
  client.start
  peers[0].accept
  client.wait-connected
  peers[0].close
  with-timeout --ms=5_000: peers[1].accept
  client.close --force
  client.wait-closed

class FailingWire extends Wire:
  failures/int := 1
  constructor: super --max-packet-size=1_000
  encode packet/Packet -> ByteArray:
    if packet is PublishPacket and failures-- > 0: throw "OUT_OF_MEMORY"
    return super packet

/** If a message with QoS 0 couldn't even be encoded, then it wasn't sent. */
out-of-memory-before-sending-qos-0:
  peers := [Peer, Peer]
  connector := ScriptConnector
  peers.do: connector.links.add it.client-link
  client := mqtt.Client --connector=connector --wire_=FailingWire
      --options=(mqtt.SessionOptions --client-id="fault-test" --keep-alive=Duration.ZERO)
      --retry=(mqtt.RetryPolicy --initial-delay=Duration.ZERO --maximum-delay=Duration.ZERO)
  client.start
  peers[0].accept
  client.wait-connected
  receipt := client.publish "x" #[42] --qos=0
  expect-null peers[0].receive
  peers[1].accept
  packet := (with-timeout --ms=5_000: peers[1].receive) as PublishPacket
  expect-equals #[42] packet.payload
  receipt.wait
  client.close --force

/** A message that was taken from the queue, but couldn't be sent, isn't lost. */
out-of-memory-before-sending:
  peers := [Peer, Peer]
  connector := ScriptConnector
  peers.do: connector.links.add it.client-link
  client := FailingClient connector
  client.start
  peers[0].accept
  client.wait-connected
  receipt := client.publish "x" #[42]
  expect-null peers[0].receive
  peers[1].accept
  packet := (with-timeout --ms=5_000: peers[1].receive) as PublishPacket
  expect-equals #[42] packet.payload
  peers[1].send (PubAckPacket --packet-id=packet.packet-id)
  receipt.wait
  client.close --force
  client.wait-closed

close-interrupts-backoff:
  connector := Offline
  client := new-client connector --retry=(mqtt.RetryPolicy --initial-delay=(Duration --h=1)
      --maximum-delay=(Duration --h=1))
  client.start
  connector.attempted.wait
  client.close
  client.wait-closed
  expect-equals 1 connector.count

retry-exhaustion-fails-queued-work:
  connector := Offline
  client := new-client connector
  client.start
  receipt := client.publish "x" #[1]
  failure := catch: client.wait-closed
  expect failure is mqtt.ConnectionError
  expect-equals "failed" client.connection-state
  expect-identical failure client.last-connection-error
  expect-equals 3 connector.count
  expect-identical failure (catch: receipt.wait)
  expect-identical failure (catch: client.receive)

authentication-is-not-retried:
  peer := Peer
  connector := ScriptConnector
  connector.links.add peer.client-link
  client := new-client connector
  client.start
  expect peer.receive is ConnectPacket
  peer.send (ConnAckPacket --return-code=4)
  failure := catch: client.wait-closed
  expect failure is mqtt.MqttError
  expect-equals "CONNECTION_REFUSED" failure.kind
  expect-equals 1 connector.attempts

close-before-connack-is-retried:
  // For example a broker that is restarting, or a load balancer without a broker.
  first := Peer
  second := Peer
  connector := ScriptConnector
  connector.links.add first.client-link
  connector.links.add second.client-link
  client := new-client connector
  client.start
  expect first.receive is ConnectPacket
  first.close
  second.accept
  client.wait-connected
  expect-equals 2 connector.attempts
  failure := client.last-connection-error
  expect failure is mqtt.ConnectionError
  expect-equals "CONNECTION_CLOSED" failure.kind
  client.close --force
  client.wait-closed

full-inbox-delays-the-acknowledgment:
  peer := Peer
  connector := ScriptConnector
  connector.links.add peer.client-link
  client := mqtt.Client --connector=connector --max-incoming=1
      --options=(mqtt.SessionOptions --client-id="bounded" --keep-alive=Duration.ZERO)
  client.start
  peer.accept
  client.wait-connected
  peer.send (PublishPacket "x" #[1] --qos=1 --retain=false --packet-id=1)
  expect peer.receive is PubAckPacket
  peer.send (PublishPacket "x" #[2] --qos=1 --retain=false --packet-id=2)
  // The second message has to wait. Another packet shows that it isn't acknowledged.
  (client.publish "y" #[] --qos=0).wait
  expect peer.receive is PublishPacket
  expect-equals #[1] client.receive.payload
  ack := peer.receive as PubAckPacket
  expect-equals 2 ack.packet-id
  expect-equals #[2] client.receive.payload
  client.close --force
  client.wait-closed
  expect-null client.last-connection-error

missing-pong-fails-the-connection:
  peer := Peer
  connector := ScriptConnector
  connector.links.add peer.client-link
  client := mqtt.Client --connector=connector --retry=(mqtt.RetryPolicy --attempts=0)
      --options=(mqtt.SessionOptions --client-id="ping" --keep-alive=(Duration --s=1))
  client.start
  peer.accept
  client.wait-connected
  expect peer.receive is PingReqPacket
  // Deliberately omit PINGRESP. The real scheduler must run the deadline path.
  failure := catch: client.wait-closed
  expect failure is mqtt.ConnectionError
  expect-equals "PING_TIMEOUT" failure.kind

// Packets that we send must not hide that the broker is gone.
publishing-does-not-hide-a-dead-connection:
  peer := Peer
  connector := ScriptConnector
  connector.links.add peer.client-link
  client := mqtt.Client --connector=connector --retry=(mqtt.RetryPolicy --attempts=0)
      --options=(mqtt.SessionOptions --client-id="busy" --keep-alive=(Duration --s=1))
  client.start
  peer.accept
  client.wait-connected
  // The peer doesn't answer anymore.
  task --background::
    catch:
      while true:
        client.publish "x" #[1] --qos=0
        sleep --ms=200
  failure := catch: with-timeout --ms=3_000: client.wait-closed
  expect failure is mqtt.ConnectionError
  expect-equals "PING_TIMEOUT" failure.kind

main:
  with-timeout --ms=8_000:
    ack-before-write-returns
    ambiguous-write-is-replayed
    out-of-memory-is-retried
    out-of-memory-while-closing
    out-of-memory-between-attempts
    out-of-memory-before-sending
    out-of-memory-before-sending-qos-0
    close-interrupts-backoff
    retry-exhaustion-fails-queued-work
    authentication-is-not-retried
    close-before-connack-is-retried
    full-inbox-delays-the-acknowledgment
    missing-pong-fails-the-connection
    publishing-does-not-hide-a-dead-connection
