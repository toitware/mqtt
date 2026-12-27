// Copyright (C) 2026 Toit contributors.
// Use of this source code is governed by a Zero-Clause BSD license that can
// be found in the tests/LICENSE file.

import expect show *
import host.pipe
import net
import mqtt
import mqtt.broker as server

client-with-mosquitto:
  network := net.open
  reservation := network.tcp-listen 0
  port := reservation.local-address.port
  reservation.close
  network.close
  process := pipe.fork --use-path "mosquitto" ["mosquitto", "-p", "$port"]
  client := mqtt.Client --connector=(mqtt.TcpConnector --host="127.0.0.1" --port=port)
      --options=(mqtt.SessionOptions --client-id="interop" --clean-session)
      --retry=(mqtt.RetryPolicy --initial-delay=(Duration --ms=20) --maximum-delay=(Duration --ms=100))
  client.start
  try:
    with-timeout --ms=10_000:
      client.wait-connected
      (client.publish "state" "ready" --retain).wait
      expect-equals 1 (client.subscribe "state").wait
      message := client.receive
      expect-equals "ready" message.payload.to-string
      expect message.retain
      (client.unsubscribe "state").wait
      (client.publish "state" #[] --retain).wait
      client.close
      client.wait-closed
  finally:
    critical-do:
      client.close --force
      catch: client.wait-closed
      pipe.kill_ process.pid 15
      process.wait

slow-consumer-with-mosquitto:
  network := net.open
  reservation := network.tcp-listen 0
  port := reservation.local-address.port
  reservation.close
  network.close
  process := pipe.fork --use-path "mosquitto" ["mosquitto", "-p", "$port"]
  new-client := : | id/string |
    mqtt.Client --connector=(mqtt.TcpConnector --host="127.0.0.1" --port=port)
        --options=(mqtt.SessionOptions --client-id=id --clean-session)
        --retry=(mqtt.RetryPolicy --initial-delay=(Duration --ms=20) --maximum-delay=(Duration --ms=100))
  publisher/mqtt.Client := new-client.call "publisher"
  consumer/mqtt.Client := new-client.call "consumer"
  publisher.start
  consumer.start
  try:
    with-timeout --ms=10_000:
      40.repeat: (publisher.publish "slow/$it" "$it" --retain).wait
      consumer.wait-connected
      // The first attempts may fail, while the broker is starting.
      startup-error := consumer.last-connection-error
      // More retained messages than fit into the inbox.
      (consumer.subscribe "slow/#").wait
      seen := {}
      40.repeat:
        message := consumer.receive
        expect message.retain
        expect-equals "slow/$message.payload.to-string" message.topic
        seen.add message.topic
        sleep --ms=5
      expect-equals 40 seen.size
      // More data than fits into the buffers of the connection.
      payload := ByteArray 4_000
      task::
        500.repeat:
          payload[0] = it & 0xff
          publisher.publish "slow/live" payload
      500.repeat:
        message := consumer.receive
        expect-equals (it & 0xff) message.payload[0]
        expect-not message.duplicate
        if it % 50 == 0: sleep --ms=20
      expect-identical startup-error consumer.last-connection-error
  finally:
    critical-do:
      [publisher, consumer].do: | client/mqtt.Client |
        client.close --force
        catch: client.wait-closed
      pipe.kill_ process.pid 15
      process.wait

stalled-consumer-with-mosquitto:
  network := net.open
  reservation := network.tcp-listen 0
  port := reservation.local-address.port
  reservation.close
  network.close
  process := pipe.fork --use-path "mosquitto" ["mosquitto", "-p", "$port"]
  new-client := : | id/string keep-alive/Duration |
    mqtt.Client --connector=(mqtt.TcpConnector --host="127.0.0.1" --port=port)
        --options=(mqtt.SessionOptions --client-id=id --keep-alive=keep-alive)
        --retry=(mqtt.RetryPolicy --initial-delay=(Duration --ms=20) --maximum-delay=(Duration --ms=100))
  publisher/mqtt.Client := new-client.call "publisher" (Duration --s=60)
  consumer/mqtt.Client := new-client.call "consumer" (Duration --s=1)
  publisher.start
  consumer.start
  try:
    with-timeout --ms=10_000:
      (consumer.subscribe "stalled").wait
      80.repeat: (publisher.publish "stalled" #[it]).wait
      seen := {}
      // The first message takes several keep-alive intervals.
      seen.add consumer.receive.payload[0]
      sleep --ms=3_500
      expect-equals "stalled" consumer.connection-state
      while seen.size < 80:
        received := consumer.receive.payload[0]
        // QoS 1 messages can arrive twice, but the new ones must be in order.
        if not seen.contains received: expect-equals seen.size received
        seen.add received
      expect-equals "online" consumer.connection-state
      (consumer.publish "stalled/done" #[]).wait
  finally:
    critical-do:
      [publisher, consumer].do: | client/mqtt.Client |
        client.close --force
        catch: client.wait-closed
      pipe.kill_ process.pid 15
      process.wait

broker-with-mosquitto-clients:
  network := net.open
  socket := network.tcp-listen 0
  port := socket.local-address.port
  broker := server.Broker (mqtt.TcpListener socket)
  broker.start
  try:
    with-timeout --ms=10_000:
      pipe.backticks ["mosquitto_pub", "-V", "mqttv311", "-h", "127.0.0.1", "-p", "$port",
          "-t", "sensor/temperature", "-m", "42", "-q", "1", "-r"]
      value := pipe.backticks ["mosquitto_sub", "-V", "mqttv311", "-h", "127.0.0.1", "-p", "$port",
          "-t", "sensor/#", "-q", "1", "-C", "1", "-W", "5"]
      expect-equals "42" value.trim
  finally:
    critical-do:
      broker.close
      broker.wait-closed
      network.close

main:
  client-with-mosquitto
  slow-consumer-with-mosquitto
  stalled-consumer-with-mosquitto
  broker-with-mosquitto-clients
