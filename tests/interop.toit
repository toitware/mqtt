// Copyright (C) 2026 Toit contributors.
// Use of this source code is governed by a Zero-Clause BSD license that can
// be found in the tests/LICENSE file.

import expect show *
import host.pipe
import net
import mqtt
import mqtt.broker as server
import mqtt.v5 as v5
import mqtt.v5-broker as v5-server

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
      expect-equals 2 (client.subscribe "exact" --max-qos=2).wait
      // Fewer messages than fit into the inbox, since this task also receives them.
      5.repeat:
        receipts := List 10: client.publish "exact" "$it" --qos=2
        10.repeat: | index/int |
          exact := client.receive
          expect-equals 2 exact.qos
          expect-equals "$index" exact.payload.to-string
        receipts.do: it.wait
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

v5-client-with-mosquitto:
  network := net.open
  reservation := network.tcp-listen 0
  port := reservation.local-address.port
  reservation.close
  network.close
  process := pipe.fork --use-path "mosquitto" ["mosquitto", "-p", "$port"]
  defer: critical-do:
    pipe.kill_ process.pid 15
    process.wait
  client := v5.Client --connector=(v5.TcpConnector --host="127.0.0.1" --port=port)
      --options=(v5.SessionOptions --client-id="" --clean-session --session-expiry=(Duration --s=60))
      --max-topic-aliases=5
      --retry=(v5.RetryPolicy --initial-delay=(Duration --ms=20) --maximum-delay=(Duration --ms=100))
  client.start
  defer: critical-do:
    client.close --force
    catch: client.wait-closed
  with-timeout --ms=10_000:
    client.wait-connected
    expect-not client.client-id.is-empty
    properties := v5.Properties
        --content-type="text/plain"
        --expiry=(Duration --s=100)
        --correlation-data=#[1, 2]
        --user-properties=[v5.UserProperty "a" "b"]
    expect-equals 1 (client.subscribe "state/#" --id=7).wait
    (client.publish "state/x" "ready" --properties=properties).wait
    message := client.receive
    expect-equals "ready" message.payload.to-string
    expect-equals [7] message.subscription-ids
    expect-equals "text/plain" message.properties.content-type
    expect-equals #[1, 2] message.properties.correlation-data
    expect-equals [v5.UserProperty "a" "b"] message.properties.user-properties
    (client.unsubscribe "state/#").wait
    // The broker sends the second message with an alias, and accepts ours.
    (client.subscribe "\$share/group/shared/topic").wait
    3.repeat:
      (client.publish "shared/topic" "$it").wait
      message = client.receive
      expect-equals "shared/topic" message.topic
      expect-equals "$it" message.payload.to-string
    // The first attempts can fail, since the broker needs time to start.
    last-error := client.last-connection-error
    // More messages than the broker accepts without acknowledgments.
    receipts := List 100: client.publish "many" "$it"
    receipts.do: it.wait
    expect-identical last-error client.last-connection-error
    client.close
    client.wait-closed

v5-broker-with-mosquitto-clients:
  network := net.open
  defer: network.close
  socket := network.tcp-listen 0
  port := socket.local-address.port
  broker := v5-server.Broker (v5.TcpListener socket) --max-topic-aliases=5
  broker.start
  defer: critical-do:
    broker.close
    broker.wait-closed
  with-timeout --ms=10_000:
    ["mqttv311", "mqttv5"].do: | version/string |
      pipe.backticks ["mosquitto_pub", "-V", version, "-h", "127.0.0.1", "-p", "$port",
          "-t", "exact", "-m", "2", "-q", "2", "-r"]
      value := pipe.backticks ["mosquitto_sub", "-V", version, "-h", "127.0.0.1", "-p", "$port",
          "-t", "exact", "-q", "2", "-C", "1", "-W", "5", "-F", "%p %q"]
      expect-equals "2 2" value.trim
    pipe.backticks ["mosquitto_pub", "-V", "mqttv5", "-h", "127.0.0.1", "-p", "$port",
        "-t", "sensor/temperature", "-m", "42", "-q", "1", "-r",
        "-D", "PUBLISH", "content-type", "text/plain",
        "-D", "PUBLISH", "user-property", "unit", "celsius"]
    ["mqttv311", "mqttv5"].do: | version/string |
      is-v5 := version == "mqttv5"
      value := pipe.backticks ["mosquitto_sub", "-V", version, "-h", "127.0.0.1", "-p", "$port",
          "-t", "sensor/#", "-q", "1", "-C", "1", "-W", "5", "-F", is-v5 ? "%p %C %P" : "%p"]
      expect-equals (is-v5 ? "42 text/plain unit:celsius" : "42") value.trim
    // Each of two subscribers gets one of two messages. Mosquitto accepts aliases by default.
    subscribers := List 2:
      pipe.fork --use-path --create-stdout "mosquitto_sub" ["mosquitto_sub", "-V", "mqttv5",
          "-h", "127.0.0.1", "-p", "$port", "-t", "\$share/group/shared", "-q", "1", "-C", "1", "-W", "5"]
    while broker.stats["sessions"] < 2: sleep --ms=10
    sleep --ms=100  // For the subscriptions.
    2.repeat: broker.publish "shared" "$it".to-byte-array
    values := subscribers.map: | process/pipe.Process |
      value := process.stdout.in.read-all.to-string.trim
      process.wait
      value
    values.sort --in-place
    expect-equals ["0", "1"] values
    pipe.backticks ["mosquitto_pub", "-V", "mqttv5", "-h", "127.0.0.1", "-p", "$port",
        "-t", "sensor/temperature", "-m", "43", "-q", "1", "-r", "-D", "PUBLISH", "topic-alias", "3"]
    value := pipe.backticks ["mosquitto_sub", "-V", "mqttv5", "-h", "127.0.0.1", "-p", "$port",
        "-t", "sensor/#", "-C", "1", "-W", "5"]
    expect-equals "43" value.trim
    expect-equals 0 broker.stats["client-errors"]

main:
  client-with-mosquitto
  broker-with-mosquitto-clients
  v5-client-with-mosquitto
  v5-broker-with-mosquitto-clients
