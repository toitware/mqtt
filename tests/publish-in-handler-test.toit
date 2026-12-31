// Copyright (C) 2026 Toit contributors.
// Use of this source code is governed by a Zero-Clause BSD license that can
// be found in the tests/LICENSE file.

import expect show *
import log
import mqtt
import mqtt.packets as mqtt

import .scripted-broker

/**
Tests that a callback can publish a message for each message of a burst.

The task that runs the callback also handles the acks. It must not wait for them.
*/

LOGGER ::= log.default.with-level log.ERROR-LEVEL
MESSAGE-COUNT ::= 50

main:
  broker := ScriptedBroker:: | connection/ScriptedConnection |
    connection.accept
    connection.serve:
      if it is mqtt.SubscribePacket:
        MESSAGE-COUNT.repeat:
          connection.write
              mqtt.PublishPacket "request" #[it] --qos=0 --retain --packet-id=null
  client := mqtt.Client --host="localhost" --port=broker.port --logger=LOGGER
  options := mqtt.SessionOptions --client-id="client" --max-inflight=5
  client.start --options=options --background
  handled-count := 0
  client.subscribe "request":: | _ payload/ByteArray |
    client.publish "response" payload --qos=1
    handled-count++

  wait-until --timeout=(Duration --s=3): handled-count == MESSAGE-COUNT
  wait-until: client.client_.session_.pending-count == 0

  client.close
  broker.close
