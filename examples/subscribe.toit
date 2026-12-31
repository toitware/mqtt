// Copyright (C) 2026 Toit contributors.
// Use of this source code is governed by an MIT-style license that can be
// found in the LICENSE file.

import mqtt

main:
  client := mqtt.Client --host="localhost"
      --options=(mqtt.SessionOptions --client-id="display" --clean-session)
  client.start
  defer: client.close
  subscription := client.subscribe "sensor/#"
  // The broker can send retained messages before it acknowledges the subscription. This task has
  // to receive them, and must not wait for the acknowledgment.
  task::
    failure := catch: subscription.wait
    if failure:
      print "Not subscribed: $failure"
      // Ends the loop below.
      client.close
  while message := client.receive:
    print "$message.topic: $message.payload.to-string"
