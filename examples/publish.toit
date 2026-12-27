// Copyright (C) 2026 Toit contributors.
// Use of this source code is governed by an MIT-style license that can be
// found in the LICENSE file.

import mqtt

main:
  client := mqtt.Client --connector=(mqtt.TcpConnector --host="localhost")
      --options=(mqtt.SessionOptions --client-id="sensor" --clean-session)
  client.start
  defer:
    client.close --force
    client.wait-closed
  with-timeout --ms=30_000:
    client.wait-connected
    delivery := client.publish "sensor/temperature" "21.5"
    delivery.wait
