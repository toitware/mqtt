// Copyright (C) 2026 Toit contributors.
// Use of this source code is governed by an MIT-style license that can be
// found in the LICENSE file.

import mqtt.v5 as mqtt

main:
  client := mqtt.Client --connector=(mqtt.TcpConnector --host="localhost")
      --options=(mqtt.SessionOptions --client-id="sensor" --clean-session)
  client.start
  defer:
    client.close
    client.wait-closed
  properties := mqtt.Properties
      --is-text
      --content-type="text/plain"
      --expiry=(Duration --m=1)
      --user-properties=[mqtt.UserProperty "unit" "celsius"]
  with-timeout --ms=30_000:
    (client.publish "sensor/temperature" "21.5" --properties=properties).wait
