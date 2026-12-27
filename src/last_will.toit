// Copyright (C) 2022 Toitware ApS. All rights reserved.
// Use of this source code is governed by an MIT-style license that can be
// found in the LICENSE file.

import io
import .client // For toitdoc.
import .properties

/**
A last will.

When a client disconnects ungracefully from the broker, the broker sends this message.
*/
class LastWill:
  retain/bool
  qos/int
  topic/string
  payload/ByteArray
  /** The MQTT 5 properties, including the delay. Null for MQTT 3.1.1. */
  properties/Properties?

  /**
  Constructs the configuration of a last-will message.

  The parameters $topic, $payload, $qos and $retain have the same
    meaning as for $Client.publish, and are used when the last-will message
    is eventually sent.
  */
  constructor .topic payload/io.Data --.qos=1 --.retain=false --.properties=null:
    if not 0 <= qos <= 2: throw "INVALID_ARGUMENT"
    this.payload = ByteArray.from payload
