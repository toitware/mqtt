// Copyright (C) 2022 Toitware ApS. All rights reserved.
// Use of this source code is governed by an MIT-style license that can be
// found in the LICENSE file.

/**
A topic for subscribing to MQTT topics.
*/
class TopicQos:
  topic   /string
  max-qos /int
  /**
  The other bits of the MQTT 5 subscription options. Always zero for MQTT 3.1.1.

  Use $no-local, $retain-as-published, and $retain-handling to access them.
  */
  options /int

  /**
  Constructs a subscription topic with its max qos.

  The chosen $max-qos is the maximum QoS the client will receive. The broker
    generally sends a packet to subscribers with the same QoS as the one it
    received it with. The $max-qos parameter sets a limit on which QoS the client
    wants to receive.
  */
  constructor .topic --.max-qos=1 --.options=0:

  /** Whether the broker doesn't send the messages of this client back to it. */
  no-local -> bool: return options & 0b100 != 0

  /** Whether forwarded messages keep their retain flag. */
  retain-as-published -> bool: return options & 0b1000 != 0

  /**
  Whether the broker sends retained messages for the subscription: always (0), only if the
    subscription is new (1), or never (2).
  */
  retain-handling -> int: return (options >> 4) & 0b11
