// Copyright (C) 2026 Toit contributors.
// Use of this source code is governed by an MIT-style license that can be
// found in the LICENSE file.

/**
Authenticates a client with the authentication packets of MQTT 5.

The client and the broker can exchange any number of messages, for example for a challenge
  that the client has to solve. MQTT doesn't define the methods. SCRAM-SHA-256 is an example.

The client doesn't do anything else while it calls a method of this interface. While it
  connects, the I/O timeout includes the time of $start and $respond.
If a method throws, then the client stops, since connecting again would not help.
*/
interface Authenticator:
  /** The name of the method. */
  method -> string

  /** Starts a new exchange. Returns the data for the first packet, or null. */
  start -> ByteArray?

  /** Returns the answer to the $challenge of the broker. */
  respond challenge/ByteArray? -> ByteArray?

  /**
  Handles the $data that the broker sent when it accepted the client.

  If the method also authenticates the broker, then this function must throw if the $data is
    missing or wrong. A broker can accept a client without any challenge.
  */
  finish data/ByteArray? -> none

/** The broker's side of one exchange with an $Authenticator. */
interface Authentication:
  /**
  Handles the $data of the client. Returns the next challenge, or null if the client is authenticated.

  Throws if the client isn't allowed to connect.
  */
  respond data/ByteArray? -> ByteArray?

  /** The data for $Authenticator.finish. Only used after the client was authenticated. */
  result -> ByteArray?
