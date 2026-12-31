// Copyright (C) 2026 Toit contributors.
// Use of this source code is governed by an MIT-style license that can be
// found in the LICENSE file.

import .errors
import .properties

/** The reason codes of MQTT 5 that a client or a broker of this package handles or sends. */
class ReasonCode:
  static SUCCESS ::= 0x00
  static DISCONNECT-WITH-WILL ::= 0x04
  static UNSPECIFIED ::= 0x80
  static MALFORMED-PACKET ::= 0x81
  static PROTOCOL-ERROR ::= 0x82
  static IMPLEMENTATION-SPECIFIC ::= 0x83
  static UNSUPPORTED-PROTOCOL-VERSION ::= 0x84
  static CLIENT-ID-NOT-VALID ::= 0x85
  static BAD-USERNAME-OR-PASSWORD ::= 0x86
  static NOT-AUTHORIZED ::= 0x87
  static SERVER-UNAVAILABLE ::= 0x88
  static SERVER-BUSY ::= 0x89
  static BANNED ::= 0x8a
  static SERVER-SHUTTING-DOWN ::= 0x8b
  static BAD-AUTHENTICATION-METHOD ::= 0x8c
  static KEEP-ALIVE-TIMEOUT ::= 0x8d
  static SESSION-TAKEN-OVER ::= 0x8e
  static TOPIC-FILTER-INVALID ::= 0x8f
  static TOPIC-NAME-INVALID ::= 0x90
  static RECEIVE-MAXIMUM-EXCEEDED ::= 0x93
  static TOPIC-ALIAS-INVALID ::= 0x94
  static PACKET-TOO-LARGE ::= 0x95
  static MESSAGE-RATE-TOO-HIGH ::= 0x96
  static QUOTA-EXCEEDED ::= 0x97
  static ADMINISTRATIVE-ACTION ::= 0x98
  static PAYLOAD-FORMAT-INVALID ::= 0x99
  static RETAIN-NOT-SUPPORTED ::= 0x9a
  static QOS-NOT-SUPPORTED ::= 0x9b
  static USE-ANOTHER-SERVER ::= 0x9c
  static SERVER-MOVED ::= 0x9d
  static SHARED-SUBSCRIPTIONS-NOT-SUPPORTED ::= 0x9e
  static CONNECTION-RATE-EXCEEDED ::= 0x9f
  static MAXIMUM-CONNECT-TIME ::= 0xa0
  static SUBSCRIPTION-IDS-NOT-SUPPORTED ::= 0xa1
  static WILDCARDS-NOT-SUPPORTED ::= 0xa2

  /**
  The reasons to end a connection that can be gone after a while.

  Not $SESSION-TAKEN-OVER: two clients with the same ID would disconnect each other forever.
  */
  static TEMPORARY_ ::= {
    SUCCESS, UNSPECIFIED, IMPLEMENTATION-SPECIFIC, SERVER-UNAVAILABLE, SERVER-BUSY,
    SERVER-SHUTTING-DOWN, KEEP-ALIVE-TIMEOUT, MESSAGE-RATE-TOO-HIGH, QUOTA-EXCEEDED,
    ADMINISTRATIVE-ACTION, USE-ANOTHER-SERVER, CONNECTION-RATE-EXCEEDED, MAXIMUM-CONNECT-TIME,
  }

  /** Whether it makes sense to connect again after the broker gave this reason. */
  static is-temporary code/int -> bool: return TEMPORARY_.contains code

  /** Returns the code that tells the peer about the given $failure. */
  static from-failure failure/any -> int:
    if failure is ViolationError: return failure.code
    if failure is IdentifierError: return CLIENT-ID-NOT-VALID
    if failure is MalformedError: return MALFORMED-PACKET
    if failure is ProtocolError: return PROTOCOL-ERROR
    if failure is CapacityError: return failure.cause == "packet bytes" ? PACKET-TOO-LARGE : QUOTA-EXCEEDED
    return UNSPECIFIED

/** A violation of the protocol by the peer that has its own reason code. */
class ViolationError extends ProtocolError:
  /** One of the constants in $ReasonCode. */
  code/int
  constructor .code cause/string:
    super cause

/**
An operation or a connection that was rejected with an MQTT 5 reason code.

Either the broker rejected it, or the client knew that the broker would do so.
*/
class ReasonError extends MqttError:
  /** One of the constants in $ReasonCode. */
  code/int
  /** An optional explanation for humans. If it's from the broker, then it can contain any character. */
  message/string?
  /** The broker that should be used instead, if there is one. */
  server-reference/string?

  constructor kind/string .code --properties/Properties?=null --message/string?=null --cause/any=null:
    this.message = message or (properties ? properties[Properties.REASON-STRING] : null)
    server-reference = properties ? properties[Properties.SERVER-REFERENCE] : null
    super kind --cause=cause

  stringify -> string:
    result := "$kind: reason 0x$(%02x code)"
    // The peer must not be able to forge lines of the log.
    if message and (message.to-byte-array.any: it < ' ' or it == 0x7f): result += " (not printable)"
    else if message: result += " ($message)"
    if cause: result += ": $cause"
    return result
