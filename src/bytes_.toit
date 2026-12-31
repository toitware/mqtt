// Copyright (C) 2026 Toit contributors.
// Use of this source code is governed by an MIT-style license that can be
// found in the LICENSE file.

import io
import .errors

/** The largest value of a variable byte integer. */
MAX-VARINT ::= 0xfff_ffff

write-varint buffer/io.Buffer value/int -> none:
  while value > 0x7f:
    buffer.write-byte (value & 0x7f) | 0x80
    value >>= 7
  buffer.write-byte value

/** Writes a string, or binary data, after its size. */
write-data buffer/io.Buffer data/io.Data -> none:
  // The size would be truncated.
  if data.byte-size > 0xffff: throw "data too long"
  buffer.big-endian.write-uint16 data.byte-size
  buffer.write data

/**
A cursor over the body of a packet.

Reading beyond the end throws, so that a truncated field never looks like a valid one.
*/
class Bytes:
  bytes_/ByteArray
  offset_/int := 0

  constructor .bytes_:

  remaining -> int: return bytes_.size - offset_
  is-empty -> bool: return remaining == 0

  /** Whether the next bytes are the $prefix. Doesn't consume them. */
  starts-with prefix/ByteArray -> bool:
    return remaining >= prefix.size and bytes_[offset_..offset_ + prefix.size] == prefix

  /** Returns a view on the next $size bytes. */
  read size/int -> ByteArray:
    if size > remaining: throw (MalformedError "truncated packet")
    start := offset_
    offset_ += size
    return bytes_[start..offset_]

  /** Returns a view on all remaining bytes. */
  rest -> ByteArray: return read remaining

  uint8 -> int: return (read 1)[0]
  uint16 -> int: return io.BIG-ENDIAN.uint16 (read 2) 0
  uint32 -> int: return io.BIG-ENDIAN.uint32 (read 4) 0
  /** Returns a copy, since the data might be kept for much longer than the packet. */
  data -> ByteArray: return (read uint16).copy

  text -> string:
    result := (read uint16).to-string
    if result.contains "\u0000": throw (MalformedError "NUL in string")
    return result

  /** Reads a variable byte integer. It must have the shortest possible encoding. */
  varint -> int:
    result := 0
    4.repeat: | index/int |
      byte := uint8
      result |= (byte & 0x7f) << (7 * index)
      if byte & 0x80 == 0:
        if index > 0 and byte == 0: throw (MalformedError "non-minimal length")
        return result
    throw (MalformedError "variable byte integer exceeds four bytes")
