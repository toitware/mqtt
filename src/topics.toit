// Copyright (C) 2026 Toit contributors.
// Use of this source code is governed by an MIT-style license that can be
// found in the LICENSE file.

/** Validates an MQTT UTF-8 string. */
validate-string value/string --allow-empty/bool=false -> none:
  if (not allow-empty and value.size == 0) or value.size > 0xffff or value.contains "\u0000":
    throw "INVALID_ARGUMENT"

/** Validates a publish topic. */
validate-topic topic/string -> none:
  validate-string topic
  if topic.contains "+" or topic.contains "#": throw "INVALID_ARGUMENT"

/** Validates a subscription filter. */
validate-filter filter/string -> none:
  validate-string filter
  levels := filter.split "/"
  levels.do: | level/string |
    if level.contains "+" and level != "+": throw "INVALID_ARGUMENT"
    if level.contains "#" and level != "#": throw "INVALID_ARGUMENT"
  levels.size.repeat: | index |
    if levels[index] == "#" and index != levels.size - 1: throw "INVALID_ARGUMENT"

/** Matches a validated filter against a validated topic. */
matches filter/string topic/string -> bool:
  if topic.starts-with "\$" and not filter.starts-with "\$": return false
  // The broker calls this function for every subscription and every message, so it
  // doesn't allocate.
  filter-size := filter.size
  topic-size := topic.size
  f := 0
  t := 0
  while true:
    // Both positions are at the start of a level.
    char := f < filter-size ? (filter.at --raw f) : '/'
    if char == '#': return true
    if char == '+':
      f++
      while t < topic-size and (topic.at --raw t) != '/': t++
    else:
      while f < filter-size and t < topic-size:
        char = filter.at --raw f
        if char == '/' or char != (topic.at --raw t): break
        f++
        t++
    // The levels match if both of them end here.
    if f == filter-size: return t == topic-size
    if (filter.at --raw f) != '/': return false
    if t == topic-size:
      // "a/#" also matches "a".
      return f + 2 == filter-size and (filter.at --raw f + 1) == '#'
    if (topic.at --raw t) != '/': return false
    f++
    t++
