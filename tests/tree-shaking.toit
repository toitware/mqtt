// Copyright (C) 2026 Toit contributors.
// Use of this source code is governed by a Zero-Clause BSD license that can
// be found in the tests/LICENSE file.

import expect show *
import host.directory
import host.file
import host.pipe

/**
Checks that programs that only use MQTT 3.1.1 don't contain code for MQTT 5.

Gets the path of the `toit` executable as argument.
*/

CLIENT ::= """
  main:
    client := mqtt.Client --connector=(mqtt.TcpConnector --host="localhost")
        --options=(mqtt.SessionOptions --client-id="x"
            --last-will=(mqtt.LastWill "will" #[] --qos=0))
    client.start
    client.wait-connected
    (client.subscribe "a").wait
    (client.publish "a" "b").wait
    print client.receive.payload
    (client.unsubscribe "a").wait
    print client.last-connection-error
    client.close
    client.wait-closed
  """

BROKER ::= """
  main:
    broker := server.Broker (mqtt.TcpListener (net.open.tcp-listen 0))
    broker.start
    broker.publish "a" #[] --retain
    broker.expire-sessions
    print broker.stats
    broker.close
    broker.wait-closed
  """

/** The files with code that is only for MQTT 5. */
V5-FILES ::= ["/properties.toit", "/reason.toit", "/wire_v5_.toit", "/v5.toit", "/v5_broker.toit",
    "/authentication.toit", "/shared_subscriptions_.toit", "/topic_aliases_.toit"]

main args:
  toit := args[0]
  expect-equals [] (v5-methods toit "import mqtt" CLIENT)
  expect-equals [] (v5-methods toit "import net\nimport mqtt\nimport mqtt.broker as server" BROKER)
  // Makes sure that this test would find something.
  expect-not (v5-methods toit "import mqtt.v5 as mqtt" CLIENT).is-empty
  expect-not
      (v5-methods toit "import net\nimport mqtt.v5 as mqtt\nimport mqtt.v5-broker as server" BROKER).is-empty

/** Compiles the program, and returns its methods that are for MQTT 5. */
v5-methods toit/string imports/string body/string -> List:
  // The program must be in this directory to find the packages.
  source := "tree-shaking-$(random)-tmp.toit"
  dir := directory.mkdtemp "/tmp/mqtt-tree-shaking-"
  defer:
    if file.is-file source: file.delete source
    directory.rmdir --recursive dir
  file.write-contents --path=source "$imports\n$body"
  snapshot := "$dir/program.snapshot"
  pipe.run-program [toit, "compile", "--snapshot", "-o", snapshot, source]
  methods := (pipe.backticks [toit, "tool", "snapshot", "method-sizes", snapshot]).split "\n"
  return methods.filter: | line/string | V5-FILES.any: line.ends-with it
