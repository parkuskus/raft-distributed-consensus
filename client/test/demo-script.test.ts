import assert from "node:assert/strict";
import { test } from "node:test";
import { formatResult, parseInput } from "../src/lib/command";

// Every client request of the spec's demo (section 6), written exactly as the spec writes it,
// including the typographic and mixed quotes that come from copying the document.
const DEMO: Array<[line: string, command: string, args: string[]]> = [
  ["ping", "ping", []],
  ['set("1", "A")', "set", ["1", "A"]],
  ['append("1", "BC")', "append", ["1", "BC"]],
  ['set("2", "SI")', "set", ["2", "SI"]],
  ['append("2", "S")', "append", ["2", "S"]],
  ["get(“1”)", "get", ["1"]],
  ["get(“2”)", "get", ["2"]],
  ['set("ruby-chan", "choco-minto")', "set", ["ruby-chan", "choco-minto"]],
  ['append("ruby-chan", "-yori-mo-anata")', "append", ["ruby-chan", "-yori-mo-anata"]],
  ['set("ayumu-chan", "strawberry-flavor")', "set", ["ayumu-chan", "strawberry-flavor"]],
  ['append("ayumu-chan", "-yori-mo-anata")', "append", ["ayumu-chan", "-yori-mo-anata"]],
  ["get(“ruby-chan”)", "get", ["ruby-chan"]],
  ["get(“ayumu-chan”)", "get", ["ayumu-chan"]],
  ['strlen("1")', "strln", ["1"]],
  ['strlen("2")', "strln", ["2"]],
  ['del("1")', "del", ["1"]],
  ['append("2", "TE")', "append", ["2", "TE"]],
  ['append("2", "R")', "append", ["2", "R"]],
  ['set("3", "")', "set", ["3", ""]],
  ['append("3", "UwU")', "append", ["3", "UwU"]],
  ["append(“4”, “Onii-Chan”)", "append", ["4", "Onii-Chan"]],
  ["append(“4”, “Daisuki”)", "append", ["4", "Daisuki"]],
  ['get("2")', "get", ["2"]],
  ['get("3")', "get", ["3"]],
  ["get(“4”)", "get", ["4"]],
  ['set("crocodilo", “bombardino”)', "set", ["crocodilo", "bombardino"]],
  ['set("tung-tung-tung", “sahur”)', "set", ["tung-tung-tung", "sahur"]],
];

for (const [line, command, args] of DEMO) {
  test(`demo request ${line} parses to ${command}(${args.join(", ")})`, () => {
    assert.deepEqual(parseInput(line), { kind: "execute", command, args });
  });
}

test("request_log() from the demo is recognized as the log request", () => {
  assert.deepEqual(parseInput("request_log()"), { kind: "request_log" });
});

// Spec 2.1 #4: get/del print the value in quotes, strln prints the length, writes print OK.
test("results are shown the way the spec's examples print them", () => {
  assert.equal(formatResult("ping", "PONG"), "PONG");
  assert.equal(formatResult("set", "OK"), "OK");
  assert.equal(formatResult("append", "OK"), "OK");
  assert.equal(formatResult("get", "satudua"), '"satudua"');
  assert.equal(formatResult("get", ""), '""');
  assert.equal(formatResult("strln", 7), "7");
  assert.equal(formatResult("del", "satudua"), '"satudua"');
});
