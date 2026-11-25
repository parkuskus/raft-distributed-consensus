import assert from "node:assert/strict";
import { test } from "node:test";
import { formatCommand, formatResult, parseInput, parseTransaction } from "../src/lib/command";

test("shell form parses commands, quoted values, and empty strings", () => {
  assert.deepEqual(parseInput("ping"), { kind: "execute", command: "ping", args: [] });
  assert.deepEqual(parseInput("set kunci satu"), { kind: "execute", command: "set", args: ["kunci", "satu"] });
  assert.deepEqual(parseInput('set 3 ""'), { kind: "execute", command: "set", args: ["3", ""] });
  assert.deepEqual(parseInput('append k "a b"'), { kind: "execute", command: "append", args: ["k", "a b"] });
});

test("call form accepts the demo syntax including typographic quotes", () => {
  assert.deepEqual(parseInput('set("1", "A")'), { kind: "execute", command: "set", args: ["1", "A"] });
  assert.deepEqual(parseInput('set("3", "")'), { kind: "execute", command: "set", args: ["3", ""] });
  assert.deepEqual(parseInput("get(“1”)"), { kind: "execute", command: "get", args: ["1"] });
  assert.deepEqual(parseInput('append("ruby-chan", "-yori-mo-anata")'),
    { kind: "execute", command: "append", args: ["ruby-chan", "-yori-mo-anata"] });
  assert.deepEqual(parseInput("ping()"), { kind: "execute", command: "ping", args: [] });
});

test("strlen is accepted as an alias of strln", () => {
  assert.deepEqual(parseInput('strlen("1")'), { kind: "execute", command: "strln", args: ["1"] });
  assert.deepEqual(parseInput("STRLN 1"), { kind: "execute", command: "strln", args: ["1"] });
});

test("request_log is recognized in both forms", () => {
  assert.deepEqual(parseInput("request_log()"), { kind: "request_log" });
  assert.deepEqual(parseInput("request-log"), { kind: "request_log" });
  assert.equal(parseInput("request_log x").kind, "error");
});

test("wrong arity, unknown commands, and broken quoting are rejected", () => {
  assert.equal(parseInput("set onlykey").kind, "error");
  assert.equal(parseInput("get").kind, "error");
  assert.equal(parseInput("ping extra").kind, "error");
  assert.equal(parseInput("drop 1").kind, "error");
  assert.equal(parseInput('set "1 A').kind, "error");
  assert.equal(parseInput('set("1",, "A")').kind, "error");
  assert.equal(parseInput("").kind, "error");
});

test("results are formatted like the reference examples", () => {
  assert.equal(formatResult("get", "satudua"), '"satudua"');
  assert.equal(formatResult("del", ""), '""');
  assert.equal(formatResult("strln", 7), "7");
  assert.equal(formatResult("set", "OK"), "OK");
  assert.equal(formatResult("ping", "PONG"), "PONG");
  assert.equal(formatCommand("set", ["3", ""]), 'set "3" ""');
});

test("transaction parser accepts ordered writes and rejects a malformed middle line", () => {
  assert.deepEqual(parseTransaction('set("k", "")\nappend k "x"\ndel k'), {
    kind: "transaction", operations: [
      { command: "set", args: ["k", ""] }, { command: "append", args: ["k", "x"] },
      { command: "del", args: ["k"] },
    ],
  });
  assert.deepEqual(parseTransaction('set k x\nget k\nappend k y'),
    { kind: "error", message: "line 2 must be set, append, or del" });
  assert.equal(parseTransaction(" \n ").kind, "error");
});
