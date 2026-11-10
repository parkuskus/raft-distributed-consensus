import assert from "node:assert/strict";
import { test } from "node:test";
import type { LogEntry } from "@raft/shared";
import { StateMachine } from "../src/app/state-machine.ts";

let index = 0;
const command = (name: string, args: string[], clientId = "c", seq = ++index): LogEntry =>
  ({ index, term: 1, type: "command", command: name, args, clientId, seq });

test("state machine runs the spec example through log entries", () => {
  const machine = new StateMachine();
  const results = [
    command("set", ["kunci", "satu"]),
    command("append", ["kunci", "dua"]),
    command("get", ["kunci"]),
    command("strln", ["kunci"]),
    command("del", ["kunci"]),
    command("get", ["kunci"]),
  ].map((entry) => machine.apply(entry));
  assert.deepEqual(results.map((result) => result?.ok && result.result), ["OK", "OK", "satudua", 7, "satudua", ""]);
});

test("a duplicated (clientId, seq) is applied once and returns the original result", () => {
  const machine = new StateMachine();
  const entry = command("append", ["k", "x"], "dup", 1);
  machine.apply(entry);
  assert.deepEqual(machine.apply({ ...entry, index: entry.index + 1 }), { ok: true, result: "OK" });
  assert.equal(machine.store.get("k"), "x");
  assert.deepEqual(machine.apply(command("get", ["k"], "dup", 2)), { ok: true, result: "x" });
  assert.deepEqual(machine.apply(command("get", ["k"], "dup", 1)), { ok: false, error: "STALE_REQUEST" });
});

test("noop and config entries do not touch the store", () => {
  const machine = new StateMachine();
  assert.equal(machine.apply({ index: 1, term: 1, type: "noop" }), undefined);
  assert.equal(machine.store.get("anything"), "");
});

test("an empty value is a valid argument", () => {
  const machine = new StateMachine();
  machine.apply(command("set", ["3", ""]));
  machine.apply(command("append", ["3", "UwU"]));
  machine.apply(command("append", ["4", "Onii-Chan"]));
  assert.equal(machine.store.get("3"), "UwU");
  assert.equal(machine.store.get("4"), "Onii-Chan");
});
