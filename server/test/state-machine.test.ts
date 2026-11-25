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

test("reusing a clientId/seq with another command or arguments is a conflict", () => {
  const machine = new StateMachine();
  const original = command("append", ["k", "x"], "dup", 1);
  assert.deepEqual(machine.apply(original), { ok: true, result: "OK" });

  for (const [name, args] of [
    ["append", ["k", "y"]],
    ["append", ["other", "x"]],
    ["set", ["k", "x"]],
  ] as const) {
    assert.deepEqual(machine.apply(command(name, [...args], "dup", 1)),
      { ok: false, error: "REQUEST_CONFLICT" });
    assert.equal(machine.store.get("k"), "x");
    assert.equal(machine.store.get("other"), "");
    // A conflict must not replace the original request or its result in the session.
    assert.deepEqual(machine.apply({ ...original, index: original.index + 10 }), { ok: true, result: "OK" });
  }
});

test("replaying committed entries restores the original payload and cached result", () => {
  const entries = [
    command("set", ["k", "original"], "seed", 1),
    command("del", ["k"], "dup", 1),
    command("get", ["k"], "dup", 1),
  ];
  const replayed = new StateMachine();
  const results = entries.map((entry) => replayed.apply(entry));

  assert.deepEqual(results, [
    { ok: true, result: "OK" },
    { ok: true, result: "original" },
    { ok: false, error: "REQUEST_CONFLICT" },
  ]);
  assert.deepEqual(replayed.apply(command("del", ["k"], "dup", 1)), { ok: true, result: "original" });
  assert.equal(replayed.store.get("k"), "");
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

test("transaction applies ordered writes once and caches the entire result", () => {
  const machine = new StateMachine();
  const entry: LogEntry = { index: 1, term: 1, type: "transaction", clientId: "tx", seq: 1,
    operations: [{ command: "set", args: ["k", ""] }, { command: "append", args: ["k", "x"] },
      { command: "del", args: ["k"] }] };
  assert.deepEqual(machine.apply(entry), { ok: true, result: ["OK", "OK", "x"] });
  assert.equal(machine.store.get("k"), "");
  assert.deepEqual(machine.apply({ ...entry, index: 2 }), { ok: true, result: ["OK", "OK", "x"] });
  assert.deepEqual(machine.apply({ ...entry, index: 3, operations: [{ command: "set", args: ["k", "bad"] }] }),
    { ok: false, error: "REQUEST_CONFLICT" });
  assert.deepEqual(machine.apply({ index: 5, term: 1, type: "command", command: "del", args: ["k"],
    clientId: "tx", seq: 1 }), { ok: false, error: "REQUEST_CONFLICT" });
  assert.deepEqual(machine.apply({ ...entry, index: 4, seq: 0 }), { ok: false, error: "STALE_REQUEST" });
  assert.equal(machine.store.get("k"), "");
});

test("snapshot restores key values and complete transaction deduplication", () => {
  const original = new StateMachine();
  const entry: LogEntry = { index: 1, term: 1, type: "transaction", clientId: "c", seq: 2,
    operations: [{ command: "set", args: ["k", "a"] }, { command: "append", args: ["k", "b"] }] };
  assert.deepEqual(original.apply(entry), { ok: true, result: ["OK", "OK"] });
  const recovered = new StateMachine();
  recovered.restoreSnapshot(original.exportSnapshot());
  assert.equal(recovered.store.get("k"), "ab");
  assert.deepEqual(recovered.apply({ ...entry, index: 2 }), { ok: true, result: ["OK", "OK"] });
  assert.deepEqual(recovered.apply({ ...entry, index: 3, operations: [{ command: "del", args: ["k"] }] }),
    { ok: false, error: "REQUEST_CONFLICT" });
  assert.equal(recovered.store.get("k"), "ab");
});
