import assert from "node:assert/strict";
import { test } from "node:test";
import { KVStore } from "../src/app/kv-store.ts";

test("KVStore implements the complete service example", () => {
  const store = new KVStore();

  assert.equal(store.set("kunci", "satu"), "OK");
  assert.equal(store.append("kunci", "dua"), "OK");
  assert.equal(store.get("kunci"), "satudua");
  assert.equal(store.strln("kunci"), 7);
  assert.equal(store.del("kunci"), "satudua");
  assert.equal(store.get("kunci"), "");
});

test("set overwrites an existing value", () => {
  const store = new KVStore();
  store.set("key", "old");

  assert.equal(store.set("key", "new"), "OK");
  assert.equal(store.get("key"), "new");
});

test("missing keys return empty values and delete is safe", () => {
  const store = new KVStore();

  assert.equal(store.get("missing"), "");
  assert.equal(store.del("missing"), "");
});

test("append initializes a missing key", () => {
  const store = new KVStore();

  assert.equal(store.append("new", "value"), "OK");
  assert.equal(store.get("new"), "value");
});

test("empty values are preserved", () => {
  const store = new KVStore();
  store.set("empty", "value");

  assert.equal(store.set("empty", ""), "OK");
  assert.equal(store.get("empty"), "");
  assert.equal(store.append("empty", ""), "OK");
  assert.equal(store.get("empty"), "");
});

test("strln returns zero for a missing key", () => {
  assert.equal(new KVStore().strln("missing"), 0);
});

test("strln counts Unicode code points instead of UTF-16 code units", () => {
  const store = new KVStore();
  store.set("emoji", "A😀e\u0301");

  assert.equal(store.strln("emoji"), 4);
});

test("ping returns PONG", () => {
  assert.equal(new KVStore().ping(), "PONG");
});

// Values are what the demo script in the spec (section 6) must print, step by step.
test("demo script sequence produces the values the spec expects at every step", () => {
  const store = new KVStore();
  // Log Replication demo
  store.set("1", "A");
  store.append("1", "BC");
  store.set("2", "SI");
  store.append("2", "S");
  assert.equal(store.get("1"), "ABC");
  assert.equal(store.get("2"), "SIS");
  // Leader Election demo
  assert.equal(store.strln("1"), 3);
  assert.equal(store.strln("2"), 3);
  assert.equal(store.del("1"), "ABC");
  store.append("2", "TE");
  store.append("2", "R");
  assert.equal(store.set("3", ""), "OK");
  store.append("3", "UwU");
  store.append("4", "Onii-Chan");
  store.append("4", "Daisuki");
  assert.equal(store.get("1"), "");
  assert.equal(store.get("2"), "SISTER");
  assert.equal(store.get("3"), "UwU");
  assert.equal(store.get("4"), "Onii-ChanDaisuki");
});

test("append adds to the end of the existing value, never the start", () => {
  const store = new KVStore();
  store.set("k", "head");
  store.append("k", "-tail");
  assert.equal(store.get("k"), "head-tail");
});

test("del removes the key: a second del and a later get both return empty", () => {
  const store = new KVStore();
  store.set("k", "v");
  assert.equal(store.del("k"), "v");
  assert.equal(store.del("k"), "");
  assert.equal(store.strln("k"), 0);
});
