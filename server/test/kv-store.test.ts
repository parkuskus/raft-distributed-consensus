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
