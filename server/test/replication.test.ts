import assert from "node:assert/strict";
import { test } from "node:test";
import type { LogEntry } from "@raft/shared";
import { checkPrevLog, entriesAreWellFormed, mergeEntries, nextCommitIndex } from "../src/raft/replication.ts";

const log = (...terms: number[]): LogEntry[] =>
  terms.map((term, offset) => ({ index: offset + 1, term, type: "noop" }));

test("prevLog check accepts an empty prefix and a matching entry", () => {
  assert.deepEqual(checkPrevLog([], 0, 0, 0), { ok: true });
  assert.deepEqual(checkPrevLog(log(1, 2), 0, 2, 2), { ok: true });
});

test("prevLog check hints the Follower log length when entries are missing", () => {
  assert.deepEqual(checkPrevLog(log(1), 0, 4, 1), { ok: false, hint: 1 });
});

test("prevLog check skips the whole conflicting term but never below commitIndex", () => {
  // Follower has stale term-2 entries at 3..5; Leader's entry at 5 has term 3.
  assert.deepEqual(checkPrevLog(log(1, 1, 2, 2, 2), 0, 5, 3), { ok: false, hint: 2 });
  assert.deepEqual(checkPrevLog(log(2, 2, 2), 2, 3, 3), { ok: false, hint: 2 });
});

test("mergeEntries appends new entries and keeps the same array when nothing changes", () => {
  const current = log(1, 1);
  assert.equal(mergeEntries(current, log(1, 1).slice(1)), current);
  assert.deepEqual(mergeEntries(current, [{ index: 3, term: 2, type: "noop" }]), log(1, 1, 2));
});

test("mergeEntries truncates the conflicting suffix of the Follower log", () => {
  const leaderEntries: LogEntry[] = [{ index: 2, term: 3, type: "noop" }];
  assert.deepEqual(mergeEntries(log(1, 2, 2, 2), leaderEntries), log(1, 3));
});

test("mergeEntries does not truncate when a delayed AppendEntries carries an already-held prefix", () => {
  const current = log(1, 1, 1);
  assert.equal(mergeEntries(current, log(1, 1).slice(1)), current);
});

test("entries must be contiguous after prevLogIndex with non-decreasing terms within the Leader term", () => {
  assert.equal(entriesAreWellFormed(log(1, 1, 2).slice(1), 1, 1, 2), true);
  assert.equal(entriesAreWellFormed([{ index: 3, term: 1, type: "noop" }], 1, 1, 1), false);
  assert.equal(entriesAreWellFormed([{ index: 2, term: 1, type: "noop" }], 1, 2, 2), false);
  assert.equal(entriesAreWellFormed([{ index: 2, term: 3, type: "noop" }], 1, 1, 2), false);
});

test("commitIndex advances to the highest index replicated on a majority (floor(n/2)+1)", () => {
  const voters = ["a", "b", "c", "d"];
  const match: Record<string, number> = { a: 4, b: 3, c: 2, d: 0 };
  // 3 of 4 voters hold index 2; only 2 of 4 hold index 3.
  assert.equal(nextCommitIndex(log(1, 1, 1, 1), 0, 1, voters, (id) => match[id]), 2);
});

test("commitIndex never commits an older-term entry by counting replicas", () => {
  const voters = ["a", "b", "c"];
  const everyone = () => 2;
  assert.equal(nextCommitIndex(log(1, 1), 0, 2, voters, everyone), 0);
  assert.equal(nextCommitIndex(log(1, 1, 2), 0, 2, voters, everyone), 0);
  assert.equal(nextCommitIndex(log(1, 1, 2), 0, 2, voters, () => 3), 3);
});

test("compacted prefix uses absolute indexes for match, merge, and quorum commit", () => {
  const suffix: LogEntry[] = [{ index: 6, term: 3, type: "noop" }, { index: 7, term: 4, type: "noop" }];
  assert.deepEqual(checkPrevLog(suffix, 5, 5, 2, 5, 2), { ok: true });
  assert.deepEqual(checkPrevLog(suffix, 5, 4, 2, 5, 2), { ok: false, hint: 5 });
  assert.deepEqual(checkPrevLog(suffix, 5, 7, 3, 5, 2), { ok: false, hint: 6 });
  assert.deepEqual(mergeEntries(suffix, [{ index: 7, term: 5, type: "noop" }], 5),
    [suffix[0], { index: 7, term: 5, type: "noop" }]);
  assert.equal(nextCommitIndex(suffix, 5, 4, ["a", "b", "c"], (id) => id === "c" ? 5 : 7, undefined, 5), 7);
});
