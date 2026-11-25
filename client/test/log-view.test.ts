import assert from "node:assert/strict";
import { test } from "node:test";
import { formatLogSummary } from "../src/lib/command";

test("compacted log summary distinguishes an empty retained suffix from empty history", () => {
  assert.equal(formatLogSummary({ snapshotIndex: 256, snapshotTerm: 3, commitIndex: 256, log: [] }),
    "0 retained entries, compacted through #256 (term 3), commitIndex 256");
  assert.equal(formatLogSummary({ snapshotIndex: 0, snapshotTerm: 0, commitIndex: 0, log: [] }),
    "0 retained entries, compacted through #0 (term 0), commitIndex 0");
});
