import assert from "node:assert/strict";
import { mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test } from "node:test";
import { loadState, saveState, type RaftPersistentState } from "../src/raft/state-store.ts";

function withTempDirectory(run: (directory: string) => void) {
  const directory = mkdtempSync(join(tmpdir(), "raft-state-test-"));
  try {
    run(directory);
  } finally {
    rmSync(directory, { recursive: true, force: true });
  }
}

test("missing state file returns the initial Raft state", () => {
  withTempDirectory((directory) => {
    assert.deepEqual(loadState(join(directory, "state.json")), {
      currentTerm: 0,
      votedFor: null,
      log: [],
      commitIndex: 0,
    });
  });
});

test("save and load preserve term, vote, log, and commit index", () => {
  withTempDirectory((directory) => {
    const path = join(directory, "state.json");
    const state: RaftPersistentState = {
      currentTerm: 9,
      votedFor: "node-2",
      log: [
        {
          index: 1,
          term: 8,
          type: "command",
          command: "set",
          args: ["key", "value"],
          clientId: "client-a",
          seq: 3,
        },
      ],
      commitIndex: 1,
    };

    saveState(path, state);

    assert.deepEqual(loadState(path), state);

    const updated = { ...state, currentTerm: 10, votedFor: "node-3" };
    saveState(path, updated);
    assert.deepEqual(loadState(path), updated);
  });
});

test("save creates missing parent directories for the state file", () => {
  withTempDirectory((directory) => {
    const path = join(directory, "data", "node-1", "state.json");
    const state: RaftPersistentState = {
      currentTerm: 1,
      votedFor: null,
      log: [],
      commitIndex: 0,
    };

    saveState(path, state);

    assert.deepEqual(loadState(path), state);
  });
});

test("corrupt or structurally invalid state is rejected", () => {
  withTempDirectory((directory) => {
    const path = join(directory, "state.json");
    writeFileSync(path, "{truncated");
    assert.throws(() => loadState(path));

    writeFileSync(path, JSON.stringify({ currentTerm: "bad" }));
    assert.throws(() => loadState(path), /Invalid Raft state/);
  });
});

test("state with committed entries missing from its log is rejected", () => {
  withTempDirectory((directory) => {
    const path = join(directory, "state.json");
    writeFileSync(path, JSON.stringify({
      currentTerm: 2,
      votedFor: null,
      log: [],
      commitIndex: 1,
    }));

    assert.throws(() => loadState(path), /Invalid Raft state/);
  });
});

test("state with non-contiguous log indexes is rejected", () => {
  withTempDirectory((directory) => {
    const path = join(directory, "state.json");
    const entry = (index: number, term: number) => ({ index, term, type: "noop" });
    const base = { currentTerm: 2, votedFor: null, commitIndex: 0 };
    writeFileSync(path, JSON.stringify({ ...base, log: [entry(2, 1)] }));
    assert.throws(() => loadState(path), /Invalid Raft state/);
  });
});

test("state with a log entry from a future term is rejected", () => {
  withTempDirectory((directory) => {
    const path = join(directory, "state.json");
    const base = { currentTerm: 2, votedFor: null, commitIndex: 0 };
    const logEntry = { index: 1, term: 3, type: "noop" };
    writeFileSync(path, JSON.stringify({ ...base, log: [logEntry] }));
    assert.throws(() => loadState(path), /Invalid Raft state/);
  });
});

test("durable snapshot retains an absolute suffix and rejects missing or malformed snapshot", () => {
  withTempDirectory((directory) => {
    const path = join(directory, "state.json");
    const base = { currentTerm: 3, votedFor: null, commitIndex: 3,
      log: [{ index: 4, term: 3, type: "noop" as const }] };
    const snapshot = { values: [["k", "value"]], sessions: [] };
    const voters = [{ id: "n", host: "127.0.0.1", port: 7001 }];
    const state = { ...base, initialNodes: voters, snapshotIndex: 3, snapshotTerm: 2, snapshot,
      snapshotConfiguration: { phase: "final" as const, voters } };
    saveState(path, state);
    assert.deepEqual(loadState(path), state);
    for (const broken of [{ ...state, snapshot: undefined }, { ...state, snapshotIndex: 5 },
      { ...state, snapshotTerm: 4 }, { ...state, snapshot: { values: [["k", 2]], sessions: [] } }]) {
      writeFileSync(path, JSON.stringify(broken));
      assert.throws(() => loadState(path), /Invalid Raft state/);
    }
  });
});
