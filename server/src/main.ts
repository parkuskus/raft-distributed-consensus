import { logAction } from "./raft/logger.js";
import { loadState } from "./raft/state-store.js";

const statePath = process.env.RAFT_STATE_PATH ?? "data/raft-state.json";
const state = loadState(statePath);

logAction(
  { id: "node-1", host: "127.0.0.1", port: 7001 },
  "FOLLOWER",
  `Server scaffold ready (term ${state.currentTerm}); HTTP and Raft lifecycle are not connected yet.`,
);
