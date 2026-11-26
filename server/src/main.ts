import { once } from "node:events";
import { createHttpServer } from "./http/server.js";
import { RaftNode } from "./raft/raft-node.js";
import { readTimingConfig } from "./timing-config.js";
import { readStartupConfig, joinCluster } from "./startup.js";
import { logAction } from "./raft/logger.js";

const { address, nodes, contact, statePath, learner, joinOnStart } = readStartupConfig(process.env, process.argv.slice(2));
const timing = readTimingConfig(process.env);

const raft = new RaftNode({
  address,
  nodes,
  statePath, learner,
  ...timing,
});
const server = createHttpServer({
  admitLearner: (request) => raft.handleAdmitLearner(request),
  appendEntries: (request) => raft.handleAppendEntries(request),
  installSnapshot: (request) => raft.handleInstallSnapshot(request),
  requestVote: (request) => raft.handleRequestVote(request),
  execute: (request) => raft.execute(request),
  requestLog: () => raft.requestLog(),
  status: () => raft.status(),
  join: (request) => raft.join(request),
  add: (request) => raft.add(request),
  remove: (request) => raft.remove(request),
});

server.listen(address.port, address.host);
await once(server, "listening");
await raft.start();
const joining = new AbortController();
if (contact && joinOnStart) void joinCluster(raft, contact, joining.signal).catch((error) => logAction(address, raft.role, String(error)));

const shutdown = () => {
  joining.abort();
  raft.stop();
  server.close();
  server.closeAllConnections();
};
process.once("SIGINT", shutdown);
process.once("SIGTERM", shutdown);
