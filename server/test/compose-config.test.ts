import assert from "node:assert/strict";
import { spawnSync } from "node:child_process";
import { dirname, resolve } from "node:path";
import { fileURLToPath } from "node:url";
import { test } from "node:test";

test("Compose services resolve the cluster config from the workspace working directory", (context) => {
  const root = resolve(dirname(fileURLToPath(import.meta.url)), "../..");
  const result = spawnSync("docker", ["compose", "config", "--format", "json"], {
    cwd: root,
    encoding: "utf8",
  });
  if (result.error?.code === "ENOENT") {
    context.skip("Docker Compose is unavailable");
    return;
  }
  assert.equal(result.status, 0, result.stderr);
  const config = JSON.parse(result.stdout) as {
    services: Record<string, { environment: Record<string, string> }>;
  };
  for (const id of ["node-1", "node-2", "node-3", "node-4"]) {
    const environment = config.services[id].environment;
    assert.equal(environment.RAFT_CLUSTER_CONFIG, "/app/config/cluster.example.json");
    assert.equal(environment.RAFT_HEARTBEAT_INTERVAL_MS, "500");
    assert.equal(environment.RAFT_RPC_TIMEOUT_MS, "1000");
    assert.equal(environment.RAFT_ELECTION_TIMEOUT_MIN_MS, "2000");
    assert.equal(environment.RAFT_ELECTION_TIMEOUT_MAX_MS, "4000");
  }
});
