import assert from "node:assert/strict";
import { createServer, type Server } from "node:http";
import { once } from "node:events";
import { test } from "node:test";

const leader = { id: "node-1", host: "127.0.0.1", port: 7001 };

function handlers(overrides: Record<string, unknown> = {}) {
  return {
    appendEntries: async () => ({ term: 2, success: true, matchIndex: 0 }),
    requestVote: async () => ({ term: 2, voteGranted: false }),
    execute: async () => ({ ok: true, result: "PONG" }),
    requestLog: async () => ({ ok: true, result: { log: [], commitIndex: 0 } }),
    join: async () => ({ ok: true, result: { phase: "learner" } }),
    add: async () => ({ ok: true, result: { phase: "joint" } }),
    remove: async () => ({ ok: true, result: { phase: "final" } }),
    ...overrides,
  };
}

async function withAppServer(
  callback: (baseUrl: string) => Promise<void>,
  routeHandlers = handlers(),
) {
  const { createHttpServer } = await import("../src/http/server.ts");
  const server = createHttpServer(routeHandlers as never);
  server.listen(0, "127.0.0.1");
  await once(server, "listening");
  const address = server.address();
  assert(address && typeof address !== "string");

  try {
    await callback(`http://127.0.0.1:${address.port}`);
  } finally {
    server.close();
    await once(server, "close");
  }
}

async function withRawServer(
  listener: Parameters<typeof createServer>[0],
  callback: (port: number) => Promise<void>,
) {
  const server: Server = createServer(listener);
  server.listen(0, "127.0.0.1");
  await once(server, "listening");
  const address = server.address();
  assert(address && typeof address !== "string");

  try {
    await callback(address.port);
  } finally {
    server.close();
    await once(server, "close");
  }
}

test("POST execute routes valid JSON and returns the handler response", async () => {
  await withAppServer(async (baseUrl) => {
    const response = await fetch(`${baseUrl}/client/execute`, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({
        command: "ping",
        args: [],
        clientId: "client-a",
        seq: 1,
      }),
    });

    assert.equal(response.status, 200);
    assert.deepEqual(await response.json(), { ok: true, result: "PONG" });
  });
});

test("POST execute accepts one transaction and rejects an invalid operation before routing", async () => {
  const seen: unknown[] = [];
  await withAppServer(async (baseUrl) => {
    const post = async (operations: unknown) => {
      const response = await fetch(`${baseUrl}/client/execute`, {
        method: "POST", headers: { "content-type": "application/json" },
        body: JSON.stringify({ command: "transaction", operations, clientId: "client-a", seq: 1 }),
      });
      return [response.status, await response.json()];
    };
    const operations = [{ command: "set", args: ["k", ""] }, { command: "append", args: ["k", "x"] }];
    assert.deepEqual(await post(operations), [200, { ok: true, result: ["OK", "OK"] }]);
    assert.deepEqual(seen, [{ command: "transaction", operations, clientId: "client-a", seq: 1 }]);
    for (const invalid of [[], [{ command: "get", args: ["k"] }], [{ command: "set", args: ["k"] }],
      [{ command: "append", args: ["k", 5] }]]) {
      assert.deepEqual(await post(invalid), [400, { ok: false, error: "BAD_REQUEST" }]);
    }
    assert.equal(seen.length, 1);
  }, handlers({ execute: async (request: unknown) => { seen.push(request); return { ok: true, result: ["OK", "OK"] }; } }));
});

test("InstallSnapshot rejects incomplete or malformed payloads at the HTTP boundary", async () => {
  let handled = 0;
  await withAppServer(async (baseUrl) => {
    for (const body of [{ term: 1, leaderId: "node-1", snapshotIndex: 2, snapshotTerm: 1 },
      { term: 1, leaderId: "node-1", snapshotIndex: -1, snapshotTerm: 1,
        snapshot: { values: [], sessions: [] }, snapshotConfiguration: { phase: "final", voters: [leader] },
        initialNodes: [leader] }]) {
      const response = await fetch(`${baseUrl}/raft/install-snapshot`, {
        method: "POST", headers: { "content-type": "application/json" }, body: JSON.stringify(body),
      });
      assert.equal(response.status, 400);
      assert.deepEqual(await response.json(), { ok: false, error: "BAD_REQUEST" });
    }
    assert.equal(handled, 0);
  }, handlers({ installSnapshot: async () => { handled++; return { term: 1, accepted: true }; } }));
});

test("InstallSnapshot accepts a payload larger than the normal command limit", async () => {
  await withAppServer(async (baseUrl) => {
    const response = await fetch(`${baseUrl}/raft/install-snapshot`, {
      method: "POST", headers: { "content-type": "application/json" },
      body: JSON.stringify({ term: 2, leaderId: leader.id, snapshotIndex: 1, snapshotTerm: 1,
        snapshot: { values: [["key", "x".repeat(1024 * 1024)]], sessions: [] },
        snapshotConfiguration: { phase: "final", voters: [leader] }, initialNodes: [leader] }),
    });
    assert.equal(response.status, 200);
    assert.deepEqual(await response.json(), { term: 2, accepted: true });
  }, handlers({ installSnapshot: async () => ({ term: 2, accepted: true }) }));
});

test("invalid JSON is rejected with a structured 400 response", async () => {
  await withAppServer(async (baseUrl) => {
    const response = await fetch(`${baseUrl}/client/execute`, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: "{invalid",
    });

    assert.equal(response.status, 400);
    assert.deepEqual(await response.json(), {
      ok: false,
      error: "BAD_REQUEST",
    });
  });
});

test("AppendEntries rejects requests missing required fields", async () => {
  await withAppServer(async (baseUrl) => {
    const response = await fetch(`${baseUrl}/raft/append-entries`, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ leaderId: "node-1", entries: [] }),
    });

    assert.equal(response.status, 400);
    assert.deepEqual(await response.json(), {
      ok: false,
      error: "BAD_REQUEST",
    });
  });
});

test("NOT_LEADER response contains the leader address for client redirect", async () => {
  await withAppServer(
    async (baseUrl) => {
      const response = await fetch(`${baseUrl}/client/execute`, {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({
          command: "get",
          args: ["key"],
          clientId: "client-a",
          seq: 2,
        }),
      });

      assert.equal(response.status, 200);
      assert.deepEqual(await response.json(), {
        ok: false,
        error: "NOT_LEADER",
        leader,
      });
    },
    handlers({
      execute: async () => ({ ok: false, error: "NOT_LEADER", leader }),
    }),
  );
});

test("Vite development origin passes CORS preflight", async () => {
  await withAppServer(async (baseUrl) => {
    const response = await fetch(`${baseUrl}/client/execute`, {
      method: "OPTIONS",
      headers: {
        origin: "http://127.0.0.1:5173",
        "access-control-request-method": "POST",
        "access-control-request-headers": "content-type",
      },
    });

    assert.equal(response.status, 204);
    assert.equal(
      response.headers.get("access-control-allow-origin"),
      "http://127.0.0.1:5173",
    );
    assert.match(response.headers.get("access-control-allow-methods") ?? "", /POST/);
    assert.match(response.headers.get("access-control-allow-headers") ?? "", /content-type/i);
  });
});

test("rpc returns application errors as valid transport responses", async () => {
  await withRawServer(
    (_request, response) => {
      response.writeHead(200, { "content-type": "application/json" });
      response.end(JSON.stringify({ ok: false, error: "NOT_LEADER", leader }));
    },
    async (port) => {
      const { isExecuteResponse } = await import("@raft/shared");
      const { rpc } = await import("../src/http/rpc-client.ts");
      const result = await rpc(
        { id: "node-1", host: "127.0.0.1", port },
        "POST",
        "/client/execute",
        { command: "get", args: ["key"], clientId: "client-a", seq: 1 },
        isExecuteResponse,
      );

      assert.deepEqual(result, {
        ok: true,
        value: { ok: false, error: "NOT_LEADER", leader },
      });
    },
  );
});

test("rpc distinguishes timeout from an application response", async () => {
  await withRawServer(
    () => {},
    async (port) => {
      const { isRequestLogResponse } = await import("@raft/shared");
      const { rpc } = await import("../src/http/rpc-client.ts");
      const result = await rpc(
        { id: "node-1", host: "127.0.0.1", port },
        "GET",
        "/client/request-log",
        undefined,
        isRequestLogResponse,
        20,
      );

      assert.equal(result.ok, false);
      if (!result.ok) assert.equal(result.error.kind, "timeout");
    },
  );
});

test("rpc reports a non-JSON response as an invalid response", async () => {
  await withRawServer(
    (_request, response) => {
      response.writeHead(200, { "content-type": "text/plain" });
      response.end("not-json");
    },
    async (port) => {
      const { isRequestLogResponse } = await import("@raft/shared");
      const { rpc } = await import("../src/http/rpc-client.ts");
      const result = await rpc(
        { id: "node-1", host: "127.0.0.1", port },
        "GET",
        "/client/request-log",
        undefined,
        isRequestLogResponse,
      );

      assert.equal(result.ok, false);
      if (!result.ok) assert.equal(result.error.kind, "invalid-response");
    },
  );
});

test("rpc rejects valid JSON that does not match the requested response contract", async () => {
  await withRawServer(
    (_request, response) => {
      response.writeHead(200, { "content-type": "application/json" });
      response.end(JSON.stringify({ ok: true }));
    },
    async (port) => {
      const { isRequestLogResponse } = await import("@raft/shared");
      const { rpc } = await import("../src/http/rpc-client.ts");
      const result = await rpc(
        { id: "node-1", host: "127.0.0.1", port },
        "GET",
        "/client/request-log",
        undefined,
        isRequestLogResponse,
      );

      assert.equal(result.ok, false);
      if (!result.ok) assert.equal(result.error.kind, "invalid-response");
    },
  );
});

test("rpc reports connection failures separately from timeouts", async () => {
  const unused = createServer();
  unused.listen(0, "127.0.0.1");
  await once(unused, "listening");
  const address = unused.address();
  assert(address && typeof address !== "string");
  await new Promise<void>((resolve, reject) => {
    unused.close((error) => error ? reject(error) : resolve());
  });

  const { rpc } = await import("../src/http/rpc-client.ts");
  const { isRequestLogResponse } = await import("@raft/shared");
  const result = await rpc(
    { id: "node-1", host: "127.0.0.1", port: address.port },
    "GET",
    "/client/request-log",
    undefined,
    isRequestLogResponse,
  );

  assert.equal(result.ok, false);
  if (!result.ok) assert.equal(result.error.kind, "network");
});
