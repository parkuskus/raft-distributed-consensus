import { createServer, type IncomingMessage, type Server, type ServerResponse } from "node:http";
import type {
  AppendEntriesRequest,
  AppendEntriesResponse,
  AdmitLearnerRequest,
  AdmitLearnerResponse,
  ClusterChangeRequest,
  ClusterChangeResponse,
  ClientResponse,
  ExecuteRequest,
  InstallSnapshotRequest,
  InstallSnapshotResponse,
  NodeAddress,
  NodeStatusResponse,
  RequestLogResponse,
  RequestVoteRequest,
  RequestVoteResponse,
} from "@raft/shared";
import { isAdmitLearnerRequest, isExecuteRequest, isInstallSnapshotRequest, isLogEntry } from "@raft/shared";

type MaybePromise<T> = T | Promise<T>;
export type HttpHandlers = {
  admitLearner?: (request: AdmitLearnerRequest) => MaybePromise<AdmitLearnerResponse>;
  appendEntries: (request: AppendEntriesRequest) => MaybePromise<AppendEntriesResponse>;
  installSnapshot?: (request: InstallSnapshotRequest) => MaybePromise<InstallSnapshotResponse>;
  requestVote: (request: RequestVoteRequest) => MaybePromise<RequestVoteResponse>;
  execute: (request: ExecuteRequest) => MaybePromise<ClientResponse<unknown>>;
  requestLog: () => MaybePromise<RequestLogResponse>;
  status?: () => MaybePromise<NodeStatusResponse>;
  join: (request: ClusterChangeRequest) => MaybePromise<ClusterChangeResponse>;
  add: (request: ClusterChangeRequest) => MaybePromise<ClusterChangeResponse>;
  remove: (request: ClusterChangeRequest) => MaybePromise<ClusterChangeResponse>;
};

type Route = {
  method: "GET" | "POST";
  validate?: (body: unknown) => boolean;
  handle: (body: unknown) => MaybePromise<unknown>;
};

const isRecord = (value: unknown): value is Record<string, unknown> =>
  typeof value === "object" && value !== null && !Array.isArray(value);
const isInteger = (value: unknown) => Number.isSafeInteger(value) && Number(value) >= 0;
const isString = (value: unknown) => typeof value === "string" && value.length > 0;
const isAddress = (value: unknown): value is NodeAddress =>
  isRecord(value) && isString(value.id) && isString(value.host) &&
  Number.isInteger(value.port) && Number(value.port) > 0 && Number(value.port) <= 65535;
const validators: Record<string, (body: unknown) => boolean> = {
  appendEntries: (body) => isRecord(body) && isInteger(body.term) && isString(body.leaderId) &&
    isInteger(body.prevLogIndex) && isInteger(body.prevLogTerm) &&
    Array.isArray(body.entries) && body.entries.every(isLogEntry) && isInteger(body.leaderCommit),
  requestVote: (body) => isRecord(body) && isInteger(body.term) && isString(body.candidateId) &&
    isInteger(body.lastLogIndex) && isInteger(body.lastLogTerm),
  execute: isExecuteRequest,
  clusterChange: (body) => isRecord(body) && isAddress(body.address) &&
    (body.learner === undefined || typeof body.learner === "boolean") &&
    (body.admissionIndex === undefined || (isInteger(body.admissionIndex) && Number(body.admissionIndex) > 0)),
};

const corsOrigins = new Set(["http://localhost:5173", "http://127.0.0.1:5173"]);
const maxBodyBytes = 1024 * 1024;

function sendJson(response: ServerResponse, status: number, body: unknown) {
  response.writeHead(status, { "content-type": "application/json; charset=utf-8" });
  response.end(JSON.stringify(body));
}

async function readJson(request: IncomingMessage, limit = maxBodyBytes): Promise<unknown> {
  let size = 0;
  const chunks: Buffer[] = [];
  for await (const chunk of request) {
    size += chunk.length;
    if (size > limit) throw new Error("BODY_TOO_LARGE");
    chunks.push(chunk);
  }
  return JSON.parse(Buffer.concat(chunks).toString("utf8"));
}

export function createHttpServer(handlers: HttpHandlers): Server {
  const routes: Record<string, Route> = {
    "POST /raft/append-entries": {
      method: "POST", validate: validators.appendEntries,
      handle: (body) => handlers.appendEntries(body as AppendEntriesRequest),
    },
    "POST /raft/request-vote": {
      method: "POST", validate: validators.requestVote,
      handle: (body) => handlers.requestVote(body as RequestVoteRequest),
    },
    "POST /client/execute": {
      method: "POST", validate: validators.execute,
      // The demo script says strlen while the spec says strln; both run the same command.
      handle: (body) => {
        const request = body as ExecuteRequest;
        if (String(request.command) === "strlen") {
          return handlers.execute({ ...(request as Extract<ExecuteRequest, { args: string[] }>), command: "strln" });
        }
        return handlers.execute(request);
      },
    },
    "GET /client/request-log": {
      method: "GET", handle: () => handlers.requestLog(),
    },
    "POST /cluster/join": {
      method: "POST", validate: validators.clusterChange,
      handle: (body) => handlers.join(body as ClusterChangeRequest),
    },
    "POST /cluster/add": {
      method: "POST", validate: validators.clusterChange,
      handle: (body) => handlers.add(body as ClusterChangeRequest),
    },
    "POST /cluster/remove": {
      method: "POST", validate: validators.clusterChange,
      handle: (body) => handlers.remove(body as ClusterChangeRequest),
    },
  };
  if (handlers.status) routes["GET /client/status"] = {
    method: "GET",
    handle: () => handlers.status!(),
  };
  if (handlers.admitLearner) routes["POST /raft/admit-learner"] = {
    method: "POST", validate: isAdmitLearnerRequest,
    handle: (body) => handlers.admitLearner!(body as AdmitLearnerRequest),
  };
  if (handlers.installSnapshot) routes["POST /raft/install-snapshot"] = {
    method: "POST", validate: isInstallSnapshotRequest,
    handle: (body) => handlers.installSnapshot!(body as InstallSnapshotRequest),
  };

  return createServer(async (request, response) => {
    const origin = request.headers.origin;
    if (origin && corsOrigins.has(origin)) {
      response.setHeader("access-control-allow-origin", origin);
      response.setHeader("vary", "Origin");
      response.setHeader("access-control-allow-methods", "GET, POST, OPTIONS");
      response.setHeader("access-control-allow-headers", "content-type");
    }
    if (request.method === "OPTIONS") {
      response.writeHead(origin && corsOrigins.has(origin) ? 204 : 403).end();
      return;
    }

    const route = routes[`${request.method} ${new URL(request.url ?? "/", "http://localhost").pathname}`];
    if (!route) {
      sendJson(response, 404, { ok: false, error: "NOT_FOUND" });
      return;
    }
    if (route.method === "POST" && !request.headers["content-type"]?.toLowerCase().startsWith("application/json")) {
      sendJson(response, 400, { ok: false, error: "BAD_REQUEST" });
      return;
    }

    let body: unknown;
    try {
      // shortcut: snapshots are capped at 16 MiB, use chunked transfer for larger stores.
      body = route.method === "POST"
        ? await readJson(request, route === routes["POST /raft/install-snapshot"] ? 16 * maxBodyBytes : maxBodyBytes)
        : undefined;
    } catch (error) {
      const tooLarge = error instanceof Error && error.message === "BODY_TOO_LARGE";
      sendJson(response, tooLarge ? 413 : 400, {
        ok: false,
        error: tooLarge ? "PAYLOAD_TOO_LARGE" : "BAD_REQUEST",
      });
      return;
    }
    if (route.validate && !route.validate(body)) {
      sendJson(response, 400, { ok: false, error: "BAD_REQUEST" });
      return;
    }
    try {
      sendJson(response, 200, await route.handle(body));
    } catch {
      sendJson(response, 500, { ok: false, error: "INTERNAL_ERROR" });
    }
  });
}
