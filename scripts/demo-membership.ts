import { randomUUID } from "node:crypto";
import { isNodeAddress, type ClientResponse } from "@raft/shared";
import { isValidEndpoint } from "../client/src/lib/address-book.js";
import { callWithRedirect, executeCall, membershipCall, type Call, type NodeEndpoint } from "../client/src/lib/raft-client.js";

async function main() {
  const [url, removeId, removeHost, removePort, addId, addHost, addPort, ...extra] = process.argv.slice(2);
  const removed = { id: removeId, host: removeHost, port: Number(removePort) };
  const added = { id: addId, host: addHost, port: Number(addPort) };
  if (extra.length > 0 || !url || !isNodeAddress(removed) || !isNodeAddress(added)) {
    throw new Error("Usage: tsx scripts/demo-membership.ts <targetUrl> <removeId> <removeHost> <removePort> <addId> <addHost> <addPort>");
  }
  const origin = new URL(url);
  const configured: unknown = process.env.RAFT_DEMO_NODES ? JSON.parse(process.env.RAFT_DEMO_NODES) :
    [1, 2, 3, 4, 5, 6].map((index) => ({ id: `node-${index}`, url: `${origin.protocol}//${origin.hostname}:${7000 + index}` }));
  if (!Array.isArray(configured) || configured.length === 0 || !configured.every((node) =>
    typeof node?.id === "string" && typeof node?.url === "string" && isValidEndpoint(node))) throw new Error("Invalid RAFT_DEMO_NODES address book");
  const nodes: NodeEndpoint[] = configured;
  const target = nodes.find((node) => new URL(node.url).href === origin.href) ?? { id: "selected", url };
  if (!isValidEndpoint(target)) throw new Error("Invalid target URL");
  const clientId = `membership-demo-${randomUUID()}`;
  console.log(JSON.stringify({ clientId, removed, added }));

  async function send(label: string, call: Call<ClientResponse<unknown>>, membership = false): Promise<unknown> {
    for (let attempt = 1; attempt <= 10; attempt++) {
      const result = await callWithRedirect(target, nodes, call);
      console.log(JSON.stringify({ label, attempt, result }));
      if (result.kind === "answered") {
        if (result.response.ok) {
          const value = result.response.result;
          if (!membership || (typeof value === "object" && value !== null && "phase" in value && value.phase === "final")) return value;
        } else if (!["NO_QUORUM", "CATCHUP_TIMEOUT", "LEARNER_UNAVAILABLE", "INTERNAL_ERROR"].includes(result.response.error)) {
          throw new Error(`${label}: ${result.response.error}`);
        }
      }
      await new Promise((resolve) => setTimeout(resolve, 500));
    }
    throw new Error(`${label}: outcome still unknown; the next data sequence was not sent`);
  }

  // Three jobs start together. Data stays serial within its clientId and retries reuse each payload.
  await Promise.all([
    send("remove member", membershipCall("remove", removed), true),
    send("add member", membershipCall("add", added), true),
    (async () => {
      for (const [index, args] of [["crocodilo", "bombardino"], ["tung-tung-tung", "sahur"]].entries()) {
        const request = { command: "set" as const, args, clientId, seq: index + 1 };
        const result = await send(`set #${request.seq}`, executeCall(request));
        if (result !== "OK") throw new Error(`Unexpected set result: ${JSON.stringify(result)}`);
      }
    })(),
  ]);
  console.log("D-M3 complete: both membership changes committed and both data commands applied.");
}

void main().catch((error) => { console.error(String(error)); process.exitCode = 1; });
