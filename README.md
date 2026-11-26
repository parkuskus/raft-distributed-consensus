# IF3130 Raft Distributed Key-Value Store

## Overview

A distributed in-memory key-value store built with TypeScript and Node.js. It uses the Raft consensus protocol to coordinate a cluster of servers, replicate client commands, and remain available when a node fails, provided a quorum is available. The project includes a React web client and a Docker Compose setup for running a four-node cluster.

## Features

- Raft heartbeats and randomized leader election.
- Replicated logs with majority-quorum commits and read barriers.
- Ordered write transactions containing `set`, `append`, and `del` in one committed log entry.
- Key-value commands include `ping`, `get`, `set`, `strln`, `del`, and `append`. The client also accepts `strlen` as an alias for `strln`.
- Client-side redirects from followers to the known leader, with safe retries using client IDs and sequence numbers.
- A live web monitor shows node roles, leader/quorum status, terms, committed indexes, and recent heartbeats.
- Membership changes use learner admission and joint consensus. Nodes can be added or removed after the cluster starts.
- Persistent Raft state per node, allowing restart and log catch-up.
- Durable log compaction with snapshots and snapshot transfer to lagging nodes.
- Terminal logs for node activity and Docker-based network impairment helpers.

## Project Structure

```text
client/                 React web client and client-side tests
  src/
server/                 Raft server, HTTP/RPC, key-value state machine, and tests
  src/
shared/                 Shared types and protocol definitions
config/                 Example cluster configuration
scripts/                Membership demo and network impairment helpers
docs/demo.md             Step-by-step demo scenarios
docker-compose.yml       Four-node cluster and optional membership nodes
Dockerfile               Server container image
```

## Dependencies & Prerequisites

- Node.js 20 or later and npm.
- Docker Engine/Desktop with Docker Compose v2 to run the cluster.
- Bash for `scripts/test-tc-controls.sh` (Git Bash, WSL, or Linux on Windows). Keep shell scripts LF-terminated.
- TypeScript and `tsx` for development and tests. React and React DOM support the web client. Vite provides the client development server and production build. Dependencies are declared in the root and workspace `package.json` files.

## How to Run

Install the project dependencies.

```sh
npm ci
```

Start the four initial Raft nodes.

The Compose file uses fixed container names, a fixed network name, and fixed host ports. Changing only the Compose project name does not isolate a second cluster. Check for existing Raft containers before starting these services, and do not run `docker compose down -v` if you need to preserve node state.

```sh
docker compose up --build -d node-1 node-2 node-3 node-4
docker compose ps
docker compose logs -f node-1 node-2 node-3 node-4
```

In a separate terminal, start the web client and open [the local client][client-url].

```sh
npm run client
```

The server ports are available on `127.0.0.1` from 7001 through 7004. For example, send a `ping` request from PowerShell.

```powershell
$body = @{ command = "ping"; args = @(); clientId = "demo"; seq = 1 } | ConvertTo-Json -Compress
Invoke-RestMethod -Uri http://127.0.0.1:7001/client/execute -Method Post -ContentType "application/json" -Body $body
```

A follower responds with `NOT_LEADER` and the leader address. The client follows the redirect. The leader returns `PONG` when it can confirm a quorum.

In the web client, enter one write command per line in the transaction field and select Run transaction. For example, enter `set("k", "A")` and `append("k", "B")` on separate lines. The cluster commits both writes as one log entry and returns an ordered array of results. A `NO_QUORUM` response leaves the outcome unknown, so retry the same pending transaction instead of creating a new request.

The topology view checks node status automatically every five seconds by default. It shows each node's Raft role, current term, commit index, heartbeat age, and whether the Leader can confirm quorum. Adjust the refresh interval and packet animation from Settings, pause automatic updates, or select Refresh status to check immediately. Starting or stopping containers and changing network delay remain Docker/terminal operations.

After 256 newly applied entries, the server replaces the committed prefix with a durable snapshot of values, client results, and membership. The browser shows the snapshot index and term alongside the retained suffix when you request the log. Earlier entries are no longer available from `request_log`. A lagging node installs the snapshot before replicating later entries. Follow the browser and Docker walkthrough in [docs/demo.md](docs/demo.md) to check this behavior without clearing existing state.

Run the automated checks and production client build.

```sh
npm test
npm run typecheck
npm run build --workspace @raft/client
docker compose config --quiet
docker compose --profile membership-demo config --quiet
```

For failover, replication, and membership scenarios, use the running client and follow the node logs.

### Network impairment (`tc`)

In this Docker Compose setup, inter-node traffic uses the bridge interface `eth0`. The `lo` interface shown in the assignment example does not carry Raft RPC traffic here. Verify the peer route on each node, then use `eth0` consistently.

```sh
for NODE in node-1 node-2 node-3 node-4; do
  echo "$NODE"
  docker compose exec -T "$NODE" sh -c '
    PEER=node-1
    [ "$RAFT_NODE_ID" != node-1 ] || PEER=node-2
    PEER_IP=$(getent ahostsv4 "$PEER" | awk "NR == 1 {print \$1}")
    ip -4 route get "$PEER_IP"
  '
done
```

After confirming the routes show `dev eth0`, apply impairment and check the increased RTT.

```sh
IFACE=eth0
for NODE in node-1 node-2 node-3 node-4; do
  docker compose exec -T "$NODE" /app/scripts/tc-add.sh "$IFACE"
  docker compose exec -T "$NODE" tc qdisc show dev "$IFACE"
done
docker compose exec -T node-1 ping -n -c 10 -W 2 node-2
```

Remove the impairment from the same interface when finished.

```sh
IFACE=eth0
for NODE in node-1 node-2 node-3 node-4; do
  docker compose exec -T "$NODE" /app/scripts/tc-del.sh "$IFACE"
done
```

The assignment handout specifies `lo`. Confirm through the course Q&A that using the Docker bridge interface is acceptable for the demo.

## Contributor

| Name | Student ID |
|---|---:|
| Jason Edward Salim | 13524034 |
| Muhammad Aufar Rizqi Kusuma | 13524061 |
| Bryan Pratama Putra Hendra | 13524067 |
| Michael James Liman | 13524106 |

[client-url]: http://localhost:5173
