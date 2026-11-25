# Four-node Raft demonstration

Run `npm ci` and start Docker Desktop before this walkthrough. Existing Compose volumes retain earlier cluster state. Use a fresh project only when you intend to create separate state, and never use `docker compose down -v` on data you need to keep.

```sh
docker compose up --build -d node-1 node-2 node-3 node-4
docker compose ps
docker compose logs -f node-1 node-2 node-3 node-4
```

Run `npm run client` in another terminal and open <http://localhost:5173>. The browser connects to the published ports `7001` through `7004`, while Docker nodes use their internal hostnames. Keep four nodes running and inspect the logs to identify the leader and heartbeat messages.

## Commands, redirects, and replication

Select any node and press `ping`. If it is a follower, the browser shows the `NOT_LEADER` hop before sending to the leader. Use the command line box to run these commands in order.

```text
set("1", "A")
append("1", "BC")
set("2", "SI")
append("2", "S")
get("1")
get("2")
```

Select a different follower before the reads. Expect `"ABC"` and `"SIS"`. The browser runs one command at a time. To demonstrate simultaneous writers, open another browser tab, select a different target node, and send writes for `ruby-chan` and `ayumu-chan` from separate tabs. Check both values from followers and use `request_log` to see the committed entries on the leader.

Use the transaction field for several write operations, one per line.

```text
set("tx-key", "A")
append("tx-key", "B")
del("tx-key")
```

The result is `["OK","OK","AB"]` and the log shows one transaction entry. Empty values are valid. A read or malformed operation inside the transaction is rejected before appending. If an outcome is unknown after `NO_QUORUM`, use the visible Retry button rather than composing another request with a new sequence number.

## Election, restart, and membership

Use the terminal log to find the leader, then stop only that service with `docker compose stop node-N`. Wait for the remaining nodes to elect a leader and select a reachable follower in the browser. Run `strln("1")`, `del("1")`, and `append("2", "TE")`. The demo also accepts `strlen("2")` as an alias. Restart the original node with `docker compose start node-N`, then inspect its catch-up in the terminal. Send `get("2")` through that node in the browser.

For membership, start a new server with `docker compose --profile membership-demo up -d node-5`. If automatic join is enabled, the node may join before the manual Add action. To demonstrate the explicit button, set `RAFT_NODE_5_JOIN_ON_START=0` when starting it, or use a fresh node without automatic join. In the membership panel, supply member ID `node-5`, server host `node-5`, port `7005`, and browser URL `http://127.0.0.1:7005`. Select Add member. After the final phase is shown, select node-5 and run a read. Use Remove member to remove a voter, and start node-6 to test an overlapping removal and addition while sending writes. The server serializes membership changes and keeps writes subject to the active configuration's quorum.

## Compaction and delayed follower

Use a fresh cluster state for a repeatable compaction demo. Stop one follower after a leader has been elected, leaving three of the four initial voters. Send at least 255 successful write commands from the browser. The election's committed no-op also counts as an applied entry, and the leader compacts after 256 newly applied entries. Use `request_log` to observe `compacted through #...`, the snapshot term, the absolute commit index, and the count of retained entries. The old prefix is not part of `request_log` after compaction.

Restart the stopped follower and watch its `installed snapshot` and subsequent replication messages in the terminal. Select it in the browser and run `get` for a key written before compaction. Restart the leader using `docker compose restart node-N`, then verify the same key and snapshot boundary in the browser. Transactions executed before compaction retain their cached results after a retry. Membership changes after compaction can be exercised with node-5 using the same panel.

The traffic impairment helpers `scripts/tc-add.sh` and `scripts/tc-del.sh` operate inside the container's network namespace. Show the delay from the container before testing network failures. Restore network settings when done. Do not use the browser to stop nodes or change the network. Those are operator actions in Docker or the terminal.
