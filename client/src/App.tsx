import { useMemo, useRef, useState, type FormEvent } from "react";
import type { ExecuteResponse, LogEntry, RequestLogResponse } from "@raft/shared";
import {
  COMMANDS,
  formatCommand,
  formatLogSummary,
  formatResult,
  parseInput,
  parseTransaction,
  type CommandName,
} from "./lib/command";
import { DEFAULT_NODES, isValidEndpoint, loadNodes, saveNodes } from "./lib/address-book";
import {
  callWithRedirect,
  executeCall,
  requestLogCall,
  type Hop,
  type NodeEndpoint,
  type RedirectResult,
} from "./lib/raft-client";
import { ClientSession, type PendingRequest } from "./lib/session";
import { MembershipPanel } from "./MembershipPanel";

type HistoryItem = {
  id: number;
  time: string;
  label: string;
  hops: Hop[];
  status: "ok" | "error" | "unknown";
  text: string;
};
type LogView = { node: string; log: LogEntry[]; commitIndex: number;
  snapshotIndex?: number; snapshotTerm?: number; time: string };

const safeStorage = (kind: "local" | "session"): Storage | null => {
  try {
    return kind === "local" ? window.localStorage : window.sessionStorage;
  } catch {
    return null;
  }
};
const clock = () => new Date().toTimeString().slice(0, 8);

function describe(command: CommandName | "request_log", result: RedirectResult<ExecuteResponse | RequestLogResponse>) {
  if (result.kind === "unknown") return { status: "unknown" as const, text: `outcome unknown: ${result.reason}` };
  const response = result.response;
  if (!response.ok) {
    const leader = response.leader ? ` (leader ${response.leader.id})` : "";
    return { status: "error" as const, text: `${response.error}${leader}` };
  }
  if (command === "request_log") {
    return { status: "ok" as const, text: formatLogSummary(
      (response as Extract<RequestLogResponse, { ok: true }>).result) };
  }
  return { status: "ok" as const, text: formatResult(command, response.result) };
}

export function App() {
  const sessionRef = useRef<ClientSession>(null);
  sessionRef.current ??= new ClientSession(safeStorage("session"));
  const session = sessionRef.current;
  const [sessionState, setSessionState] = useState(session.state);

  const [nodes, setNodes] = useState<NodeEndpoint[]>(() => loadNodes(safeStorage("local")));
  const [targetId, setTargetId] = useState(() => nodes[0]?.id ?? "");
  const [busy, setBusy] = useState(false);
  const [history, setHistory] = useState<HistoryItem[]>([]);
  const [logView, setLogView] = useState<LogView | null>(null);
  const [command, setCommand] = useState<CommandName>("ping");
  const [key, setKey] = useState("");
  const [value, setValue] = useState("");
  const [line, setLine] = useState("");
  const [lineError, setLineError] = useState<string | null>(null);
  const [transactionText, setTransactionText] = useState("");
  const [transactionError, setTransactionError] = useState<string | null>(null);
  const nextId = useRef(1);

  const validNodes = useMemo(() => nodes.filter(isValidEndpoint), [nodes]);
  const target = validNodes.find((node) => node.id === targetId) ?? validNodes[0];
  const pending = sessionState.pending;

  const updateNodes = (next: NodeEndpoint[]) => {
    setNodes(next);
    saveNodes(safeStorage("local"), next);
  };

  const record = (label: string, hops: Hop[], outcome: { status: HistoryItem["status"]; text: string }) => {
    setHistory((items) => [{ id: nextId.current++, time: clock(), label, hops, ...outcome }, ...items].slice(0, 200));
  };

  const send = async (request: PendingRequest) => {
    if (!target) return;
    setBusy(true);
    try {
      const result = await callWithRedirect(target, validNodes, executeCall({
        ...request, clientId: session.state.clientId,
      }));
      session.complete(request.seq, result);
      setSessionState(session.state);
      record(`#${request.seq} ${request.command === "transaction"
        ? `transaction(${request.operations.length} writes)` : formatCommand(request.command, request.args)}`,
      result.hops, request.command === "transaction"
        ? result.kind === "unknown" ? { status: "unknown", text: `outcome unknown: ${result.reason}` }
          : result.response.ok ? { status: "ok", text: JSON.stringify(result.response.result) }
            : { status: "error", text: result.response.error }
        : describe(request.command, result));
    } finally {
      setBusy(false);
    }
  };

  const execute = (name: CommandName, args: string[]) => {
    if (busy || pending) return;
    const request = session.begin(name, args);
    setSessionState(session.state);
    void send(request);
  };

  const submitTransaction = (event: FormEvent) => {
    event.preventDefault();
    if (busy || pending) return;
    const parsed = parseTransaction(transactionText);
    if (parsed.kind === "error") { setTransactionError(parsed.message); return; }
    setTransactionError(null);
    const request = session.beginTransaction(parsed.operations);
    setSessionState(session.state);
    void send(request);
  };

  const requestLog = async () => {
    if (busy || !target) return;
    setBusy(true);
    try {
      const result = await callWithRedirect(target, validNodes, requestLogCall());
      if (result.kind === "answered" && result.response.ok) {
        setLogView({ node: result.node.id, time: clock(), ...result.response.result });
      }
      record("request_log", result.hops, describe("request_log", result));
    } finally {
      setBusy(false);
    }
  };

  const submitForm = (event: FormEvent) => {
    event.preventDefault();
    const arity = COMMANDS[command].length;
    execute(command, [key, value].slice(0, arity));
  };

  const submitLine = (event: FormEvent) => {
    event.preventDefault();
    const parsed = parseInput(line);
    if (parsed.kind === "error") {
      setLineError(parsed.message);
      return;
    }
    if (parsed.kind === "execute" && pending) {
      setLineError(`retry request #${pending.seq} before sending another command`);
      return;
    }
    setLineError(null);
    if (parsed.kind === "request_log") void requestLog();
    else execute(parsed.command, parsed.args);
    setLine("");
  };

  const locked = busy || pending !== null || !target;
  const fields = COMMANDS[command];

  return (
    <div className="app">
      <header className="masthead">
        <div>
          <h1>Raft KV Client</h1>
          <p className="muted">Requests go to the selected node; NOT_LEADER replies are redirected here in the client.</p>
        </div>
        <dl className="session">
          <div><dt>clientId</dt><dd title={sessionState.clientId}>{sessionState.clientId.slice(0, 8)}</dd></div>
          <div><dt>next seq</dt><dd>{sessionState.nextSeq}</dd></div>
        </dl>
      </header>

      <div className="layout">
        <aside className="panel">
          <h2>Nodes</h2>
          <p className="muted small">Pick the node that receives the request. Addresses are as seen from this browser.</p>
          <ul className="nodes">
            {nodes.map((node, index) => (
              <li key={index} className={node.id === target?.id ? "selected" : undefined}>
                <input
                  type="radio"
                  name="target"
                  aria-label={`Send to ${node.id}`}
                  checked={node.id === target?.id}
                  disabled={!isValidEndpoint(node)}
                  onChange={() => setTargetId(node.id)}
                />
                <input
                  className="node-id"
                  value={node.id}
                  aria-label="Node id"
                  onChange={(event) => updateNodes(nodes.map((item, i) => i === index ? { ...item, id: event.target.value } : item))}
                />
                <input
                  className="node-url"
                  value={node.url}
                  aria-label="Node URL"
                  aria-invalid={!isValidEndpoint(node)}
                  onChange={(event) => updateNodes(nodes.map((item, i) => i === index ? { ...item, url: event.target.value } : item))}
                />
                <button
                  type="button"
                  className="icon"
                  aria-label={`Remove ${node.id}`}
                  disabled={nodes.length === 1}
                  onClick={() => updateNodes(nodes.filter((_, i) => i !== index))}
                >×</button>
              </li>
            ))}
          </ul>
          <div className="row">
            <button type="button" onClick={() => {
              const index = nodes.length + 1;
              updateNodes([...nodes, { id: `node-${index}`, url: `http://127.0.0.1:${7000 + index}` }]);
            }}>Add address</button>
            <button type="button" className="ghost" onClick={() => updateNodes(DEFAULT_NODES)}>Reset addresses</button>
          </div>
        </aside>

        <main className="main">
          <section className="panel">
            <h2>Execute on {target?.id ?? "—"}</h2>
            <form className="command-form" onSubmit={submitForm}>
              <label>
                <span>Command</span>
                <select value={command} onChange={(event) => setCommand(event.target.value as CommandName)}>
                  {Object.keys(COMMANDS).map((name) => <option key={name} value={name}>{name}</option>)}
                </select>
              </label>
              <label>
                <span>Key</span>
                <input value={key} disabled={fields.length < 1} onChange={(event) => setKey(event.target.value)} />
              </label>
              <label>
                <span>Value</span>
                <input
                  value={value}
                  disabled={fields.length < 2}
                  placeholder={fields.length < 2 ? "" : "empty string allowed"}
                  onChange={(event) => setValue(event.target.value)}
                />
              </label>
              <button type="submit" className="primary" disabled={locked}>Send</button>
            </form>

            <form className="line-form" onSubmit={submitLine}>
              <input
                value={line}
                placeholder='or type: set("1", "A") · append 2 S · strlen("1") · request_log()'
                aria-label="Command line"
                aria-invalid={lineError !== null}
                onChange={(event) => setLine(event.target.value)}
              />
              <button type="submit" disabled={busy || !target}>Run</button>
            </form>
            {lineError && <p className="error small">{lineError}</p>}

            <form className="transaction-form" onSubmit={submitTransaction}>
              <label>
                <span>Transaction writes, one command per line</span>
                <textarea value={transactionText} aria-label="Transaction writes"
                  aria-invalid={transactionError !== null}
                  placeholder={'set("k", "A")\nappend("k", "B")'}
                  onChange={(event) => setTransactionText(event.target.value)} />
              </label>
              <button type="submit" disabled={locked}>Run transaction</button>
            </form>
            {transactionError && <p className="error small">{transactionError}</p>}

            <div className="row">
              <button type="button" disabled={locked} onClick={() => execute("ping", [])}>ping</button>
              <button type="button" disabled={busy || !target} onClick={() => void requestLog()}>request_log</button>
              {busy && <span className="muted small">waiting for the cluster…</span>}
            </div>

            {pending && !busy && (
              <div className="pending" role="status">
                <p>
                  <strong>#{pending.seq} {pending.command === "transaction"
                    ? `transaction(${pending.operations.length} writes)` : formatCommand(pending.command, pending.args)}</strong> has no definitive result yet.
                  Select a reachable node and retry this request before sending another command.
                </p>
                <div className="row">
                  <button type="button" className="primary" disabled={!target} onClick={() => void send(pending)}>Retry</button>
                </div>
              </div>
            )}
          </section>

          <MembershipPanel target={target} nodes={validNodes} onResult={record} onAddedAddress={(endpoint) => {
            setNodes((current) => {
              const next = [...current.filter((node) => node.id !== endpoint.id), endpoint];
              saveNodes(safeStorage("local"), next);
              return next;
            });
          }} />

          {logView && (
            <section className="panel">
              <h2>Log from {logView.node} <span className="muted small">at {logView.time} · {formatLogSummary(logView)}</span></h2>
              {logView.log.length === 0 ? <p className="muted">No retained entries. Earlier entries may be in the snapshot.</p> : (
                <div className="table-wrap">
                  <table>
                    <thead>
                      <tr><th>index</th><th>term</th><th>type</th><th>entry</th><th>client</th><th>status</th></tr>
                    </thead>
                    <tbody>
                      {logView.log.map((entry) => (
                        <tr key={entry.index}>
                          <td>{entry.index}</td>
                          <td>{entry.term}</td>
                          <td>{entry.type}</td>
                          <td className="mono">
                            {entry.type === "transaction" ? JSON.stringify(entry.operations)
                              : entry.type === "command" && entry.command
                              ? [entry.command, ...(entry.args ?? []).map((arg) => JSON.stringify(arg))].join(" ")
                              : entry.type === "config" ? JSON.stringify(entry.config) : "—"}
                          </td>
                          <td className="mono">{entry.clientId ? `${entry.clientId.slice(0, 8)}#${entry.seq}` : "—"}</td>
                          <td>{entry.index <= logView.commitIndex
                            ? <span className="badge ok">committed</span>
                            : <span className="badge">uncommitted</span>}</td>
                        </tr>
                      ))}
                    </tbody>
                  </table>
                </div>
              )}
            </section>
          )}

          <section className="panel">
            <div className="row spread">
              <h2>History</h2>
              {history.length > 0 && <button type="button" className="ghost" onClick={() => setHistory([])}>Clear</button>}
            </div>
            {history.length === 0 ? <p className="muted">No requests yet.</p> : (
              <ol className="history">
                {history.map((item) => (
                  <li key={item.id}>
                    <div className="row spread">
                      <span className="mono">{item.label}</span>
                      <span className="muted small">{item.time}</span>
                    </div>
                    <div className="hops small">
                      {item.hops.map((hop, index) => (
                        <span key={index} className="hop">{hop.node.id}: {hop.outcome}</span>
                      ))}
                    </div>
                    <div className={`result ${item.status} mono`}>{item.text}</div>
                  </li>
                ))}
              </ol>
            )}
          </section>
        </main>
      </div>
    </div>
  );
}
