import { useMemo, useRef, useState, type FormEvent } from "react";
import type { ExecuteResponse, LogEntry, RequestLogResponse } from "@raft/shared";
import {
  COMMANDS,
  formatCommand,
  formatResult,
  parseInput,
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
type LogView = { node: string; log: LogEntry[]; commitIndex: number; time: string };
type HistoryFilter = "all" | "ok" | "attention";
type LogFilter = "all" | "committed" | "pending";

const examples = ['set("1", "A")', 'get("1")', 'request_log()'];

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
    const { log, commitIndex } = (response as Extract<RequestLogResponse, { ok: true }>).result;
    return { status: "ok" as const, text: `${log.length} entries, commitIndex ${commitIndex}` };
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
  const [historyFilter, setHistoryFilter] = useState<HistoryFilter>("all");
  const [logFilter, setLogFilter] = useState<LogFilter>("all");
  const [logQuery, setLogQuery] = useState("");
  const [copied, setCopied] = useState(false);
  const lineInput = useRef<HTMLInputElement>(null);
  const nextId = useRef(1);

  const validNodes = useMemo(() => nodes.filter(isValidEndpoint), [nodes]);
  const target = validNodes.find((node) => node.id === targetId) ?? validNodes[0];
  const pending = sessionState.pending;
  const latest = history[0];
  const visibleHistory = history.filter((item) => historyFilter === "all" ||
    (historyFilter === "ok" ? item.status === "ok" : item.status !== "ok"));
  const visibleLog = logView?.log.filter((entry) => {
    const matchesStatus = logFilter === "all" || (logFilter === "committed"
      ? entry.index <= logView.commitIndex : entry.index > logView.commitIndex);
    return matchesStatus && JSON.stringify(entry).toLowerCase().includes(logQuery.trim().toLowerCase());
  }) ?? [];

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
        command: request.command,
        args: request.args,
        clientId: sessionState.clientId,
        seq: request.seq,
      }));
      session.complete(request.seq, result);
      setSessionState(session.state);
      record(`#${request.seq} ${formatCommand(request.command, request.args)}`, result.hops, describe(request.command, result));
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
    if (busy) { setLineError("Wait for the current request to finish."); return; }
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

  const copyClientId = async () => {
    try {
      await navigator.clipboard.writeText(sessionState.clientId);
      setCopied(true);
      window.setTimeout(() => setCopied(false), 2000);
    } catch { setCopied(false); }
  };

  return (
    <div className="app">
      <header className="masthead">
        <a className="brand" href="#top" aria-label="Raft KV Client, back to top">
          <span className="brand-mark" aria-hidden="true"><i /><i /><i /><i /></span>
          <span>Raft<span className="brand-light">/console</span></span>
        </a>
        <nav className="top-nav" aria-label="Workspace sections">
          <a href="#console">Console</a>
          <a href="#activity">Activity</a>
          <a href="#membership">Membership</a>
          <a href="#log">Log</a>
        </nav>
        <div className="header-session">
          <span className="session-label">Client session</span>
          <button type="button" className="session-copy" onClick={() => void copyClientId()}
            title={sessionState.clientId} aria-label={copied ? "Client ID copied" : "Copy full client ID"}>
            <span className="mono">{sessionState.clientId.slice(0, 8)}</span>
            <span aria-hidden="true">{copied ? "✓" : "⧉"}</span>
          </button>
          <span className="session-seq">next #{sessionState.nextSeq}</span>
        </div>
      </header>

      <section className="hero" id="top" aria-labelledby="page-title">
        <div className="hero-copy">
          <span className="eyebrow"><span className="eyebrow-dot" /> DISTRIBUTED KEY–VALUE WORKSPACE</span>
          <h1 id="page-title">Raft KV Client</h1>
          <p>Send a command, follow its path to the Leader, and inspect what the cluster committed.</p>
          <div className="hero-links">
            <a className="hero-link primary-link" href="#console">Open console <span aria-hidden="true">↗</span></a>
            <a className="hero-link" href="#log">View log <span aria-hidden="true">→</span></a>
          </div>
        </div>
        <div className="target-card" aria-live="polite">
          <span className="target-label">CURRENT TARGET</span>
          <div className="target-heading">
            <span className="target-symbol" aria-hidden="true">◎</span>
            <strong>{target?.id ?? "No valid node"}</strong>
          </div>
          <span className="target-url mono">{target?.url ?? "Add a valid address to continue"}</span>
          <div className="target-footer">
            <span className="target-indicator" />
            {target ? `Selected address · ${validNodes.length} known` : "No usable address"}
          </div>
        </div>
      </section>

      <div className="layout">
        <aside className="sidebar">
          <section className="panel cluster-panel" aria-labelledby="nodes-title">
            <div className="section-heading">
              <span className="section-icon" aria-hidden="true">◈</span>
              <div><span className="section-kicker">ROUTING</span><h2 id="nodes-title">Nodes</h2></div>
            </div>
            <p className="section-description">Choose where your next request starts. Follower replies are redirected by this client.</p>
            <ul className="nodes">
              {nodes.map((node, index) => {
                const valid = isValidEndpoint(node);
                return <li key={index}>
                  <label className={`node-option${node.id === target?.id ? " selected" : ""}${valid ? "" : " invalid"}`}>
                    <input type="radio" name="target" checked={node.id === target?.id}
                      disabled={!valid} onChange={() => setTargetId(node.id)} />
                    <span className="node-indicator" aria-hidden="true" />
                    <span className="node-details">
                      <strong>{node.id || "Unnamed node"}</strong>
                      <span className="mono">{node.url || "No URL"}</span>
                    </span>
                    {node.id === target?.id && <span className="selected-label">TARGET</span>}
                  </label>
                </li>;
              })}
            </ul>
            <details className="address-editor">
              <summary>Manage addresses <span aria-hidden="true">⌄</span></summary>
              <p className="muted small">These are browser URLs. Editing this list does not change cluster membership.</p>
              <div className="address-list">
                {nodes.map((node, index) => <div className="address-row" key={index}>
                  <label>ID<input value={node.id} aria-label={`Node ${index + 1} ID`}
                    onChange={(event) => updateNodes(nodes.map((item, i) => i === index ? { ...item, id: event.target.value } : item))} /></label>
                  <label>Browser URL<input value={node.url} aria-label={`Node ${index + 1} URL`}
                    aria-invalid={!isValidEndpoint(node)}
                    onChange={(event) => updateNodes(nodes.map((item, i) => i === index ? { ...item, url: event.target.value } : item))} /></label>
                  <button type="button" className="icon-button" aria-label={`Remove address ${node.id}`}
                    disabled={nodes.length === 1} onClick={() => updateNodes(nodes.filter((_, i) => i !== index))}>×</button>
                </div>)}
              </div>
              <div className="row address-actions">
                <button type="button" onClick={() => {
                  let index = 1;
                  while (nodes.some((node) => node.id === `node-${index}`)) index++;
                  updateNodes([...nodes, { id: `node-${index}`, url: `http://127.0.0.1:${7000 + index}` }]);
                }}>+ Add address</button>
                <button type="button" className="ghost" onClick={() => updateNodes(DEFAULT_NODES)}>Reset addresses</button>
              </div>
            </details>
          </section>
          <div className="sidebar-note">
            <span className="note-icon" aria-hidden="true">↗</span>
            <p><strong>Routing stays client-side.</strong> A follower points you to the Leader; this page sends the next request.</p>
          </div>
        </aside>

        <main className="main">
          <div className="top-grid">
            <section className="panel console-panel" id="console" aria-labelledby="console-title">
              <div className="panel-heading">
                <div><span className="section-kicker">EXECUTE</span><h2 id="console-title">Command console</h2></div>
                <span className="panel-meta">via {target?.id ?? "—"}</span>
              </div>
              <p className="section-description">Build a request below, or type the full command. Results appear in Activity.</p>

              <form className="command-form" onSubmit={submitForm}>
                <label><span>Command</span><select value={command} onChange={(event) => setCommand(event.target.value as CommandName)}>
                  {Object.keys(COMMANDS).map((name) => <option key={name} value={name}>{name}</option>)}
                </select></label>
                <label><span>Key</span><input value={key} disabled={fields.length < 1} placeholder="e.g. my-key"
                  onChange={(event) => setKey(event.target.value)} /></label>
                <label><span>Value</span><input value={value} disabled={fields.length < 2}
                  placeholder={fields.length < 2 ? "Not used" : "Can be empty"}
                  onChange={(event) => setValue(event.target.value)} /></label>
                <button type="submit" className="primary send-button" disabled={locked}>Send command <span aria-hidden="true">→</span></button>
              </form>

              <div className="console-divider"><span>OR TYPE A COMMAND</span></div>
              <form className="line-form" onSubmit={submitLine}>
                <span className="prompt-symbol" aria-hidden="true">›</span>
                <input ref={lineInput} value={line} placeholder='set("1", "A") · append 2 S · request_log()'
                  aria-label="Command line" aria-invalid={lineError !== null}
                  aria-describedby={lineError ? "line-error" : undefined}
                  onChange={(event) => { setLine(event.target.value); if (lineError) setLineError(null); }} />
                <button type="submit" disabled={busy || !target}>Run</button>
              </form>
              {lineError && <p className="error small" id="line-error" role="alert">{lineError}</p>}
              <div className="examples"><span>Try an example</span>{examples.map((example) =>
                <button type="button" key={example} className="example-chip" onClick={() => {
                  setLine(example); setLineError(null); lineInput.current?.focus();
                }}>{example}</button>)}</div>

              <div className="quick-actions">
                <button type="button" disabled={locked} onClick={() => execute("ping", [])}><span aria-hidden="true">◉</span> Ping cluster</button>
                <button type="button" disabled={busy || !target} onClick={() => void requestLog()}>
                  <span aria-hidden="true">▤</span> request_log
                </button>
                {busy && <span className="busy-label" role="status"><span className="spinner" /> Waiting for the cluster…</span>}
              </div>

              {pending && !busy && <div className="pending" role="status">
                <div><strong>Request #{pending.seq} needs a retry</strong><p className="mono">{formatCommand(pending.command, pending.args)}</p>
                  <p>Select a reachable node and resend this same request before another data command.</p></div>
                <button type="button" className="primary" disabled={!target} onClick={() => void send(pending)}>Retry request</button>
              </div>}
            </section>

            <section className="panel activity-panel" id="activity" aria-labelledby="activity-title">
              <div className="panel-heading">
                <div><span className="section-kicker">FEEDBACK</span><h2 id="activity-title">Activity</h2></div>
                <span className="count-pill">{history.length}</span>
              </div>
              {latest ? <div className={`latest-result ${latest.status}`} aria-live="polite">
                <span className="latest-label">
                  LATEST RESPONSE
                  <span className="status-pill">{latest.status === "ok" ? "Success" : latest.status === "error" ? "Error" : "Unknown"}</span>
                </span>
                <strong className="mono">{latest.text}</strong>
                <span className="muted small">{latest.label} · {latest.time}</span>
              </div> : <div className="activity-empty">
                <span aria-hidden="true">✦</span><strong>No requests yet</strong>
                <p>Send a command to see its result and route here.</p>
              </div>}
              <div className="activity-toolbar"><div className="segmented" aria-label="Filter activity">
                {(["all", "ok", "attention"] as const).map((filter) => <button type="button" key={filter}
                  aria-pressed={historyFilter === filter} onClick={() => setHistoryFilter(filter)}>
                  {filter === "all" ? "All" : filter === "ok" ? "Success" : "Issues"}
                </button>)}
              </div>{history.length > 0 && <button type="button" className="text-button" onClick={() => setHistory([])}>Clear</button>}</div>
              {history.length > 0 && (visibleHistory.length === 0 ? <p className="empty-filter">No results in this filter.</p> :
                <ol className="history">{visibleHistory.map((item) => <li key={item.id} className={`history-item ${item.status}`}>
                  <div className="history-top"><span className="mono">{item.label}</span><time>{item.time}</time></div>
                  <div className={`result ${item.status}`}>{item.text}</div>
                  {item.hops.length > 0 && <div className="hops small" aria-label="Request route">{item.hops.map((hop, index) =>
                    <span key={index} className="hop">{hop.node.id}: {hop.outcome}</span>)}</div>}
                </li>)}</ol>)}
            </section>
          </div>

          <MembershipPanel target={target} nodes={validNodes} onResult={record} onAddedAddress={(endpoint) => {
            setNodes((current) => {
              const next = [...current.filter((node) => node.id !== endpoint.id), endpoint];
              saveNodes(safeStorage("local"), next);
              return next;
            });
          }} />

          <section className="panel log-panel" id="log" aria-labelledby="log-title">
            <div className="panel-heading">
              <div><span className="section-kicker">REPLICATION</span><h2 id="log-title">Leader log</h2></div>
              <button type="button" disabled={busy || !target} onClick={() => void requestLog()}>
                {logView ? "Refresh log" : "Request log"} <span aria-hidden="true">↗</span>
              </button>
            </div>
            {logView ? <>
              <div className="log-summary">
                <span>From <strong>{logView.node}</strong></span>
                <span>Fetched {logView.time}</span>
                <span>Commit index <strong>#{logView.commitIndex}</strong></span>
                <span>{logView.log.length} entries</span>
              </div>
              <div className="log-toolbar">
                <label className="log-search">Search entries
                  <input value={logQuery} onChange={(event) => setLogQuery(event.target.value)} placeholder="Command, key, client…" />
                </label>
                <div className="segmented" aria-label="Filter log entries">
                  {(["all", "committed", "pending"] as const).map((filter) =>
                    <button type="button" key={filter} aria-pressed={logFilter === filter} onClick={() => setLogFilter(filter)}>
                      {filter === "all" ? "All" : filter === "committed" ? "Committed" : "Pending"}
                    </button>)}
                </div>
              </div>
              {visibleLog.length === 0 ?
                <p className="empty-filter">{logView.log.length === 0 ? "The log is empty." : "No entries match this view."}</p> :
                <div className="table-wrap">
                  <table>
                    <thead><tr><th>Index</th><th>Term</th><th>Type</th><th>Entry</th><th>Client</th><th>Status</th></tr></thead>
                    <tbody>{visibleLog.map((entry) => <tr key={entry.index}>
                      <td className="mono">#{entry.index}</td>
                      <td>{entry.term}</td>
                      <td><span className={`entry-type ${entry.type}`}>{entry.type}</span></td>
                      <td className="mono entry-detail">{entry.type === "command" && entry.command
                        ? [entry.command, ...(entry.args ?? []).map((arg) => JSON.stringify(arg))].join(" ")
                        : entry.type === "config" ? JSON.stringify(entry.config) : "—"}</td>
                      <td className="mono">{entry.clientId ? `${entry.clientId.slice(0, 8)}#${entry.seq}` : "—"}</td>
                      <td>{entry.index <= logView.commitIndex ? <span className="badge ok">Committed</span> : <span className="badge">Pending</span>}</td>
                    </tr>)}</tbody>
                  </table>
                </div>}
            </> : <div className="log-empty">
              <span className="log-empty-icon" aria-hidden="true">▤</span>
              <strong>No log snapshot yet</strong>
              <p>Request the Leader log to inspect entries and their commit status.</p>
            </div>}
          </section>
        </main>
      </div>
    </div>
  );
}
