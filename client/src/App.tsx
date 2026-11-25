import { useMemo, useRef, useState, type FormEvent, type KeyboardEvent } from "react";
import type { ExecuteResponse, LogEntry, RequestLogResponse } from "@raft/shared";
import {
  COMMANDS,
  formatCommand,
  formatResult,
  parseInput,
  type CommandName,
} from "./lib/command";
import { DEFAULT_NODES, isValidEndpoint, loadNodes, saveNodes, usableNodes } from "./lib/address-book";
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
import { TopologyPanel } from "./TopologyPanel";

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
type View = "overview" | "console" | "map" | "membership" | "log";

const views: { id: View; label: string; icon: string; title: string; description: string }[] = [
  { id: "overview", label: "Overview", icon: "⌖", title: "Cluster overview", description: "Monitor the cluster and open a feature from the surrounding shortcuts." },
  { id: "console", label: "Console", icon: "⌘", title: "Command center", description: "Send a command and follow the response from the cluster." },
  { id: "map", label: "Node map", icon: "◌", title: "Node map", description: "Check browser addresses and inspect the Leader hints they return." },
  { id: "membership", label: "Membership", icon: "✣", title: "Membership", description: "Add or remove Raft members through the current Leader." },
  { id: "log", label: "Leader log", icon: "▤", title: "Leader log", description: "Read the Leader's log and see which entries are committed." },
];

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
  const [activeView, setActiveView] = useState<View>("overview");
  const [nodesOpen, setNodesOpen] = useState(false);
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

  const validNodes = useMemo(() => usableNodes(nodes), [nodes]);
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

  const requestLog = async (openLog = false) => {
    if (busy || !target) return;
    setBusy(true);
    try {
      const result = await callWithRedirect(target, validNodes, requestLogCall());
      if (result.kind === "answered" && result.response.ok) {
        setLogView({ node: result.node.id, time: clock(), ...result.response.result });
        if (openLog) setActiveView("log");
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

  const changeView = (view: View) => {
    setActiveView(view);
    setNodesOpen(false);
  };

  const openActivity = () => {
    changeView("console");
    window.setTimeout(() => document.getElementById("activity-title")?.focus(), 0);
  };

  const handleViewKeyDown = (event: KeyboardEvent<HTMLButtonElement>, index: number) => {
    const step = event.key === "ArrowRight" || event.key === "ArrowDown" ? 1
      : event.key === "ArrowLeft" || event.key === "ArrowUp" ? -1 : 0;
    const next = event.key === "Home" ? 0 : event.key === "End" ? views.length - 1
      : step === 0 ? -1 : (index + step + views.length) % views.length;
    if (next < 0) return;
    event.preventDefault();
    changeView(views[next].id);
    document.getElementById(`tab-${views[next].id}`)?.focus();
  };

  const currentView = views.find((view) => view.id === activeView)!;

  return (
    <div className={`app-shell${activeView === "overview" ? " overview-active" : ""}`}>
      <aside className="sidebar">
        <div className="rail-brand-block">
          <button type="button" className="brand" onClick={() => changeView("overview")}
            aria-label="Raft studio, open Overview">
            <span className="brand-mark" aria-hidden="true"><i /><i /><i /><i /></span>
            <span>raft<span className="brand-light">/studio</span></span>
          </button>
          <span className="rail-caption">distributed KV workspace</span>
        </div>
        <nav className="rail-nav" role="tablist" aria-label="Workspace views">
          {views.map((view, index) => <button type="button" key={view.id} id={`tab-${view.id}`}
            role="tab" aria-controls={`view-${view.id}`} aria-selected={activeView === view.id}
            tabIndex={activeView === view.id ? 0 : -1} onClick={() => changeView(view.id)}
            onKeyDown={(event) => handleViewKeyDown(event, index)}>
            <span className="rail-nav-icon" aria-hidden="true">{view.icon}</span>
            <span>{view.label}</span>
            {view.id === "console" && pending && <span className="rail-nav-alert">Retry</span>}
          </button>)}
        </nav>
        <button type="button" className="mobile-nodes-toggle" aria-expanded={nodesOpen}
          aria-controls="rail-nodes-content" onClick={() => setNodesOpen((open) => !open)}>
          <span>Target node <strong>{target?.id ?? "none"}</strong></span><span aria-hidden="true">{nodesOpen ? "−" : "+"}</span>
        </button>
        <div className={`rail-nodes-content${nodesOpen ? " open" : ""}`} id="rail-nodes-content">
          <section className="panel cluster-panel" aria-labelledby="nodes-title">
            <div className="section-heading">
              <span className="section-icon" aria-hidden="true">◈</span>
              <div><span className="section-kicker">ROUTING</span><h2 id="nodes-title">Nodes</h2></div>
            </div>
            <p className="section-description">Choose where your next request starts. Follower replies are redirected by this client.</p>
            <ul className="nodes">
              {nodes.map((node, index) => {
                const valid = validNodes.includes(node);
                return <li key={index}>
                  <label className={`node-option${valid && node.id === target?.id ? " selected" : ""}${valid ? "" : " invalid"}`}>
                    <input type="radio" name="target" checked={valid && node.id === target?.id}
                      disabled={!valid} onChange={() => setTargetId(node.id)} />
                    <span className="node-indicator" aria-hidden="true" />
                    <span className="node-details">
                      <strong>{node.id || "Unnamed node"}</strong>
                      <span className="mono">{node.url || "No URL"}</span>
                    </span>
                    {valid && node.id === target?.id && <span className="selected-label">TARGET</span>}
                  </label>
                </li>;
              })}
            </ul>
            <details className="address-editor">
              <summary>Manage addresses <span aria-hidden="true">⌄</span></summary>
              <p className="muted small">These are browser URLs. IDs must be unique. Editing this list does not change cluster membership.</p>
              <div className="address-list">
                {nodes.map((node, index) => <div className="address-row" key={index}>
                  <label>ID<input value={node.id} aria-label={`Node ${index + 1} ID`}
                    aria-invalid={node.id.trim() === "" || nodes.some((other, i) => i !== index && other.id === node.id)}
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
        </div>
          <div className="sidebar-note">
            <span className="note-icon" aria-hidden="true">↗</span>
            <p><strong>Routing stays client-side.</strong> A follower points you to the Leader; this page sends the next request.</p>
          </div>
      </aside>

      <div className="workspace">
        <header className="workspace-header">
          <div className="workspace-heading">
            <span className="workspace-eyebrow"><span aria-hidden="true">✳</span> RAFT KV CLIENT</span>
            <h1 id="page-title">{currentView.title}</h1>
            <p>{currentView.description}</p>
            <div className="workspace-meta">
              <span>{validNodes.length} browser {validNodes.length === 1 ? "address" : "addresses"}</span>
              <span>Next request #{sessionState.nextSeq}</span>
            </div>
          </div>
          <div className="header-tools">
            <div className="header-target" aria-live="polite">
              <span className="header-target-symbol" aria-hidden="true">◎</span>
              <span><small>Current target</small><strong>{target?.id ?? "No valid node"}</strong></span>
            </div>
            <button type="button" className="session-copy" onClick={() => void copyClientId()}
              title={sessionState.clientId} aria-label={copied ? "Client ID copied" : "Copy full client ID"}>
              <span>Client ID</span><strong className="mono">{sessionState.clientId.slice(0, 8)}</strong>
              <span aria-hidden="true">{copied ? "✓" : "⧉"}</span>
            </button>
          </div>
        </header>

        <main className="workspace-main">
          <div id="view-overview" role="tabpanel" aria-labelledby="tab-overview" hidden={activeView !== "overview"}>
            <div className="cluster-orbit">
              <button type="button" className="feature-card console-feature" onClick={() => changeView("console")}>
                <span className="feature-icon" aria-hidden="true">⌘</span>
                <span className="feature-copy"><small>01 · SEND REQUESTS</small><strong>Command console</strong><span>Run KV commands and follow each redirect.</span></span>
                <span className="feature-arrow" aria-hidden="true">↗</span>
              </button>

              <div className="hub-center">
                <TopologyPanel variant="hub" nodes={validNodes} selectedId={target?.id} onSelect={setTargetId} />
              </div>

              <button type="button" className="feature-card membership-feature" onClick={() => changeView("membership")}>
                <span className="feature-icon" aria-hidden="true">✣</span>
                <span className="feature-copy"><small>02 · CONFIGURE NODES</small><strong>Membership</strong><span>Add learners and commit cluster changes.</span></span>
                <span className="feature-arrow" aria-hidden="true">↗</span>
              </button>

              <button type="button" className="feature-card log-feature" onClick={() => changeView("log")}>
                <span className="feature-icon" aria-hidden="true">▤</span>
                <span className="feature-copy"><small>03 · INSPECT REPLICATION</small><strong>Leader log</strong><span>Review entries, terms, and commit status.</span></span>
                <span className="feature-arrow" aria-hidden="true">↗</span>
              </button>

              <button type="button" className="feature-card activity-feature" onClick={openActivity}>
                <span className="feature-icon" aria-hidden="true">◷</span>
                <span className="feature-copy"><small>04 · REVIEW RESPONSES</small><strong>Activity</strong><span>{history.length ? `${history.length} request${history.length === 1 ? "" : "s"} recorded this session.` : "See results and redirect paths here."}</span></span>
                <span className="feature-arrow" aria-hidden="true">↗</span>
              </button>
            </div>
          </div>

          <div id="view-console" role="tabpanel" aria-labelledby="tab-console" hidden={activeView !== "console"}>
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
                <div><span className="section-kicker">FEEDBACK</span><h2 id="activity-title" tabIndex={-1}>Activity</h2></div>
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
          </div>

          <div id="view-map" role="tabpanel" aria-labelledby="tab-map" hidden={activeView !== "map"}>
            <TopologyPanel nodes={validNodes} selectedId={target?.id} onSelect={setTargetId} />
          </div>

          <div id="view-membership" role="tabpanel" aria-labelledby="tab-membership" hidden={activeView !== "membership"}>
          <MembershipPanel target={target} nodes={validNodes} onResult={record} onAddedAddress={(endpoint) => {
            setNodes((current) => {
              const next = [...current.filter((node) => node.id !== endpoint.id), endpoint];
              saveNodes(safeStorage("local"), next);
              return next;
            });
          }} />
          </div>

          <div id="view-log" role="tabpanel" aria-labelledby="tab-log" hidden={activeView !== "log"}>
          <section className="panel log-panel" id="log" aria-labelledby="log-title">
            <div className="panel-heading">
              <div><span className="section-kicker">REPLICATION</span><h2 id="log-title">Leader log</h2></div>
              <button type="button" disabled={busy || !target} onClick={() => void requestLog(true)}>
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
          </div>
        </main>
      </div>
    </div>
  );
}
