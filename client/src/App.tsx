import { useEffect, useMemo, useRef, useState, type CSSProperties, type FormEvent } from "react";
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
import { CustomSelect } from "./CustomSelect";
import { ChevronIcon } from "./ChevronIcon";
import { ConfirmDialog } from "./ConfirmDialog";
import { formatHeartbeat, formatRole, type ProbeObservation, type TopologySnapshot } from "./lib/topology";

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
type HistoryFilter = "all" | "ok" | "attention";
type LogFilter = "all" | "committed" | "pending";
type RightPanel = "inspector" | "membership" | "log";
type Confirmation = { kind: "remove-address"; index: number; nodeId: string } | { kind: "reset-addresses" };
type UiSettings = { packetMotion: boolean; packetSpeed: number; statusRefreshSeconds: number };

const SETTINGS_STORAGE_KEY = "raft-ui-settings";
const DEFAULT_UI_SETTINGS: UiSettings = { packetMotion: true, packetSpeed: 1, statusRefreshSeconds: 5 };
const SIDEBAR_LAYOUT_STORAGE_KEY = "raft-sidebar-layout";
type SidebarSizes = { left: number; right: number };
const DEFAULT_SIDEBAR_SIZES: SidebarSizes = { left: 260, right: 310 };

const commandTemplates = [
  { value: "", label: "Choose a template", detail: "Fill the command line" },
  { value: "ping()", label: "ping()", detail: "Check the cluster" },
  { value: 'get("key")', label: 'get("key")', detail: "Read a value" },
  { value: 'set("key", "value")', label: 'set("key", "value")', detail: "Write a value" },
  { value: 'strln("text")', label: 'strln("text")', detail: "Measure a string" },
  { value: 'del("key")', label: 'del("key")', detail: "Delete a key" },
  { value: 'append("key", "value")', label: 'append("key", "value")', detail: "Append to a value" },
  { value: "request_log()", label: "request_log()", detail: "Fetch the replicated log" },
];
const commandDescriptions: Record<CommandName, string> = {
  ping: "Check the cluster response",
  get: "Read a key",
  set: "Write a value",
  strln: "Measure a string",
  del: "Delete a key",
  append: "Add to a value",
};

const safeStorage = (kind: "local" | "session"): Storage | null => {
  try {
    return kind === "local" ? window.localStorage : window.sessionStorage;
  } catch {
    return null;
  }
};

function loadUiSettings(storage: Storage | null): UiSettings {
  try {
    const parsed: unknown = JSON.parse(storage?.getItem(SETTINGS_STORAGE_KEY) ?? "null");
    if (typeof parsed !== "object" || parsed === null) return DEFAULT_UI_SETTINGS;
    const saved = parsed as Partial<UiSettings>;
    const speed = Number(saved.packetSpeed);
    const refresh = Number(saved.statusRefreshSeconds);
    return {
      packetMotion: typeof saved.packetMotion === "boolean" ? saved.packetMotion : DEFAULT_UI_SETTINGS.packetMotion,
      packetSpeed: Number.isFinite(speed) ? Math.round(Math.min(2, Math.max(0.5, speed)) * 4) / 4 : DEFAULT_UI_SETTINGS.packetSpeed,
      statusRefreshSeconds: Number.isFinite(refresh)
        ? Math.round(Math.min(10, Math.max(2, refresh))) : DEFAULT_UI_SETTINGS.statusRefreshSeconds,
    };
  } catch {
    return DEFAULT_UI_SETTINGS;
  }
}

function loadSidebarSizes(storage: Storage | null): SidebarSizes {
  try {
    const parsed: unknown = JSON.parse(storage?.getItem(SIDEBAR_LAYOUT_STORAGE_KEY) ?? "null");
    if (typeof parsed !== "object" || parsed === null) return DEFAULT_SIDEBAR_SIZES;
    const saved = parsed as Partial<SidebarSizes>;
    const left = Number(saved.left);
    const right = Number(saved.right);
    return {
      left: Number.isFinite(left) ? Math.min(340, Math.max(220, left)) : DEFAULT_SIDEBAR_SIZES.left,
      right: Number.isFinite(right) ? Math.min(360, Math.max(260, right)) : DEFAULT_SIDEBAR_SIZES.right,
    };
  } catch {
    return DEFAULT_SIDEBAR_SIZES;
  }
}

const clock = () => new Date().toTimeString().slice(0, 8);

function SettingsIcon() {
  return <svg className="settings-icon" viewBox="0 0 20 20" aria-hidden="true">
    <path d="M8.5 2.3h3l.5 1.9a6.2 6.2 0 0 1 1.4.8l1.8-.7 1.5 2.6-1.4 1.3a6.6 6.6 0 0 1 0 1.6l1.4 1.3-1.5 2.6-1.8-.7a6.2 6.2 0 0 1-1.4.8l-.5 1.9h-3L8 13.8a6.2 6.2 0 0 1-1.4-.8l-1.8.7-1.5-2.6 1.4-1.3a6.6 6.6 0 0 1 0-1.6L3.3 6.9l1.5-2.6 1.8.7A6.2 6.2 0 0 1 8 4.2l.5-1.9Z" />
    <circle cx="10" cy="9" r="2.4" />
  </svg>;
}

function formatHopOutcome(outcome: string) {
  const redirect = /^NOT_LEADER -> (.+)$/.exec(outcome);
  if (redirect) return <>Not Leader <ChevronIcon direction="right" className="attempt-chevron" /> {redirect[1]}</>;
  return outcome.toLowerCase() === "unreachable" ? "Unreachable" : outcome;
}

function formatHopOutcomeText(outcome: string) {
  const redirect = /^NOT_LEADER -> (.+)$/.exec(outcome);
  if (redirect) return `Not Leader, redirected to ${redirect[1]}`;
  return outcome.toLowerCase() === "unreachable" ? "Unreachable" : outcome;
}

function hopOutcomeTone(outcome: string) {
  if (outcome === "OK") return "success";
  if (outcome.startsWith("NOT_LEADER -> ")) return "redirect";
  return outcome.toLowerCase().includes("unreachable") ? "unreachable" : "error";
}

function AttemptSequence({ item }: { item: HistoryItem }) {
  const [isExpanded, setIsExpanded] = useState(false);
  const lastHop = item.hops[item.hops.length - 1];

  return <section className="attempts" aria-label="Request attempts">
    <div className="attempts-heading">
      <span className="attempts-title">Request attempts <span className="attempt-count">{item.hops.length}</span></span>
      <button type="button" className="attempt-view-all" aria-expanded={isExpanded}
        aria-controls={`attempt-details-${item.id}`} onClick={() => setIsExpanded((expanded) => !expanded)}>
        {isExpanded ? "Hide details" : "View all"}
        <ChevronIcon direction={isExpanded ? "up" : "down"} className="attempt-view-chevron" />
      </button>
    </div>
    <ol className="attempt-progress" aria-label={`${item.hops.length} attempts in order`}
      style={{ gridTemplateColumns: `repeat(${item.hops.length}, minmax(0, 1fr))` }}>
      {item.hops.map((hop, index) => <li key={index}
        className={`attempt-progress-step ${hopOutcomeTone(hop.outcome)}${index === item.hops.length - 1 ? " current" : ""}`}
        aria-label={`Attempt ${index + 1}: ${hop.node.id}, ${formatHopOutcomeText(hop.outcome)}`}
        title={`Attempt ${index + 1}: ${hop.node.id} · ${formatHopOutcomeText(hop.outcome)}`}>
        <span className="attempt-marker">{index + 1}</span>
        <span className="attempt-progress-node">{hop.node.id}</span>
      </li>)}
    </ol>
    {!isExpanded && lastHop && <div className="attempt-last">
      <span>Last attempt</span>
      <strong className="mono">{lastHop.node.id}</strong>
      <span className={`attempt-outcome ${hopOutcomeTone(lastHop.outcome)}`}>
        <span className="attempt-status-dot" aria-hidden="true" />{formatHopOutcome(lastHop.outcome)}
      </span>
    </div>}
    <div id={`attempt-details-${item.id}`} hidden={!isExpanded}>
      {isExpanded && <ol className="attempt-list">
        {item.hops.map((hop, index) => <li key={index} className="attempt-row">
          <span className="attempt-number">{index + 1}</span>
          <span className="attempt-node mono">{hop.node.id}</span>
          <span className={`attempt-outcome ${hopOutcomeTone(hop.outcome)}`}>
            <span className="attempt-status-dot" aria-hidden="true" />{formatHopOutcome(hop.outcome)}
          </span>
        </li>)}
      </ol>}
    </div>
  </section>;
}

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
  const [rightPanel, setRightPanel] = useState<RightPanel>("inspector");
  const [isConfigurationCollapsed, setIsConfigurationCollapsed] = useState(false);
  const [isInspectorCollapsed, setIsInspectorCollapsed] = useState(false);
  const [isTraceOpen, setIsTraceOpen] = useState(false);
  const [isAddressEditorOpen, setIsAddressEditorOpen] = useState(false);
  const [addressEditIndex, setAddressEditIndex] = useState(0);
  const [confirmation, setConfirmation] = useState<Confirmation | null>(null);
  const [busy, setBusy] = useState(false);
  const [history, setHistory] = useState<HistoryItem[]>([]);
  const [logView, setLogView] = useState<LogView | null>(null);
  const [probeSnapshot, setProbeSnapshot] = useState<TopologySnapshot | null>(null);
  const [command, setCommand] = useState<CommandName>("ping");
  const [key, setKey] = useState("");
  const [value, setValue] = useState("");
  const [line, setLine] = useState("");
  const [lineError, setLineError] = useState<string | null>(null);
  const [transactionText, setTransactionText] = useState("");
  const [transactionError, setTransactionError] = useState<string | null>(null);
  const [transactionEditorOpen, setTransactionEditorOpen] = useState(false);
  const [historyFilter, setHistoryFilter] = useState<HistoryFilter>("all");
  const [logFilter, setLogFilter] = useState<LogFilter>("all");
  const [logQuery, setLogQuery] = useState("");
  const [copied, setCopied] = useState(false);
  const [uiSettings, setUiSettings] = useState(() => loadUiSettings(safeStorage("local")));
  const [isSettingsOpen, setIsSettingsOpen] = useState(false);
  const [sidebarSizes, setSidebarSizes] = useState(() => loadSidebarSizes(safeStorage("local")));
  const [isResizingSidebar, setIsResizingSidebar] = useState(false);
  const settingsAnchor = useRef<HTMLDivElement>(null);
  const settingsButton = useRef<HTMLButtonElement>(null);
  const sidebarResize = useRef<{ side: "left" | "right"; pointerId: number; startX: number; startWidth: number } | null>(null);
  const lineInput = useRef<HTMLInputElement>(null);
  const nextId = useRef(1);

  useEffect(() => {
    try {
      safeStorage("local")?.setItem(SETTINGS_STORAGE_KEY, JSON.stringify(uiSettings));
    } catch { /* Keep the current settings for this session if storage is unavailable. */ }
  }, [uiSettings]);

  useEffect(() => {
    const timer = window.setTimeout(() => {
      try {
        safeStorage("local")?.setItem(SIDEBAR_LAYOUT_STORAGE_KEY, JSON.stringify(sidebarSizes));
      } catch { /* Keep the current widths for this session if storage is unavailable. */ }
    }, 160);
    return () => window.clearTimeout(timer);
  }, [sidebarSizes]);

  useEffect(() => {
    if (!isSettingsOpen) return;
    const closeOnOutsidePointer = (event: PointerEvent) => {
      if (event.target instanceof Node && !settingsAnchor.current?.contains(event.target)) setIsSettingsOpen(false);
    };
    const closeOnEscape = (event: KeyboardEvent) => {
      if (event.key === "Escape") {
        setIsSettingsOpen(false);
        settingsButton.current?.focus();
      }
    };
    document.addEventListener("pointerdown", closeOnOutsidePointer);
    document.addEventListener("keydown", closeOnEscape);
    return () => {
      document.removeEventListener("pointerdown", closeOnOutsidePointer);
      document.removeEventListener("keydown", closeOnEscape);
    };
  }, [isSettingsOpen]);

  const validNodes = useMemo(() => usableNodes(nodes), [nodes]);
  const target = validNodes.find((node) => node.id === targetId) ?? validNodes[0];
  const activeAddressIndex = Math.max(0, Math.min(addressEditIndex, nodes.length - 1));
  const addressToEdit = nodes[activeAddressIndex];
  const pending = sessionState.pending;
  const currentProbe = probeSnapshot?.addresses === JSON.stringify(validNodes.map(({ id, url }) => [id, url]))
    ? probeSnapshot : null;
  const selectedProbe: ProbeObservation | undefined = target
    ? currentProbe?.observations[validNodes.findIndex((node) => node.id === target.id)]
    : undefined;
  const selectedStatus = target
    ? currentProbe?.statuses[validNodes.findIndex((node) => node.id === target.id)] ?? null
    : null;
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
        ...request,
        clientId: session.state.clientId,
      }));
      session.complete(request.seq, result);
      setSessionState(session.state);
      const label = request.command === "transaction"
        ? `#${request.seq} transaction(${request.operations.length} writes)`
        : `#${request.seq} ${formatCommand(request.command, request.args)}`;
      const outcome = request.command === "transaction"
        ? result.kind === "unknown" ? { status: "unknown" as const, text: `outcome unknown: ${result.reason}` }
          : result.response.ok ? { status: "ok" as const, text: JSON.stringify(result.response.result) }
            : { status: "error" as const, text: result.response.error }
        : describe(request.command, result);
      record(label, result.hops, outcome);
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

  const requestLog = async (openLog = false) => {
    if (busy || !target) return;
    setBusy(true);
    try {
      const result = await callWithRedirect(target, validNodes, requestLogCall());
      if (result.kind === "answered" && result.response.ok) {
        setLogView({ node: result.node.id, time: clock(), ...result.response.result });
        if (openLog) setRightPanel("log");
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
  const commandOptions = (Object.keys(COMMANDS) as CommandName[]).map((name) => ({
    value: name,
    label: name,
    detail: commandDescriptions[name],
  }));
  const nodeOptions = [
    {
      value: "",
      label: validNodes.length ? "Choose a node" : "No valid nodes",
      detail: validNodes.length ? "Select the target node" : "Add or fix a node address below",
    },
    ...validNodes.map(({ id, url }) => ({ value: id, label: id, detail: url })),
  ];
  const addressOptions = [
    { value: "", label: "Choose an address", detail: "Select a node to edit its ID and URL" },
    ...nodes.map((node, index) => ({
      value: String(index),
      label: node.id || `Unnamed node ${index + 1}`,
      detail: node.url || "No browser URL",
    })),
  ];

  const copyClientId = async () => {
    try {
      await navigator.clipboard.writeText(sessionState.clientId);
      setCopied(true);
      window.setTimeout(() => setCopied(false), 2000);
    } catch { setCopied(false); }
  };

  const updateUiSettings = (patch: Partial<UiSettings>) => {
    setUiSettings((settings) => ({ ...settings, ...patch }));
  };

  const resizeSidebar = (side: "left" | "right", width: number) => {
    const minimum = side === "left" ? 220 : 260;
    const maximum = side === "left" ? 340 : 360;
    const layoutWidth = document.querySelector(".raft-layout")?.clientWidth ?? window.innerWidth;
    const otherWidth = side === "left" ? sidebarSizes.right : sidebarSizes.left;
    const availableMaximum = Math.max(minimum, layoutWidth - otherWidth - 360);
    const nextWidth = Math.max(minimum, Math.min(maximum, availableMaximum, width));
    setSidebarSizes((current) => current[side] === nextWidth ? current : { ...current, [side]: nextWidth });
  };

  const handleSidebarResizeStart = (side: "left" | "right", event: React.PointerEvent<HTMLDivElement>) => {
    if (event.pointerType === "mouse" && event.button !== 0) return;
    sidebarResize.current = {
      side,
      pointerId: event.pointerId,
      startX: event.clientX,
      startWidth: sidebarSizes[side],
    };
    event.currentTarget.setPointerCapture(event.pointerId);
    setIsResizingSidebar(true);
    event.preventDefault();
  };

  const handleSidebarResizeMove = (event: React.PointerEvent<HTMLDivElement>) => {
    const active = sidebarResize.current;
    if (!active || active.pointerId !== event.pointerId) return;
    const delta = event.clientX - active.startX;
    resizeSidebar(active.side, active.startWidth + (active.side === "left" ? delta : -delta));
  };

  const handleSidebarResizeEnd = (event: React.PointerEvent<HTMLDivElement>) => {
    if (sidebarResize.current?.pointerId !== event.pointerId) return;
    if (event.currentTarget.hasPointerCapture(event.pointerId)) event.currentTarget.releasePointerCapture(event.pointerId);
    sidebarResize.current = null;
    setIsResizingSidebar(false);
  };

  const handleSidebarResizeKeyDown = (side: "left" | "right", event: React.KeyboardEvent<HTMLDivElement>) => {
    if (event.key !== "ArrowLeft" && event.key !== "ArrowRight") return;
    event.preventDefault();
    const physicalDirection = event.key === "ArrowRight" ? 1 : -1;
    const widthDirection = side === "left" ? physicalDirection : -physicalDirection;
    resizeSidebar(side, sidebarSizes[side] + widthDirection * (event.shiftKey ? 24 : 12));
  };

  const confirmAddressAction = () => {
    if (!confirmation) return;
    if (confirmation.kind === "remove-address") {
      const nextNodes = nodes.filter((_, index) => index !== confirmation.index);
      updateNodes(nextNodes);
      setAddressEditIndex(Math.max(0, Math.min(confirmation.index, nextNodes.length - 1)));
    } else {
      updateNodes(DEFAULT_NODES);
      setAddressEditIndex(0);
    }
    setConfirmation(null);
  };

  const appStyle = {
    "--config-sidebar-width": `${sidebarSizes.left}px`,
    "--inspector-sidebar-width": `${sidebarSizes.right}px`,
  } as CSSProperties;

  return <div style={appStyle} className={`raft-app${isConfigurationCollapsed ? " configuration-collapsed" : ""}${isInspectorCollapsed ? " inspector-collapsed" : ""}${isTraceOpen ? " trace-open" : ""}${isResizingSidebar ? " is-resizing-sidebar" : ""}`}>
    <header className="raft-header">
      <h1 className="app-title">Raft Visualizer</h1>
      <div className="settings-anchor" ref={settingsAnchor}>
        <button ref={settingsButton} type="button" className="settings-trigger" aria-expanded={isSettingsOpen}
          aria-haspopup="dialog" aria-controls="workspace-settings" onClick={() => setIsSettingsOpen((open) => !open)}>
          <SettingsIcon /><span>Settings</span><ChevronIcon direction={isSettingsOpen ? "up" : "down"} />
        </button>
        {isSettingsOpen && <section id="workspace-settings" className="settings-popover" role="dialog" aria-labelledby="settings-title">
          <div className="settings-heading">
            <div><h2 id="settings-title">Workspace settings</h2><p>Adjust motion and live status updates.</p></div>
            <button type="button" className="settings-close" aria-label="Close settings" onClick={() => setIsSettingsOpen(false)}>×</button>
          </div>
          <div className="settings-row settings-motion-row">
            <div><strong>Packet animation</strong><span>Show request and ACK packets on edges</span></div>
            <button type="button" role="switch" aria-checked={uiSettings.packetMotion} className="settings-switch"
              onClick={() => updateUiSettings({ packetMotion: !uiSettings.packetMotion })}>
              <span />
            </button>
          </div>
          <label className="settings-range-row" htmlFor="packet-speed">
            <span><strong>Packet speed</strong><output htmlFor="packet-speed">{uiSettings.packetSpeed.toFixed(2).replace(/0+$/, "").replace(/\.$/, "")}×</output></span>
            <input id="packet-speed" type="range" min="0.5" max="2" step="0.25" value={uiSettings.packetSpeed}
              onChange={(event) => updateUiSettings({ packetSpeed: Number(event.target.value) })} />
            <small><span>Slower</span><span>Faster</span></small>
          </label>
          <label className="settings-range-row" htmlFor="status-refresh">
            <span><strong>Status refresh</strong><output htmlFor="status-refresh">{uiSettings.statusRefreshSeconds} sec</output></span>
            <input id="status-refresh" type="range" min="2" max="10" step="1" value={uiSettings.statusRefreshSeconds}
              onChange={(event) => updateUiSettings({ statusRefreshSeconds: Number(event.target.value) })} />
            <small><span>More often</span><span>Less often</span></small>
          </label>
        </section>}
      </div>
    </header>

    <main className="raft-layout">
      <aside id="config-panel" className={`config-panel${isConfigurationCollapsed ? " is-collapsed" : ""}`} aria-label="Command controls">
        <button type="button" className="sidebar-edge-toggle sidebar-edge-toggle-left"
          aria-label={isConfigurationCollapsed ? "Show left sidebar" : "Hide left sidebar"}
          title={isConfigurationCollapsed ? "Show left sidebar" : "Hide left sidebar"}
          aria-expanded={!isConfigurationCollapsed} aria-controls="config-panel-scroll"
          onClick={() => setIsConfigurationCollapsed((collapsed) => !collapsed)}>
          <ChevronIcon direction={isConfigurationCollapsed ? "right" : "left"} />
        </button>
        {!isConfigurationCollapsed && <div className="sidebar-resize-handle sidebar-resize-handle-left" role="separator"
          aria-label="Resize command sidebar" aria-orientation="vertical" aria-valuemin={220} aria-valuemax={340}
          aria-valuenow={sidebarSizes.left} aria-valuetext={`${sidebarSizes.left} pixels`} tabIndex={0} title="Drag to resize · Use arrow keys"
          onPointerDown={(event) => handleSidebarResizeStart("left", event)} onPointerMove={handleSidebarResizeMove}
          onPointerUp={handleSidebarResizeEnd} onPointerCancel={handleSidebarResizeEnd} onLostPointerCapture={handleSidebarResizeEnd}
          onKeyDown={(event) => handleSidebarResizeKeyDown("left", event)} />}
        <div id="config-panel-scroll" className="config-panel-scroll">
          <section className="config-section console-panel" id="console" aria-labelledby="console-title">
            <div className="section-heading"><h2 id="console-title">Command</h2>{busy && <span className="busy-label" role="status"><span className="spinner" /> Waiting…</span>}</div>
            <form className="command-form" onSubmit={submitForm}>
              <CustomSelect label="Command" value={command} options={commandOptions}
                onChange={(value) => setCommand(value as CommandName)} />
              <label><span>Key</span><input value={key} disabled={fields.length < 1} placeholder="e.g. my-key"
                onChange={(event) => setKey(event.target.value)} /></label>
              <label><span>Value</span><input value={value} disabled={fields.length < 2}
                placeholder={fields.length < 2 ? "Not used" : "Can be empty"}
                onChange={(event) => setValue(event.target.value)} /></label>
              <button type="submit" className="primary send-button" disabled={locked}>Send command</button>
            </form>
            <div className="console-divider"><span>Command line</span></div>
            <form className="line-command" onSubmit={submitLine}>
              <div className="line-form">
                <span className="prompt-symbol" aria-hidden="true">$</span>
                <input ref={lineInput} value={line} placeholder='set("key", "value") or request_log()'
                  aria-label="Command line" aria-invalid={lineError !== null}
                  aria-describedby={lineError ? "line-error" : undefined}
                  onChange={(event) => { setLine(event.target.value); if (lineError) setLineError(null); }} />
              </div>
              <div className="line-actions">
                <CustomSelect label="Template" value={line} options={commandTemplates}
                  onChange={(template) => { setLine(template); setLineError(null); }} />
                <button type="submit" className="primary line-run" disabled={busy || !target}>Run</button>
              </div>
            </form>
            {lineError && <p className="error small" id="line-error" role="alert">{lineError}</p>}
            <button type="button" className="transaction-toggle" aria-expanded={transactionEditorOpen}
              aria-controls="transaction-editor" onClick={() => setTransactionEditorOpen((open) => !open)}>
              <span>Atomic transaction</span>
              <ChevronIcon direction={transactionEditorOpen ? "up" : "down"} />
            </button>
            {transactionEditorOpen && <div id="transaction-editor" className="transaction-editor">
              <form className="transaction-form" onSubmit={submitTransaction}>
                <label htmlFor="transaction-commands">One write command per line</label>
                <textarea id="transaction-commands" value={transactionText} aria-invalid={transactionError !== null}
                  aria-describedby={transactionError ? "transaction-error" : undefined}
                  placeholder={'set("k", "A")\nappend("k", "B")'}
                  onChange={(event) => { setTransactionText(event.target.value); if (transactionError) setTransactionError(null); }} />
                <button type="submit" className="primary" disabled={locked}>Run transaction</button>
              </form>
              {transactionError && <p className="error small" id="transaction-error" role="alert">{transactionError}</p>}
            </div>}
            {pending && !busy && <div className="pending" role="status">
              <div><strong>Request #{pending.seq} needs retry</strong><p className="mono">{pending.command === "transaction"
                ? `transaction(${pending.operations.length} writes)` : formatCommand(pending.command, pending.args)}</p>
                <p>Resend this same request before another data command.</p></div>
              <button type="button" className="primary" disabled={!target} onClick={() => void send(pending)}>Retry</button>
            </div>}
          </section>
        </div>
      </aside>

      <section className="topology-stage" aria-label="Cluster visualization">
        <TopologyPanel nodes={validNodes} selectedId={target?.id} onSelect={setTargetId} onSnapshot={setProbeSnapshot}
          packetMotion={uiSettings.packetMotion} packetSpeed={uiSettings.packetSpeed}
          statusRefreshSeconds={uiSettings.statusRefreshSeconds} />
      </section>

      <aside id="inspector-panel" className={`inspector-panel${isInspectorCollapsed ? " is-collapsed" : ""}`} aria-label="Node inspector">
        <button type="button" className="sidebar-edge-toggle sidebar-edge-toggle-right"
          aria-label={isInspectorCollapsed ? "Show right sidebar" : "Hide right sidebar"}
          title={isInspectorCollapsed ? "Show right sidebar" : "Hide right sidebar"}
          aria-expanded={!isInspectorCollapsed} aria-controls="inspector-panel-scroll"
          onClick={() => setIsInspectorCollapsed((collapsed) => !collapsed)}>
          <ChevronIcon direction={isInspectorCollapsed ? "left" : "right"} />
        </button>
        {!isInspectorCollapsed && <div className="sidebar-resize-handle sidebar-resize-handle-right" role="separator"
          aria-label="Resize node sidebar" aria-orientation="vertical" aria-valuemin={260} aria-valuemax={360}
          aria-valuenow={sidebarSizes.right} aria-valuetext={`${sidebarSizes.right} pixels`} tabIndex={0} title="Drag to resize · Use arrow keys"
          onPointerDown={(event) => handleSidebarResizeStart("right", event)} onPointerMove={handleSidebarResizeMove}
          onPointerUp={handleSidebarResizeEnd} onPointerCancel={handleSidebarResizeEnd} onLostPointerCapture={handleSidebarResizeEnd}
          onKeyDown={(event) => handleSidebarResizeKeyDown("right", event)} />}
        <div id="inspector-panel-scroll" className="inspector-panel-scroll">
          <div className="inspector-tabs" role="tablist" aria-label="Inspector views">
            {([ ["inspector", "Node"], ["membership", "Membership"], ["log", "Log"] ] as const).map(([id, label]) =>
              <button type="button" role="tab" key={id} aria-selected={rightPanel === id}
                aria-controls={`inspector-${id}`} onClick={() => setRightPanel(id)}>{label}</button>)}
          </div>
          <section id="inspector-inspector" role="tabpanel" hidden={rightPanel !== "inspector"} className="inspector-content">
            <div className="section-heading node-list-heading"><h2 id="nodes-title">Nodes</h2><span>{validNodes.length}</span></div>
            <div className="node-picker">
              <CustomSelect label="Target node" value={target?.id ?? ""} options={nodeOptions}
                disabled={validNodes.length === 0} onChange={(nodeId) => { if (nodeId) setTargetId(nodeId); }} />
            </div>
            <div className="address-editor">
              <button type="button" className="address-toggle" aria-expanded={isAddressEditorOpen}
                aria-controls="address-editor-panel" onClick={() => setIsAddressEditorOpen((open) => !open)}>
                Manage addresses <ChevronIcon direction={isAddressEditorOpen ? "up" : "down"} className="address-chevron" />
              </button>
              <div id="address-editor-panel" className="address-content" hidden={!isAddressEditorOpen}>
                <p className="muted small">Choose an address to edit its ID or browser URL. Node IDs must be unique.</p>
                <div className="address-manager">
                  <CustomSelect label="Address to edit" value={String(activeAddressIndex)} options={addressOptions}
                    onChange={(index) => { if (index !== "") setAddressEditIndex(Number(index)); }} />
                  {addressToEdit && <div className="address-row">
                    <label>ID<input value={addressToEdit.id} aria-label="Node ID"
                      aria-invalid={addressToEdit.id.trim() === "" || nodes.some((other, i) => i !== activeAddressIndex && other.id === addressToEdit.id)}
                      onChange={(event) => {
                        const id = event.target.value;
                        updateNodes(nodes.map((item, i) => i === activeAddressIndex ? { ...item, id } : item));
                        if (targetId === addressToEdit.id) setTargetId(id);
                      }} /></label>
                    <label>Browser URL<input value={addressToEdit.url} aria-label="Browser URL"
                      aria-invalid={!isValidEndpoint(addressToEdit)}
                      onChange={(event) => updateNodes(nodes.map((item, i) => i === activeAddressIndex ? { ...item, url: event.target.value } : item))} /></label>
                    <button type="button" className="icon-button" aria-label={`Remove address ${addressToEdit.id}`}
                      disabled={nodes.length === 1}
                      onClick={() => setConfirmation({ kind: "remove-address", index: activeAddressIndex, nodeId: addressToEdit.id })}>×</button>
                  </div>}
                </div>
                <div className="row address-actions">
                  <button type="button" onClick={() => {
                    let index = 1;
                    while (nodes.some((node) => node.id === `node-${index}`)) index++;
                    const nextNodes = [...nodes, { id: `node-${index}`, url: `http://127.0.0.1:${7000 + index}` }];
                    updateNodes(nextNodes);
                    setAddressEditIndex(nextNodes.length - 1);
                  }}>+ Add address</button>
                  <button type="button" className="ghost" onClick={() => setConfirmation({ kind: "reset-addresses" })}>Reset</button>
                </div>
              </div>
            </div>
            <div className="node-inspector-divider" />
            <div className="section-heading"><h2>Selected node</h2></div>
            {target ? <>
              <dl className="inspector-facts">
                <div><dt>Probe status</dt><dd className={`probe-state ${selectedProbe?.kind ?? "unchecked"}`}>
                  {selectedProbe?.kind === "leader" ? "Leader · quorum confirmed" :
                    selectedProbe?.kind === "not-leader" ? `Follower${selectedProbe.leaderHint ? ` · Leader ${selectedProbe.leaderHint}` : ""}` :
                    selectedProbe?.kind === "candidate" ? "Candidate · election in progress" :
                    selectedProbe?.kind === "learner" ? "Learner · catching up" :
                    selectedProbe?.kind === "no-quorum" ? "Leader replied without quorum" :
                    selectedProbe?.kind === "quorum-unknown" ? "Leader reachable · quorum unconfirmed" :
                    selectedProbe?.kind === "failed" ? "No response" :
                    selectedProbe?.kind === "error" ? "Probe returned an error" : "Not checked yet"}
                </dd></div>
                {selectedStatus && <>
                  <div><dt>Raft role</dt><dd>{formatRole(selectedStatus.role)}</dd></div>
                  <div><dt>Term · committed</dt><dd className="mono">{selectedStatus.term} · #{selectedStatus.commitIndex}</dd></div>
                  <div><dt>Last heartbeat</dt><dd>{formatHeartbeat(selectedStatus)}</dd></div>
                  <div><dt>Snapshot</dt><dd className="mono">#{selectedStatus.snapshotIndex} · term {selectedStatus.snapshotTerm}</dd></div>
                </>}
              </dl>
              {selectedProbe?.detail && <p className="inspector-note">
                {selectedProbe.detail === "unreachable" ? "Unreachable" : selectedProbe.detail}
              </p>}
            </> : <p className="muted">Add a node address to inspect it.</p>}
          </section>

          <div id="inspector-membership" role="tabpanel" hidden={rightPanel !== "membership"} className="inspector-content membership-mount">
            <MembershipPanel target={target} nodes={validNodes} onResult={record} onAddedAddress={(endpoint) => {
              setNodes((current) => {
                const next = [...current.filter((node) => node.id !== endpoint.id), endpoint];
                saveNodes(safeStorage("local"), next);
                return next;
              });
            }} />
          </div>

          <section id="inspector-log" role="tabpanel" hidden={rightPanel !== "log"} className="inspector-content inspector-log">
            <div className="panel-heading">
              <div><h2>Leader log</h2>{logView && <p>From {logView.node} · {formatLogSummary(logView)}</p>}</div>
              <button type="button" disabled={busy || !target} onClick={() => void requestLog(true)}>
                {logView ? "Refresh" : "Fetch log"}
              </button>
            </div>
            {logView ? <>
              <label className="log-search">Search entries
                <input value={logQuery} onChange={(event) => setLogQuery(event.target.value)} placeholder="Command, key, client…" />
              </label>
              <div className="segmented" aria-label="Filter log entries">
                {(["all", "committed", "pending"] as const).map((filter) =>
                  <button type="button" key={filter} aria-pressed={logFilter === filter} onClick={() => setLogFilter(filter)}>
                    {filter === "all" ? "All" : filter === "committed" ? "Committed" : "Pending"}
                  </button>)}
              </div>
              <p className="log-count">{visibleLog.length} of {logView.log.length} entries · fetched {logView.time}</p>
              {visibleLog.length === 0 ? <p className="empty-filter">{logView.log.length === 0 ? "No retained entries. Earlier entries may be in the snapshot." : "No entries match this view."}</p> :
                <div className="table-wrap"><table>
                  <thead><tr><th>Index</th><th>Term</th><th>Entry</th><th>Status</th></tr></thead>
                  <tbody>{visibleLog.map((entry) => <tr key={entry.index}>
                    <td className="mono">#{entry.index}</td><td>{entry.term}</td>
                    <td className="mono entry-detail">{entry.type === "transaction" ? JSON.stringify(entry.operations)
                      : entry.type === "command" && entry.command
                        ? [entry.command, ...(entry.args ?? []).map((arg) => JSON.stringify(arg))].join(" ")
                        : entry.type === "config" ? JSON.stringify(entry.config) : "—"}</td>
                    <td>{entry.index <= logView.commitIndex ? "Committed" : "Pending"}</td>
                  </tr>)}</tbody>
                </table></div>}
            </> : <p className="muted">Fetch the Leader log to inspect replicated entries.</p>}
          </section>
        </div>
      </aside>
    </main>

    <footer className={`trace-panel${isTraceOpen ? " open" : ""}`}>
      <div className="trace-header">
        <button type="button" className="trace-toggle" aria-expanded={isTraceOpen} onClick={() => setIsTraceOpen((open) => !open)}>
          <ChevronIcon direction={isTraceOpen ? "down" : "up"} /> Activity <span className="trace-total">{history.length}</span>
        </button>
        <span className="trace-summary">{history.filter((item) => item.status === "ok").length} successful · {history.filter((item) => item.status !== "ok").length} need attention</span>
        <div className="trace-tools">
          <div className="trace-filters" aria-label="Filter activity">
            {(["all", "ok", "attention"] as const).map((filter) => <button type="button" key={filter}
              aria-pressed={historyFilter === filter} onClick={() => setHistoryFilter(filter)}>
              {filter === "all" ? "All" : filter === "ok" ? "Success" : "Issues"}
            </button>)}
          </div>
          {history.length > 0 && <button type="button" className="trace-clear" onClick={() => setHistory([])}>Clear</button>}
          <button type="button" className="trace-client-id" onClick={() => void copyClientId()}
            title={sessionState.clientId} aria-label={copied ? "Client ID copied" : "Copy full client ID"}>
            <span>Client ID</span><strong className="mono">{sessionState.clientId.slice(0, 8)}</strong>
            <span className="trace-client-copy" aria-hidden="true">{copied ? "✓" : "⧉"}</span>
          </button>
        </div>
      </div>
      {isTraceOpen && <div className="trace-content">
        {history.length === 0 ? <p className="trace-empty">Send a command to see results and redirect paths here.</p> :
          visibleHistory.length === 0 ? <p className="trace-empty">No results in this filter.</p> :
            <ol className="history">{visibleHistory.map((item) => <li key={item.id} className={`history-item ${item.status}`}>
              <div className="history-top">
                <span className="mono">{item.label}</span>
                <span className={`history-status ${item.status}`}>{item.status === "ok" ? "Success" : item.status === "error" ? "Issue" : "Unknown"}</span>
                <time>{item.time}</time>
              </div>
              <div className={`result ${item.status}`}>{item.text}</div>
              {item.hops.length > 0 && <AttemptSequence item={item} />}
            </li>)}</ol>}
      </div>}
    </footer>

    <ConfirmDialog open={confirmation !== null}
      title={confirmation?.kind === "remove-address" ? "Remove saved address?" : "Reset saved addresses?"}
      description={confirmation?.kind === "remove-address"
        ? `The browser address for ${confirmation.nodeId || "this node"} will be removed from this client. Its Raft membership will not change.`
        : "This replaces the browser address list with the default node addresses."}
      confirmLabel={confirmation?.kind === "remove-address" ? "Remove address" : "Reset addresses"}
      tone={confirmation?.kind === "remove-address" ? "danger" : "normal"}
      onConfirm={confirmAddressAction} onCancel={() => setConfirmation(null)} />
  </div>;
}
