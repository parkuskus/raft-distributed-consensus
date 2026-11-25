import { useRef, useState } from "react";
import { executeCall, type NodeEndpoint } from "./lib/raft-client";
import { classifyProbe, type ProbeObservation } from "./lib/topology";

type Props = {
  variant?: "map" | "hub";
  nodes: NodeEndpoint[];
  selectedId?: string;
  onSelect: (id: string) => void;
};

type Snapshot = {
  addresses: string;
  checkedAt: string;
  observations: ProbeObservation[];
};

const CARD_WIDTH = 210;
const CARD_HEIGHT = 86;
const COLUMNS = 3;
const COLUMN_GAP = 310;
const ROW_GAP = 156;

function position(index: number, count: number, compact: boolean) {
  const row = Math.floor(index / COLUMNS);
  const first = row * COLUMNS;
  const rowCount = Math.min(COLUMNS, count - first);
  const column = index - first;
  const centerX = compact ? 380 : 480;
  const columnGap = compact ? 245 : COLUMN_GAP;
  return { x: centerX + (column - (rowCount - 1) / 2) * columnGap, y: 88 + row * ROW_GAP };
}

function lineBetween(from: { x: number; y: number }, to: { x: number; y: number }, compact: boolean) {
  const dx = to.x - from.x;
  const dy = to.y - from.y;
  const cardWidth = compact ? 170 : CARD_WIDTH;
  const offset = Math.min(dx === 0 ? Infinity : (cardWidth / 2 + 8) / Math.abs(dx),
    dy === 0 ? Infinity : (CARD_HEIGHT / 2 + 8) / Math.abs(dy));
  return {
    x1: from.x + dx * offset,
    y1: from.y + dy * offset,
    x2: to.x - dx * offset,
    y2: to.y - dy * offset,
  };
}

function statusLabel(observation?: ProbeObservation) {
  switch (observation?.kind) {
    case "leader": return "LEADER · PONG";
    case "not-leader": return "NOT LEADER";
    case "no-quorum": return "NO QUORUM";
    case "failed": return "PROBE FAILED";
    case "error": return "ERROR";
    default: return "NOT CHECKED";
  }
}

const shorten = (value: string, max: number) =>
  value.length > max ? `${value.slice(0, max - 1)}…` : value;

export function TopologyPanel({ variant = "map", nodes, selectedId, onSelect }: Props) {
  const [snapshot, setSnapshot] = useState<Snapshot | null>(null);
  const [scanning, setScanning] = useState(false);
  const inFlight = useRef(false);
  const addresses = JSON.stringify(nodes.map(({ id, url }) => [id, url]));
  const current = snapshot?.addresses === addresses ? snapshot : null;
  const compact = variant === "hub";
  const canvasWidth = compact ? 760 : 960;
  const cardWidth = compact ? 170 : CARD_WIDTH;
  const height = Math.ceil(nodes.length / COLUMNS) * ROW_GAP + 22;

  const scan = async () => {
    if (inFlight.current || nodes.length === 0) return;
    inFlight.current = true;
    setScanning(true);
    try {
      const call = executeCall({ command: "ping", args: [], clientId: crypto.randomUUID(), seq: 1 });
      const observations = await Promise.all(nodes.map(async (node) => classifyProbe(await call(node))));
      setSnapshot({ addresses, checkedAt: new Date().toLocaleTimeString(), observations });
    } finally {
      inFlight.current = false;
      setScanning(false);
    }
  };

  const links = current?.observations.flatMap((observation, index) => {
    if (observation.kind !== "not-leader" || !observation.leaderHint) return [];
    const matches = nodes.flatMap((node, nodeIndex) => node.id === observation.leaderHint ? [nodeIndex] : []);
    if (matches.length !== 1 || matches[0] === index) return [];
    return [{ from: index, to: matches[0] }];
  }) ?? [];

  const isHub = compact;
  const idPrefix = isHub ? "hub" : "map";

  return <section className={`panel topology-panel${isHub ? " topology-hub-panel" : ""}`} id={isHub ? "cluster-topology" : "topology"} aria-labelledby="topology-title">
    <div className="panel-heading">
      <div><span className="section-kicker">{isHub ? "CLUSTER CONTAINER" : "OBSERVED ROUTING"}</span><h2 id="topology-title">{isHub ? "Raft cluster" : "Node map"}</h2></div>
      <div className="topology-actions">
        <span className="topology-time" role="status">{scanning ? "Checking addresses…" : current
          ? `Checked ${current.checkedAt}` : "No scan yet"}</span>
        <button type="button" className="primary" disabled={scanning || nodes.length === 0}
          onClick={() => void scan()}>{scanning ? "Scanning…" : current ? "Refresh map" : "Scan nodes"}</button>
      </div>
    </div>
    <p className="section-description">{isHub ? "Inspect known nodes and the Leader hints they report." : "Each card is a browser address. Scan to see direct ping replies and any Leader hints returned by nodes."}</p>
    {nodes.length === 0 ? <p className="topology-empty">Add a valid node address to draw the map.</p> : <>
      <p className="topology-scroll-hint">Swipe the map sideways to see every node <span aria-hidden="true">→</span></p>
      <div className="topology-scroll" tabIndex={0} aria-label="Scroll node map horizontally if needed">
        <svg className="topology-canvas" viewBox={`0 0 ${canvasWidth} ${height}`} role="group"
          aria-label="Known addresses and observed Leader hints">
          <defs>
            <pattern id={`topology-grid-${idPrefix}`} width="24" height="24" patternUnits="userSpaceOnUse">
              <circle cx="1" cy="1" r="1" fill="#dce4f2" />
            </pattern>
            <marker id={`topology-arrow-${idPrefix}`} viewBox="0 0 10 10" refX="8" refY="5"
              markerWidth="8" markerHeight="8" orient="auto-start-reverse">
              <path d="M 1 1 L 9 5 L 1 9 z" fill="#6776cf" />
            </marker>
          </defs>
          <rect width={canvasWidth} height={height} fill={`url(#topology-grid-${idPrefix})`} />
          {links.map(({ from, to }) => <line key={`${from}-${to}`} className="topology-link"
            {...lineBetween(position(from, nodes.length, compact), position(to, nodes.length, compact), compact)}
            markerEnd={`url(#topology-arrow-${idPrefix})`} />)}
          {nodes.map((node, index) => {
            const observation = current?.observations[index];
            const selected = selectedId === node.id;
            const point = position(index, nodes.length, compact);
            return <g key={`${index}-${node.id}`} className={`topology-node ${observation?.kind ?? "unchecked"}${selected ? " selected" : ""}`}
              transform={`translate(${point.x} ${point.y})`} role="button" tabIndex={0}
              aria-pressed={selected} aria-label={`Select ${node.id} at ${node.url} as target. ${observation?.detail ?? "Not checked"}`}
              onClick={() => onSelect(node.id)}
              onKeyDown={(event) => {
                if (event.key === "Enter" || event.key === " ") {
                  event.preventDefault();
                  onSelect(node.id);
                }
              }}>
              <title>{`${node.id} · ${node.url} · ${observation?.detail ?? "Not checked"}`}</title>
              <rect className="topology-node-card" x={-cardWidth / 2} y={-CARD_HEIGHT / 2}
                width={cardWidth} height={CARD_HEIGHT} rx="13" />
              <text className="topology-node-name" x={compact ? "-70" : "-89"} y="-16">{shorten(node.id, compact ? 16 : 19)}</text>
              <circle className="topology-node-dot" cx={cardWidth / 2 - 12} cy="-22" r="5" />
              <text className="topology-node-url" x={compact ? "-70" : "-89"} y="4">{shorten(node.url, compact ? 23 : 29)}</text>
              <text className="topology-node-status" x={compact ? "-70" : "-89"} y="28">{statusLabel(observation)}</text>
              {selected && <text className="topology-node-target" x={cardWidth / 2 - 12} y="28" textAnchor="end">TARGET</text>}
            </g>;
          })}
        </svg>
      </div>
      <div className="topology-legend">
        <span><i className="legend-dot leader" /> PONG: Leader with quorum</span>
        <span><i className="legend-dot not-leader" /> Not Leader reply</span>
        <span><i className="legend-line" /> Arrow: reported Leader hint</span>
      </div>
      <ul className="topology-observations" aria-label="Node probe results">
        {nodes.map((node, index) => <li key={`${index}-${node.id}`}>
          <strong>{node.id}</strong><span>{current?.observations[index]?.detail ?? "Not checked"}</span>
        </li>)}
      </ul>
      <p className="topology-caveat">Hints are replies from this scan, not replication links. Addresses come from this browser and may differ from cluster membership.</p>
    </>}
  </section>;
}
