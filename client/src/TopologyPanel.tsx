import { useRef, useState } from "react";
import { executeCall, type NodeEndpoint } from "./lib/raft-client";
import { classifyProbe, type ProbeObservation, type TopologySnapshot } from "./lib/topology";

type Props = {
  nodes: NodeEndpoint[];
  selectedId?: string;
  onSelect: (id: string) => void;
  onSnapshot?: (snapshot: TopologySnapshot) => void;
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
    case "leader": return "Leader · PONG";
    case "not-leader": return "Follower";
    case "no-quorum": return "No quorum";
    case "failed": return "No response";
    case "error": return "Error";
    default: return "Not checked";
  }
}

const shorten = (value: string, max: number) =>
  value.length > max ? `${value.slice(0, max - 1)}…` : value;

export function TopologyPanel({ nodes, selectedId, onSelect, onSnapshot }: Props) {
  const [snapshot, setSnapshot] = useState<TopologySnapshot | null>(null);
  const [scanning, setScanning] = useState(false);
  const inFlight = useRef(false);
  const addresses = JSON.stringify(nodes.map(({ id, url }) => [id, url]));
  const current = snapshot?.addresses === addresses ? snapshot : null;
  const canvasWidth = 960;
  const cardWidth = CARD_WIDTH;
  const height = Math.ceil(nodes.length / COLUMNS) * ROW_GAP + 22;

  const scan = async () => {
    if (inFlight.current || nodes.length === 0) return;
    inFlight.current = true;
    setScanning(true);
    try {
      const call = executeCall({ command: "ping", args: [], clientId: crypto.randomUUID(), seq: 1 });
      const observations = await Promise.all(nodes.map(async (node) => classifyProbe(await call(node))));
      const nextSnapshot = { addresses, checkedAt: new Date().toLocaleTimeString(), observations };
      setSnapshot(nextSnapshot);
      onSnapshot?.(nextSnapshot);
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

  const idPrefix = "map";

  return <section className="topology-panel" id="topology" aria-labelledby="topology-title">
    <div className="panel-heading">
      <div><h2 id="topology-title">Cluster topology</h2><p>Click a node to set it as the request target.</p></div>
      <div className="topology-actions">
        {current && <span className="topology-time" role="status">Checked {current.checkedAt}</span>}
        <button type="button" className="primary" disabled={scanning || nodes.length === 0}
          onClick={() => void scan()}>{scanning ? "Scanning…" : current ? "Refresh" : "Scan nodes"}</button>
      </div>
    </div>
    {nodes.length === 0 ? <p className="topology-empty">Add a valid node address to draw the map.</p> : <>
      <div className="topology-scroll" tabIndex={0} aria-label="Scroll node map horizontally if needed">
        <svg className="topology-canvas" viewBox={`0 0 ${canvasWidth} ${height}`} role="group"
          aria-label="Known addresses and observed Leader hints">
          <defs>
            <pattern id={`topology-grid-${idPrefix}`} width="24" height="24" patternUnits="userSpaceOnUse">
              <circle cx="1" cy="1" r="1" fill="#e6dfd4" />
            </pattern>
            <marker id={`topology-arrow-${idPrefix}`} viewBox="0 0 10 10" refX="8" refY="5"
              markerWidth="8" markerHeight="8" orient="auto-start-reverse">
              <path d="M 1 1 L 9 5 L 1 9 z" fill="#8b7355" />
            </marker>
          </defs>
          <rect width={canvasWidth} height={height} fill={`url(#topology-grid-${idPrefix})`} />
          {links.map(({ from, to }) => <line key={`${from}-${to}`} className="topology-link"
            {...lineBetween(position(from, nodes.length, false), position(to, nodes.length, false), false)}
            markerEnd={`url(#topology-arrow-${idPrefix})`} />)}
          {nodes.map((node, index) => {
            const observation = current?.observations[index];
            const selected = selectedId === node.id;
            const point = position(index, nodes.length, false);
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
              <text className="topology-node-name" x="-89" y="-16">{shorten(node.id, 19)}</text>
              <circle className="topology-node-dot" cx={cardWidth / 2 - 12} cy="-22" r="5" />
              <text className="topology-node-url" x="-89" y="4">{shorten(node.url, 29)}</text>
              <text className="topology-node-status" x="-89" y="28">{statusLabel(observation)}</text>
            </g>;
          })}
        </svg>
      </div>
      <div className="topology-legend">
        <span><i className="legend-dot leader" /> PONG: Leader with quorum</span>
        <span><i className="legend-dot not-leader" /> Not Leader reply</span>
        <span><i className="legend-line" /> Arrow: reported Leader hint</span>
      </div>
    </>}
  </section>;
}
