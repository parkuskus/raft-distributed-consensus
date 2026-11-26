import { useEffect, useRef, useState } from "react";
import type { NodeStatusResponse } from "@raft/shared";
import { executeCall, nodeStatusCall, type NodeEndpoint } from "./lib/raft-client";
import { classifyProbe, formatHeartbeat, formatRole, type ProbeObservation, type QuorumObservation, type TopologySnapshot } from "./lib/topology";
import { ChevronIcon } from "./ChevronIcon";

type Props = {
  nodes: NodeEndpoint[];
  selectedId?: string;
  onSelect: (id: string) => void;
  onSnapshot?: (snapshot: TopologySnapshot) => void;
  packetMotion: boolean;
  packetSpeed: number;
  statusRefreshSeconds: number;
};

const NODE_WIDTH = 90;
const NODE_HEIGHT = 90;
const COLUMNS = 3;
const COLUMN_GAP = 310;
const ROW_GAP = 156;
const MIN_MAP_SCALE = 0.06;
const MAX_MAP_SCALE = 3.25;
const BASE_PACKET_DURATION_SECONDS = 1.8;

type MapView = { scale: number; x: number; y: number };
type Point = { x: number; y: number };
type PointerPosition = Point;
type MapGesture =
  | { kind: "pan"; pointerId: number; start: Point; origin: MapView }
  | { kind: "pinch"; pointerIds: [number, number]; startDistance: number; startScale: number; anchor: Point }
  | null;
type NodeDrag = { pointerId: number; index: number; start: Point; startClient: Point; origin: Point; moved: boolean };

const INITIAL_MAP_VIEW: MapView = { scale: 1, x: 0, y: 0 };

function constrainMapView(view: MapView): MapView {
  const scale = Math.max(MIN_MAP_SCALE, Math.min(MAX_MAP_SCALE, view.scale));
  return { ...view, scale };
}

function distanceBetween(a: Point, b: Point) {
  return Math.hypot(b.x - a.x, b.y - a.y);
}

function position(index: number, count: number) {
  const row = Math.floor(index / COLUMNS);
  const first = row * COLUMNS;
  const rowCount = Math.min(COLUMNS, count - first);
  const column = index - first;
  return { x: 480 + (column - (rowCount - 1) / 2) * COLUMN_GAP, y: 88 + row * ROW_GAP };
}

function lineBetween(from: { x: number; y: number }, to: { x: number; y: number }) {
  const dx = to.x - from.x;
  const dy = to.y - from.y;
  const offset = (Math.max(NODE_WIDTH, NODE_HEIGHT) / 2 + 8) / Math.hypot(dx, dy);
  return {
    x1: from.x + dx * offset,
    y1: from.y + dy * offset,
    x2: to.x - dx * offset,
    y2: to.y - dy * offset,
  };
}

const shorten = (value: string, max: number) =>
  value.length > max ? `${value.slice(0, max - 1)}…` : value;

export function TopologyPanel({ nodes, selectedId, onSelect, onSnapshot, packetMotion, packetSpeed, statusRefreshSeconds }: Props) {
  const [snapshot, setSnapshot] = useState<TopologySnapshot | null>(null);
  const [scanning, setScanning] = useState(false);
  const [autoRefresh, setAutoRefresh] = useState(true);
  const [isMonitorCollapsed, setIsMonitorCollapsed] = useState(false);
  const [mapView, setMapViewState] = useState(INITIAL_MAP_VIEW);
  const [isPanning, setIsPanning] = useState(false);
  const [isDraggingNode, setIsDraggingNode] = useState(false);
  const [hasCustomLayout, setHasCustomLayout] = useState(false);
  const [nodePositions, setNodePositions] = useState<Point[]>(() => nodes.map((_, index) => position(index, nodes.length)));
  const inFlight = useRef(false);
  const svgRef = useRef<SVGSVGElement>(null);
  const mapViewRef = useRef(mapView);
  const nodePositionsRef = useRef(nodePositions);
  const pointers = useRef(new Map<number, PointerPosition>());
  const gesture = useRef<MapGesture>(null);
  const nodeDrag = useRef<NodeDrag | null>(null);
  const suppressNodeClick = useRef(false);
  const scanRef = useRef<() => Promise<void>>(() => Promise.resolve());
  const addresses = JSON.stringify(nodes.map(({ id, url }) => [id, url]));
  const current = snapshot?.addresses === addresses ? snapshot : null;
  const canvasWidth = 960;
  const height = Math.ceil(nodes.length / COLUMNS) * ROW_GAP + 22;

  const updateMapView = (next: MapView) => {
    const constrained = constrainMapView(next);
    mapViewRef.current = constrained;
    setMapViewState(constrained);
  };

  const updateNodePosition = (index: number, point: Point) => {
    const next = nodePositionsRef.current.map((current, currentIndex) => currentIndex === index ? point : current);
    nodePositionsRef.current = next;
    setNodePositions(next);
  };

  const pointInMap = (clientX: number, clientY: number): Point => {
    const svg = svgRef.current;
    const matrix = svg?.getScreenCTM();
    if (!svg || !matrix) return { x: canvasWidth / 2, y: height / 2 };
    const point = svg.createSVGPoint();
    point.x = clientX;
    point.y = clientY;
    const local = point.matrixTransform(matrix.inverse());
    return { x: local.x, y: local.y };
  };

  const zoomAt = (point: Point, factor: number) => {
    const currentView = mapViewRef.current;
    const scale = Math.max(MIN_MAP_SCALE, Math.min(MAX_MAP_SCALE, currentView.scale * factor));
    const ratio = scale / currentView.scale;
    updateMapView({
      scale,
      x: point.x - (point.x - currentView.x) * ratio,
      y: point.y - (point.y - currentView.y) * ratio,
    });
  };

  const zoomAroundCenter = (factor: number) => zoomAt({ x: canvasWidth / 2, y: height / 2 }, factor);

  const handlePointerDown = (event: React.PointerEvent<HTMLDivElement>) => {
    if (event.pointerType === "mouse" && event.button !== 0) return;
    const target = event.target;
    if (target instanceof Element && target.closest(".topology-node, .topology-viewport-controls")) return;

    const viewport = event.currentTarget;
    const point = pointInMap(event.clientX, event.clientY);
    pointers.current.set(event.pointerId, point);
    viewport.setPointerCapture(event.pointerId);
    event.preventDefault();

    const active = [...pointers.current.entries()];
    if (active.length >= 2) {
      const [first, second] = active;
      const midpoint = { x: (first[1].x + second[1].x) / 2, y: (first[1].y + second[1].y) / 2 };
      const currentView = mapViewRef.current;
      gesture.current = {
        kind: "pinch",
        pointerIds: [first[0], second[0]],
        startDistance: Math.max(1, distanceBetween(first[1], second[1])),
        startScale: currentView.scale,
        anchor: {
          x: (midpoint.x - currentView.x) / currentView.scale,
          y: (midpoint.y - currentView.y) / currentView.scale,
        },
      };
      setIsPanning(false);
      return;
    }

    gesture.current = { kind: "pan", pointerId: event.pointerId, start: point, origin: mapViewRef.current };
  };

  const handlePointerMove = (event: React.PointerEvent<HTMLDivElement>) => {
    if (!pointers.current.has(event.pointerId)) return;
    const point = pointInMap(event.clientX, event.clientY);
    pointers.current.set(event.pointerId, point);

    const activeGesture = gesture.current;
    if (activeGesture?.kind === "pan" && activeGesture.pointerId === event.pointerId) {
      if (distanceBetween(activeGesture.start, point) > 1) setIsPanning(true);
      updateMapView({
        ...activeGesture.origin,
        x: activeGesture.origin.x + point.x - activeGesture.start.x,
        y: activeGesture.origin.y + point.y - activeGesture.start.y,
      });
      return;
    }

    if (activeGesture?.kind === "pinch") {
      const first = pointers.current.get(activeGesture.pointerIds[0]);
      const second = pointers.current.get(activeGesture.pointerIds[1]);
      if (!first || !second) return;
      const midpoint = { x: (first.x + second.x) / 2, y: (first.y + second.y) / 2 };
      const scale = activeGesture.startScale * distanceBetween(first, second) / activeGesture.startDistance;
      setIsPanning(true);
      updateMapView({ scale, x: midpoint.x - activeGesture.anchor.x * scale, y: midpoint.y - activeGesture.anchor.y * scale });
    }
  };

  const handlePointerEnd = (event: React.PointerEvent<HTMLDivElement>) => {
    const viewport = event.currentTarget;
    pointers.current.delete(event.pointerId);
    if (viewport.hasPointerCapture(event.pointerId)) viewport.releasePointerCapture(event.pointerId);

    const activeGesture = gesture.current;
    const endedGesture = activeGesture?.kind === "pinch"
      ? activeGesture.pointerIds.includes(event.pointerId)
      : activeGesture?.kind === "pan" && activeGesture.pointerId === event.pointerId;
    if (!endedGesture) return;

    const remaining = [...pointers.current.entries()][0];
    if (remaining) {
      gesture.current = {
        kind: "pan",
        pointerId: remaining[0],
        start: { x: remaining[1].x, y: remaining[1].y },
        origin: mapViewRef.current,
      };
    } else {
      gesture.current = null;
    }
    setIsPanning(false);
  };

  const handleWheel = (event: React.WheelEvent<HTMLDivElement>) => {
    const target = event.target;
    if (target instanceof Element && target.closest(".topology-viewport-controls")) return;
    event.preventDefault();
    const delta = event.deltaMode === 1 ? event.deltaY * 16
      : event.deltaMode === 2 ? event.deltaY * event.currentTarget.clientHeight : event.deltaY;
    zoomAt(pointInMap(event.clientX, event.clientY), Math.exp(-delta * 0.0015));
  };

  const handleNodePointerDown = (event: React.PointerEvent<SVGGElement>, index: number) => {
    if (event.pointerType === "mouse" && event.button !== 0) return;
    const point = pointInMap(event.clientX, event.clientY);
    const origin = nodePositionsRef.current[index] ?? position(index, nodes.length);
    nodeDrag.current = {
      pointerId: event.pointerId,
      index,
      start: point,
      startClient: { x: event.clientX, y: event.clientY },
      origin,
      moved: false,
    };
    event.currentTarget.setPointerCapture(event.pointerId);
    event.stopPropagation();
  };

  const handleNodePointerMove = (event: React.PointerEvent<SVGGElement>) => {
    const activeDrag = nodeDrag.current;
    if (!activeDrag || activeDrag.pointerId !== event.pointerId) return;
    event.stopPropagation();

    const clientDelta = distanceBetween(activeDrag.startClient, { x: event.clientX, y: event.clientY });
    if (!activeDrag.moved && clientDelta < 3) return;
    if (!activeDrag.moved) {
      activeDrag.moved = true;
      setIsDraggingNode(true);
      setHasCustomLayout(true);
    }

    const point = pointInMap(event.clientX, event.clientY);
    const scale = mapViewRef.current.scale;
    updateNodePosition(activeDrag.index, {
      x: activeDrag.origin.x + (point.x - activeDrag.start.x) / scale,
      y: activeDrag.origin.y + (point.y - activeDrag.start.y) / scale,
    });
  };

  const handleNodePointerEnd = (event: React.PointerEvent<SVGGElement>) => {
    const activeDrag = nodeDrag.current;
    if (!activeDrag || activeDrag.pointerId !== event.pointerId) return;
    event.stopPropagation();
    if (event.currentTarget.hasPointerCapture(event.pointerId)) event.currentTarget.releasePointerCapture(event.pointerId);
    nodeDrag.current = null;
    setIsDraggingNode(false);
    if (activeDrag.moved) {
      suppressNodeClick.current = true;
      window.setTimeout(() => { suppressNodeClick.current = false; }, 0);
    }
  };

  const resetNodeLayout = () => {
    const defaults = Array.from({ length: nodes.length }, (_, index) => position(index, nodes.length));
    nodePositionsRef.current = defaults;
    setNodePositions(defaults);
    setHasCustomLayout(false);
    updateMapView(INITIAL_MAP_VIEW);
  };

  useEffect(() => {
    mapViewRef.current = INITIAL_MAP_VIEW;
    setMapViewState(INITIAL_MAP_VIEW);
    const defaults = Array.from({ length: nodes.length }, (_, index) => position(index, nodes.length));
    nodePositionsRef.current = defaults;
    setNodePositions(defaults);
    setHasCustomLayout(false);
    pointers.current.clear();
    gesture.current = null;
    nodeDrag.current = null;
    setIsPanning(false);
    setIsDraggingNode(false);
  }, [addresses, nodes.length]);

  const scan = async () => {
    if (inFlight.current || nodes.length === 0) return;
    inFlight.current = true;
    setScanning(true);
    try {
      const inspect = async (node: NodeEndpoint): Promise<{
        status: NodeStatusResponse | null;
        observation: ProbeObservation;
        latencyMs: number;
      }> => {
        const startedAt = performance.now();
        const statusResult = await nodeStatusCall()(node);
        const latencyMs = Math.round(performance.now() - startedAt);
        if (!statusResult.ok) {
          // Older servers can still be probed for reachability and their Leader hint.
          if (statusResult.reason.startsWith("invalid response")) {
            const legacyProbe = await executeCall({ command: "ping", args: [], clientId: crypto.randomUUID(), seq: 1 })(node);
            return { status: null, observation: classifyProbe(legacyProbe), latencyMs };
          }
          return { status: null, observation: { kind: "failed", detail: statusResult.reason } as ProbeObservation, latencyMs };
        }

        const status = statusResult.value;
        if (status.role === "LEADER") {
          const probe = await executeCall({ command: "ping", args: [], clientId: crypto.randomUUID(), seq: 1 })(node);
          const result = classifyProbe(probe);
          const observation = !probe.ok
            ? { kind: "quorum-unknown" as const, detail: `Leader reachable · quorum check ${probe.reason}` }
            : result;
          return { status, observation, latencyMs };
        }
        if (status.role === "FOLLOWER") return {
          status,
          observation: { kind: "not-leader", detail: status.leader ? `Leader hint: ${status.leader.id}` : "Leader not known", leaderHint: status.leader?.id },
          latencyMs,
        };
        if (status.role === "CANDIDATE") return {
          status, observation: { kind: "candidate", detail: "Election in progress" }, latencyMs,
        };
        return { status, observation: { kind: "learner", detail: "Catching up as a learner" }, latencyMs };
      };
      const results = await Promise.all(nodes.map(inspect));
      const observations = results.map(({ observation }) => observation);
      const statuses = results.map(({ status }) => status);
      const latencies = results.map(({ latencyMs }) => latencyMs);
      const reportedLeaders = statuses.flatMap((status, index) =>
        status?.role === "LEADER" || observations[index].kind === "leader" || observations[index].kind === "no-quorum"
          ? [index] : []);
      const quorum: QuorumObservation = reportedLeaders.some((index) => observations[index].kind === "leader")
        ? "confirmed"
        : reportedLeaders.some((index) => observations[index].kind === "no-quorum")
          ? "unavailable"
          : reportedLeaders.length > 0 || observations.some((observation) => observation.leaderHint)
            ? "unknown" : "no-leader";
      const nextSnapshot = { addresses, checkedAt: new Date().toLocaleTimeString(), observations, statuses, latencies, quorum };
      setSnapshot(nextSnapshot);
      onSnapshot?.(nextSnapshot);
    } finally {
      inFlight.current = false;
      setScanning(false);
    }
  };
  scanRef.current = scan;

  useEffect(() => {
    if (!autoRefresh || nodes.length === 0) return;
    void scanRef.current();
  }, [addresses, autoRefresh, nodes.length]);

  useEffect(() => {
    if (!autoRefresh || nodes.length === 0) return;
    const timer = window.setInterval(() => void scanRef.current(), statusRefreshSeconds * 1000);
    return () => window.clearInterval(timer);
  }, [autoRefresh, nodes.length, statusRefreshSeconds]);

  const links = current?.observations.flatMap((observation, index) => {
    if (observation.kind !== "not-leader" || !observation.leaderHint) return [];
    const matches = nodes.flatMap((node, nodeIndex) => node.id === observation.leaderHint ? [nodeIndex] : []);
    if (matches.length !== 1 || matches[0] === index) return [];
    return [{ from: index, to: matches[0] }];
  }) ?? [];

  const leaderIndexes = current ? current.statuses.flatMap((status, index) =>
    status?.role === "LEADER" || current.observations[index].kind === "leader" || current.observations[index].kind === "no-quorum"
      ? [index] : []) : [];
  const confirmedLeaderIndex = leaderIndexes.find((index) => current?.observations[index].kind === "leader");
  const visibleLeaderIndex = confirmedLeaderIndex ?? leaderIndexes[0];
  const hintedLeader = current?.statuses.find((status) => status?.leader)?.leader ?? null;
  const representativeStatus = current
    ? (visibleLeaderIndex === undefined ? current.statuses.find((status) => status !== null) : current.statuses[visibleLeaderIndex]) ?? null
    : null;
  const leaderLabel = visibleLeaderIndex !== undefined
    ? `${nodes[visibleLeaderIndex]?.id ?? "Unknown"}${current?.observations[visibleLeaderIndex].kind === "leader" ? "" : " · quorum unconfirmed"}`
    : hintedLeader ? `${hintedLeader.id} · outside address list`
      : current?.statuses.some((status) => status?.role === "CANDIDATE") ? "Election in progress"
        : current ? "Not detected" : scanning ? "Checking…" : "Waiting for status";
  const onlineCount = current ? current.statuses.reduce((count, status, index) =>
    count + (status !== null || current.observations[index].kind !== "failed" ? 1 : 0), 0) : 0;
  const observedTerm = current?.statuses.reduce((highest, status) => status ? Math.max(highest, status.term) : highest, -1);
  const quorumLabel = current?.quorum === "confirmed" ? "Available"
    : current?.quorum === "unavailable" ? "Unavailable"
      : current?.quorum === "no-leader" ? current.statuses.some((status) => status?.role === "CANDIDATE")
        ? "Election in progress" : "No Leader"
        : scanning ? "Checking…" : "Unknown";
  const votingConfigLabel = representativeStatus?.configuration.phase === "joint"
    ? `Joint · ${representativeStatus.configuration.oldVoters.length} → ${representativeStatus.configuration.newVoters.length}`
    : representativeStatus ? `${representativeStatus.configuration.voters.length} voters` : "Unknown";

  const idPrefix = "map";

  return <section className="topology-panel" id="topology" aria-labelledby="topology-title">
    <div className="panel-heading">
      <div><h2 id="topology-title">Cluster topology</h2><p>Click to target · Drag nodes to arrange · Drag empty space to pan · Scroll or pinch to zoom.</p></div>
      <div className="topology-actions">
        <span className={`topology-live-indicator${autoRefresh ? " active" : " paused"}`}>
          <i aria-hidden="true" />{autoRefresh ? `Live · ${statusRefreshSeconds} sec` : "Updates paused"}
        </span>
        {current && <span className="topology-time">Checked {current.checkedAt}</span>}
        <button type="button" className="topology-pause" aria-pressed={!autoRefresh}
          onClick={() => setAutoRefresh((enabled) => !enabled)}>{autoRefresh ? "Pause" : "Resume"}</button>
        <button type="button" className="primary" disabled={scanning || nodes.length === 0}
          onClick={() => void scan()}>{scanning ? "Updating…" : current ? "Refresh status" : "Check status"}</button>
      </div>
    </div>
    {nodes.length === 0 ? <p className="topology-empty">Add a valid node address to draw the map.</p> : <>
      <section className="cluster-monitor" aria-label="Live cluster status">
        <div className="cluster-monitor-heading">
          <strong>Cluster status</strong>
          {isMonitorCollapsed && <span className="cluster-monitor-peek">{leaderLabel} · Quorum {quorumLabel}</span>}
          <button type="button" className="cluster-monitor-toggle" aria-expanded={!isMonitorCollapsed}
            aria-controls="cluster-monitor-details" onClick={() => setIsMonitorCollapsed((collapsed) => !collapsed)}>
            {isMonitorCollapsed ? "Show status" : "Hide status"}
            <ChevronIcon direction={isMonitorCollapsed ? "down" : "up"} />
          </button>
        </div>
        <div id="cluster-monitor-details" hidden={isMonitorCollapsed}>
          <div className="cluster-summary">
            <div className="cluster-metric"><span>Leader</span><strong>{leaderLabel}</strong></div>
            <div className={`cluster-metric quorum-${current?.quorum ?? "unknown"}`}><span>Quorum</span><strong>{quorumLabel}</strong></div>
            <div className="cluster-metric"><span>Addresses responding</span><strong>{current ? `${onlineCount} / ${nodes.length}` : "—"}</strong></div>
            <div className="cluster-metric"><span>Highest term · voting config</span>
              <strong>{observedTerm === undefined || observedTerm < 0 ? "—" : observedTerm} · {votingConfigLabel}</strong></div>
          </div>
          {current ? <ul className="node-status-list" aria-label="Per-node live status">
            {nodes.map((node, index) => {
              const status = current.statuses[index];
              const observation = current.observations[index];
              const latency = current.latencies[index];
              const role = status ? formatRole(status.role) : observation.kind === "failed" ? "Unreachable"
                : observation.kind === "leader" ? "Leader" : observation.kind === "not-leader" ? "Follower"
                  : observation.kind === "candidate" ? "Candidate" : observation.kind === "learner" ? "Learner"
                    : "Reachable";
              const detail = status ? `Term ${status.term} · Commit #${status.commitIndex} / Log #${status.lastLogIndex}` : observation.detail;
              return <li key={`${node.id}-${index}`} className={`node-status-card ${observation.kind}`}>
                <div className="node-status-heading">
                  <span className={`node-status-dot ${observation.kind}`} aria-hidden="true" />
                  <strong>{node.id}</strong><span className="node-status-role">{role}</span>
                  {latency !== null && <span className="node-status-latency">{latency} ms</span>}
                </div>
                <p>{detail}</p>
                {status && <p>{formatHeartbeat(status)} · Snapshot #{status.snapshotIndex}</p>}
              </li>;
            })}
          </ul> : <p className="cluster-monitor-empty">{scanning ? "Checking node status…" : "Run a status check to see each node."}</p>}
        </div>
      </section>
      <div className={`topology-scroll${isPanning ? " is-panning" : ""}${isDraggingNode ? " is-dragging-node" : ""}`} role="region" tabIndex={0}
        aria-label="Cluster map. Drag empty space to move. Scroll or pinch to zoom."
        onWheel={handleWheel} onPointerDown={handlePointerDown} onPointerMove={handlePointerMove}
        onPointerUp={handlePointerEnd} onPointerCancel={handlePointerEnd}>
        <div className="topology-viewport-controls" role="group" aria-label="Map navigation">
          <button type="button" aria-label="Zoom out" title="Zoom out" disabled={mapView.scale <= MIN_MAP_SCALE}
            onClick={() => zoomAroundCenter(1 / 1.2)}>−</button>
          <output className="topology-zoom-level" aria-label="Zoom level">{Math.round(mapView.scale * 100)}%</output>
          <button type="button" aria-label="Zoom in" title="Zoom in" disabled={mapView.scale >= MAX_MAP_SCALE}
            onClick={() => zoomAroundCenter(1.2)}>+</button>
          {hasCustomLayout && <>
            <span className="topology-control-divider" aria-hidden="true" />
            <button type="button" className="topology-reset-layout" aria-label="Reset node layout"
              title="Reset node layout" onClick={resetNodeLayout}>Reset</button>
          </>}
        </div>
        <svg ref={svgRef} className="topology-canvas" viewBox={`0 0 ${canvasWidth} ${height}`} role="group"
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
          <g transform={`translate(${mapView.x} ${mapView.y}) scale(${mapView.scale})`}>
            <rect x="-1000000" y="-1000000" width="2000000" height="2000000"
              fill={`url(#topology-grid-${idPrefix})`} />
            {links.map(({ from, to }, edgeIndex) => {
              const fromPoint = nodePositions[from] ?? position(from, nodes.length);
              const toPoint = nodePositions[to] ?? position(to, nodes.length);
              if (distanceBetween(fromPoint, toPoint) < 1) return null;
              const edge = lineBetween(fromPoint, toPoint);
              const edgeDelay = (edgeIndex % 4) * 0.17 / packetSpeed;
              const packetDuration = `${BASE_PACKET_DURATION_SECONDS / packetSpeed}s`;
              return <g key={`${from}-${to}`}>
                <line className="topology-link" {...edge} markerEnd={`url(#topology-arrow-${idPrefix})`} />
                {packetMotion && <>
                  <g className="topology-packet topology-packet-request" aria-hidden="true" pointerEvents="none">
                    <rect x="-6" y="-4" width="12" height="8" rx="3" />
                    <path d="M-3 -1.5 0 1 3 -1.5" />
                    <animateMotion dur={packetDuration} begin={`${edgeDelay}s`} repeatCount="indefinite" calcMode="linear"
                      path={`M ${edge.x2} ${edge.y2} L ${edge.x1} ${edge.y1}`} />
                  </g>
                  <circle className="topology-packet topology-packet-ack" r="3.5" aria-hidden="true" pointerEvents="none">
                    <animateMotion dur={packetDuration} begin={`${edgeDelay + BASE_PACKET_DURATION_SECONDS / 2 / packetSpeed}s`}
                      repeatCount="indefinite" calcMode="linear" path={`M ${edge.x1} ${edge.y1} L ${edge.x2} ${edge.y2}`} />
                  </circle>
                </>}
              </g>;
            })}
            {nodes.map((node, index) => {
              const observation = current?.observations[index];
              const status = current?.statuses[index];
              const selected = selectedId === node.id;
              const point = nodePositions[index] ?? position(index, nodes.length);
              const nodeDescription = status
                ? `${formatRole(status.role)}, term ${status.term}, commit index ${status.commitIndex}, ${formatHeartbeat(status)}`
                : observation?.detail ?? "Not checked";
              return <g key={`${index}-${node.id}`} className={`topology-node ${observation?.kind ?? "unchecked"}${selected ? " selected" : ""}`}
                transform={`translate(${point.x} ${point.y})`} role="button" tabIndex={0}
                aria-pressed={selected} aria-label={`Click to target or drag to reposition ${node.id} at ${node.url}. ${nodeDescription}`}
                onPointerDown={(event) => handleNodePointerDown(event, index)}
                onPointerMove={handleNodePointerMove} onPointerUp={handleNodePointerEnd}
                onPointerCancel={handleNodePointerEnd}
                onClick={(event) => {
                  if (suppressNodeClick.current) {
                    suppressNodeClick.current = false;
                    event.preventDefault();
                    return;
                  }
                  onSelect(node.id);
                }}
                onKeyDown={(event) => {
                  if (event.key === "Enter" || event.key === " ") {
                    event.preventDefault();
                    onSelect(node.id);
                  }
                }}>
                <title>{`${node.id} · ${nodeDescription}`}</title>
                <circle className="topology-node-ring" cx="0" cy="0" r="45" />
                <g className="topology-node-server" aria-hidden="true">
                  <rect className="topology-node-server-row" x="-23" y="-22" width="46" height="12" rx="4" />
                  <rect className="topology-node-server-row" x="-23" y="-5" width="46" height="12" rx="4" />
                  <rect className="topology-node-server-row" x="-23" y="12" width="46" height="12" rx="4" />
                  <circle className="topology-node-server-port" cx="-14" cy="-16" r="2" />
                  <circle className="topology-node-server-port" cx="-14" cy="1" r="2" />
                  <circle className="topology-node-server-port" cx="-14" cy="18" r="2" />
                  <path className="topology-node-server-line" d="M-7 -16 H15 M-7 1 H15 M-7 18 H15" />
                </g>
                {observation?.kind === "leader" && <path className="topology-leader-crown"
                  d="M-15 -45 -11 -53 -4 -46 0 -55 5 -46 12 -52 15 -45 12 -37 H-12Z" aria-hidden="true" />}
                <text className="topology-node-name" x="0" y="64" textAnchor="middle">{shorten(node.id, 16)}</text>
              </g>;
            })}
          </g>
        </svg>
      </div>
      <div className="topology-legend">
        <span><i className="legend-dot leader" /> PONG: Leader with quorum</span>
        <span><i className="legend-dot not-leader" /> Not Leader reply</span>
        <span><i className="legend-dot candidate" /> Candidate</span>
        <span><i className="legend-dot learner" /> Learner</span>
        <span><i className="legend-dot unavailable" /> Unavailable / no quorum</span>
        <span><i className="legend-packet" /> Moving packet: heartbeat / ACK</span>
        <span><i className="legend-line" /> Arrow: reported Leader hint</span>
      </div>
    </>}
  </section>;
}
