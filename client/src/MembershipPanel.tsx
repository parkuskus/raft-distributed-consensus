import { useRef, useState, type FormEvent } from "react";
import type { NodeAddress } from "@raft/shared";
import { isValidEndpoint } from "./lib/address-book";
import { callWithRedirect, membershipCall, type Hop, type MembershipOperation, type NodeEndpoint } from "./lib/raft-client";
import { membershipOutcome, parseMemberAddress, type MembershipOutcome } from "./lib/membership";
import { ConfirmDialog } from "./ConfirmDialog";

type Attempt = {
  key: string; operation: MembershipOperation; address: NodeAddress; browserUrl: string;
  status: MembershipOutcome["status"] | "working"; text: string;
};
type Props = {
  target?: NodeEndpoint; nodes: NodeEndpoint[];
  onResult: (label: string, hops: Hop[], outcome: MembershipOutcome) => void;
  onAddedAddress: (endpoint: NodeEndpoint) => void;
};
const attemptKey = (operation: MembershipOperation, address: NodeAddress) =>
  JSON.stringify([operation, address.id, address.host.toLowerCase(), address.port]);

export function MembershipPanel({ target, nodes, onResult, onAddedAddress }: Props) {
  const [id, setId] = useState("node-5");
  const [host, setHost] = useState("node-5");
  const [port, setPort] = useState("7005");
  const [browserUrl, setBrowserUrl] = useState("http://127.0.0.1:7005");
  const [error, setError] = useState<string | null>(null);
  const [attempts, setAttempts] = useState<Attempt[]>([]);
  const [confirmRemoval, setConfirmRemoval] = useState(false);
  const flights = useRef(new Set<string>());
  const parsed = parseMemberAddress(id, host, port);
  const working = (operation: MembershipOperation) => parsed.ok &&
    attempts.some((attempt) => attempt.key === attemptKey(operation, parsed.address) && attempt.status === "working");

  const run = async (operation: MembershipOperation, address: NodeAddress, url: string) => {
    if (!target) return;
    const key = attemptKey(operation, address);
    if (flights.current.has(key)) return;
    flights.current.add(key);
    const attempt: Attempt = { key, operation, address, browserUrl: url, status: "working", text: "Waiting for consensus…" };
    setAttempts((current) => [attempt, ...current.filter((item) => item.key !== key)].slice(0, 12));
    const label = `${operation}_member ${address.id} (${address.host}:${address.port})`;
    try {
      const result = await callWithRedirect(target, nodes, membershipCall(operation, address));
      const outcome = membershipOutcome(result);
      setAttempts((current) => current.map((item) => item.key === key ? { ...item, ...outcome } : item));
      onResult(label, result.hops, outcome);
      if (operation === "add" && outcome.status === "ok" && url !== "") onAddedAddress({ id: address.id, url });
    } catch {
      const outcome: MembershipOutcome = { status: "unknown", text: "Outcome unknown; retry the same change." };
      setAttempts((current) => current.map((item) => item.key === key ? { ...item, ...outcome } : item));
      onResult(label, [], outcome);
    } finally { flights.current.delete(key); }
  };

  const submit = (operation: MembershipOperation) => {
    if (!parsed.ok) { setError(parsed.error); return; }
    if (operation === "add" && browserUrl.trim() !== "" && !isValidEndpoint({ id: parsed.address.id, url: browserUrl })) {
      setError("Enter a valid browser URL, or leave it empty to manage the address book separately.");
      return;
    }
    setError(null);
    void run(operation, parsed.address, operation === "add" ? browserUrl.trim() : "");
  };
  const add = (event: FormEvent) => { event.preventDefault(); submit("add"); };

  return <>
    <section className="panel membership-panel" id="membership" aria-labelledby="membership-title">
    <div className="panel-heading"><div><h2 id="membership-title">Cluster membership</h2></div></div>
    <p className="section-description">Use the address each server advertises to its peers. Changes are committed in joint, then final configuration.</p>
    <form className="membership-form" onSubmit={add}>
      <label><span>Member ID</span><input value={id} onChange={(event) => setId(event.target.value)} required /></label>
      <label><span>Server host</span><input value={host} onChange={(event) => setHost(event.target.value)} placeholder="node-5" required /></label>
      <label><span>Server port</span><input value={port} type="number" min="1" max="65535" step="1" required onChange={(event) => {
        const next = event.target.value;
        if (browserUrl === `http://127.0.0.1:${port}`) setBrowserUrl(`http://127.0.0.1:${next}`);
        setPort(next);
      }} /></label>
      <label className="membership-browser"><span>Browser URL <em>optional</em></span>
        <input value={browserUrl} onChange={(event) => setBrowserUrl(event.target.value)} placeholder="http://127.0.0.1:7005" />
      </label>
      <div className="row membership-actions">
        <button type="submit" className="primary" disabled={!target || working("add")}>Add member</button>
        <button type="button" className="remove-button" disabled={!target || working("remove")} onClick={() => {
          if (!parsed.ok) { setError(parsed.error); return; }
          setError(null);
          setConfirmRemoval(true);
        }}>Remove member</button>
        <span className="muted small">Data requests stay available while a learner catches up.</span>
      </div>
    </form>
    {error && <p className="error small" role="alert">{error}</p>}
    {attempts.length > 0 && <div className="attempts-heading"><h3>Changes in this session</h3><span>{attempts.length}</span></div>}
    <ul className="membership-attempts" aria-live="polite">
      {attempts.map((attempt) => <li key={attempt.key} className={`membership-attempt ${attempt.status}`}>
        <div className="attempt-line"><span className="mono"><strong>{attempt.operation}</strong> {attempt.address.id} · {attempt.address.host}:{attempt.address.port}</span>
          <span>{attempt.status === "working" ? "Working" : attempt.status === "ok" ? "Committed" : attempt.status === "unknown" ? "Unknown" : "Error"}</span></div>
        <p className={`result ${attempt.status}`}>{attempt.text}</p>
        {attempt.status !== "ok" && attempt.status !== "working" &&
          <button type="button" disabled={!target} onClick={() => void run(attempt.operation, attempt.address, attempt.browserUrl)}>Retry same change</button>}
      </li>)}
    </ul>
    </section>
    <ConfirmDialog open={confirmRemoval} title={`Remove ${id} from the cluster?`}
      description={`This requests removal of ${id} at ${host}:${port} from the Raft membership. The change takes effect only after the cluster commits it.`}
      confirmLabel="Remove member" tone="danger"
      onConfirm={() => { setConfirmRemoval(false); submit("remove"); }}
      onCancel={() => setConfirmRemoval(false)} />
  </>;
}
