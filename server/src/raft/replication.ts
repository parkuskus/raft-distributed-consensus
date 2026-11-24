import type { LogEntry } from "@raft/shared";
import { hasQuorum } from "./election.js";

export type PrevLogCheck = { ok: true } | { ok: false; hint: number };

// Follower consistency check; on mismatch `hint` is the last index the Leader can safely assume matches.
export function checkPrevLog(
  log: readonly LogEntry[],
  commitIndex: number,
  prevLogIndex: number,
  prevLogTerm: number,
): PrevLogCheck {
  if (prevLogIndex === 0) return prevLogTerm === 0 ? { ok: true } : { ok: false, hint: 0 };
  if (prevLogIndex > log.length) return { ok: false, hint: log.length };
  const conflictTerm = log[prevLogIndex - 1].term;
  if (conflictTerm === prevLogTerm) return { ok: true };
  // Skip the whole conflicting term at once instead of backing off one entry per round trip.
  let first = prevLogIndex;
  while (first > 1 && log[first - 2].term === conflictTerm) first--;
  return { ok: false, hint: Math.max(first - 1, commitIndex) };
}

// Entries must continue right after prevLogIndex with terms that never go backwards.
export function entriesAreWellFormed(
  entries: readonly LogEntry[],
  prevLogIndex: number,
  prevLogTerm: number,
  leaderTerm: number,
): boolean {
  let previousTerm = prevLogTerm;
  return entries.every((entry, offset) => {
    const ok = entry.index === prevLogIndex + offset + 1 && entry.term >= previousTerm && entry.term <= leaderTerm;
    previousTerm = entry.term;
    return ok;
  });
}

// Returns `log` itself when nothing changes; truncates at the first conflicting entry otherwise.
export function mergeEntries(log: readonly LogEntry[], entries: readonly LogEntry[]): readonly LogEntry[] {
  for (let offset = 0; offset < entries.length; offset++) {
    const entry = entries[offset];
    if (log[entry.index - 1]?.term !== entry.term) {
      return [...log.slice(0, entry.index - 1), ...entries.slice(offset)];
    }
  }
  return log;
}

// Highest N with a voter majority at matchIndex >= N and log[N].term == currentTerm (Raft §5.4.2).
export function nextCommitIndex(
  log: readonly LogEntry[],
  commitIndex: number,
  currentTerm: number,
  voterIds: readonly string[],
  matchIndexOf: (id: string) => number,
  quorum: (ids: Iterable<string>) => boolean = (ids) => hasQuorum(ids, voterIds),
): number {
  for (let index = log.length; index > commitIndex; index--) {
    // Terms never decrease along the log, so nothing older can be from the current term.
    if (log[index - 1].term !== currentTerm) break;
    if (quorum(voterIds.filter((id) => matchIndexOf(id) >= index))) return index;
  }
  return commitIndex;
}
