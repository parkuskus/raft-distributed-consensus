const defaults = {
  heartbeatIntervalMs: 500,
  rpcTimeoutMs: 1000,
  electionTimeoutMinMs: 2000,
  electionTimeoutMaxMs: 4000,
};

export type TimingConfig = typeof defaults;

export function readTimingConfig(environment: Record<string, string | undefined>): TimingConfig {
  const readPositiveInteger = (name: string, fallback: number) => {
    const value = environment[name];
    if (value === undefined) return fallback;
    if (!/^[1-9]\d*$/.test(value) || !Number.isSafeInteger(Number(value))) {
      throw new Error(`${name} must be a positive integer`);
    }
    return Number(value);
  };

  const config = {
    heartbeatIntervalMs: readPositiveInteger("RAFT_HEARTBEAT_INTERVAL_MS", defaults.heartbeatIntervalMs),
    rpcTimeoutMs: readPositiveInteger("RAFT_RPC_TIMEOUT_MS", defaults.rpcTimeoutMs),
    electionTimeoutMinMs: readPositiveInteger("RAFT_ELECTION_TIMEOUT_MIN_MS", defaults.electionTimeoutMinMs),
    electionTimeoutMaxMs: readPositiveInteger("RAFT_ELECTION_TIMEOUT_MAX_MS", defaults.electionTimeoutMaxMs),
  };
  if (config.electionTimeoutMinMs > config.electionTimeoutMaxMs) {
    throw new Error("RAFT_ELECTION_TIMEOUT_MIN_MS must not exceed RAFT_ELECTION_TIMEOUT_MAX_MS");
  }
  // Followers must hear several heartbeats before suspecting the Leader.
  if (config.electionTimeoutMinMs <= config.heartbeatIntervalMs) {
    throw new Error("RAFT_ELECTION_TIMEOUT_MIN_MS must be greater than RAFT_HEARTBEAT_INTERVAL_MS");
  }
  return config;
}
