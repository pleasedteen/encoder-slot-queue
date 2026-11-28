import path from "node:path";
import fs from "node:fs";
import { randomBytes } from "node:crypto";

function int(value: string | undefined, fallback: number, min: number, max: number): number {
  if (value === undefined || value.trim() === "") return fallback;
  const n = Number(value);
  if (!Number.isFinite(n)) throw new Error(`expected a number, got ${JSON.stringify(value)}`);
  return Math.min(max, Math.max(min, Math.trunc(n)));
}

export type Role = "submitter" | "worker";

export interface RoleTokens {
  submitter: string[];
  worker: string[];
}

export interface Config {
  dataDir: string;
  dbPath: string;
  host: string;
  port: number;
  channels: number;
  /**
   * Channel accounting is enforced in a kernel-namespace-wide ledger keyed by this string.
   * All queue services and workers sharing a scope share one hard cap.
   */
  channelScope: string;
  leaseTtlMs: number;
  heartbeatMs: number;
  reclaimIntervalMs: number;
  jobDir: string;
  fixtureJournalPath: string;
  fixtureKillGraceMs: number;
  serviceUrl: string;
  workerId: string;
  pollMs: number;
  logLevel: "debug" | "info" | "warn" | "error" | "silent";
  /** Bearer tokens accepted for the submitter-facing HTTP surface. */
  submitterTokens: string[];
  /** Bearer tokens accepted for the trusted-worker HTTP surface. */
  workerTokens: string[];
  /** Where auto-generated tokens are persisted so they survive a forced restart. */
  credentialsPath: string;
  /** Token the local worker process presents. Empty means no token (dev/back-compat). */
  workerToken: string;
}

function parseTokenList(raw: string | undefined): string[] {
  if (!raw) return [];
  const out: string[] = [];
  for (const part of raw.split(",")) {
    const token = part.trim();
    if (token === "") continue;
    if (/[\s,]/.test(token)) {
      throw new Error("tokens must not contain whitespace or commas");
    }
    out.push(token);
  }
  return out;
}

function generateToken(role: Role): string {
  return `tq_${role}_${randomBytes(24).toString("hex")}`;
}

/**
 * Resolve the bearer tokens for each role. Explicit environment configuration
 * wins; otherwise tokens generated on first start are reused from a credentials
 * file so that workers holding leases keep working across a forced restart.
 */
function resolveTokens(env: NodeJS.ProcessEnv, dataDir: string, credentialsPath: string): RoleTokens {
  const explicitSubmitter = parseTokenList(env.TQ_SUBMITTER_TOKENS);
  const explicitWorker = parseTokenList(env.TQ_WORKER_TOKENS);
  if (explicitSubmitter.length > 0 || explicitWorker.length > 0) {
    return {
      submitter: explicitSubmitter.length > 0 ? explicitSubmitter : [generateToken("submitter")],
      worker: explicitWorker.length > 0 ? explicitWorker : [generateToken("worker")],
    };
  }
  try {
    const persisted = JSON.parse(fs.readFileSync(credentialsPath, "utf8")) as Partial<RoleTokens>;
    if (Array.isArray(persisted.submitter) && Array.isArray(persisted.worker)
      && persisted.submitter.length > 0 && persisted.worker.length > 0) {
      return {
        submitter: persisted.submitter.filter((t): t is string => typeof t === "string"),
        worker: persisted.worker.filter((t): t is string => typeof t === "string"),
      };
    }
  } catch {
    /* first start: no credentials file yet */
  }
  const tokens: RoleTokens = {
    submitter: [generateToken("submitter")],
    worker: [generateToken("worker")],
  };
  fs.mkdirSync(dataDir, { recursive: true });
  const tmp = `${credentialsPath}.${process.pid}.tmp`;
  fs.writeFileSync(
    tmp,
    JSON.stringify(
      {
        note: "Auto-generated bearer tokens. Copy into TQ_SUBMITTER_TOKENS / TQ_WORKER_TOKENS or mount this file read-only. Remove to rotate.",
        ...tokens,
      },
      null,
      2,
    ) + "\n",
    { mode: 0o600 },
  );
  fs.renameSync(tmp, credentialsPath);
  try {
    fs.chmodSync(credentialsPath, 0o600);
  } catch {
    /* best effort on filesystems without POSIX modes */
  }
  return tokens;
}

export function loadConfig(env: NodeJS.ProcessEnv = process.env): Config {
  const dataDir = path.resolve(env.TQ_DATA_DIR ?? path.join(process.cwd(), ".data"));
  const channels = int(env.TQ_CHANNELS, 2, 1, 64);
  const leaseTtlMs = int(env.TQ_LEASE_TTL_MS, 1500, 100, 600_000);
  // A worker must renew comfortably before expiry even on a loaded machine.
  const heartbeatMs = int(env.TQ_HEARTBEAT_MS, Math.max(50, Math.floor(leaseTtlMs / 4)), 20, 60_000);
  if (heartbeatMs * 2 > leaseTtlMs) {
    throw new Error(
      `TQ_HEARTBEAT_MS (${heartbeatMs}) must be at most half of TQ_LEASE_TTL_MS (${leaseTtlMs})`,
    );
  }
  const credentialsPath = path.resolve(
    env.TQ_CREDENTIALS_FILE ?? path.join(dataDir, "credentials.json"),
  );
  const tokens = resolveTokens(env, dataDir, credentialsPath);
  return {
    dataDir,
    dbPath: path.resolve(env.TQ_DB_PATH ?? path.join(dataDir, "queue.sqlite")),
    host: env.TQ_HOST ?? "127.0.0.1",
    port: int(env.TQ_PORT, 8787, 0, 65535),
    channels,
    channelScope: env.TQ_CHANNEL_SCOPE ?? `tq-${channels}`,
    leaseTtlMs,
    heartbeatMs,
    reclaimIntervalMs: int(env.TQ_RECLAIM_INTERVAL_MS, 250, 20, 60_000),
    jobDir: path.resolve(env.TQ_JOB_DIR ?? path.join(dataDir, "jobs")),
    fixtureJournalPath: path.resolve(
      env.TQ_FIXTURE_JOURNAL ?? path.join(dataDir, "fixture-journal.jsonl"),
    ),
    fixtureKillGraceMs: int(env.TQ_FIXTURE_KILL_GRACE_MS, 300, 10, 60_000),
    serviceUrl: env.TQ_SERVICE_URL ?? `http://127.0.0.1:${int(env.TQ_PORT, 8787, 0, 65535)}`,
    workerId: env.TQ_WORKER_ID ?? `worker-${process.pid}-${Math.random().toString(36).slice(2, 8)}`,
    pollMs: int(env.TQ_POLL_MS, 80, 10, 60_000),
    logLevel: (env.TQ_LOG_LEVEL as Config["logLevel"]) ?? "info",
    submitterTokens: tokens.submitter,
    workerTokens: tokens.worker,
    credentialsPath,
    workerToken: env.TQ_WORKER_TOKEN ?? "",
  };
}

export const FIXTURE_SRC = path.resolve(import.meta.dirname, "fixture", "transcode.ts");
export const REPO_ROOT = path.resolve(import.meta.dirname, "..");
export const CHANNEL_GUARD_SRC = path.resolve(import.meta.dirname, "channel-guard.ts");
