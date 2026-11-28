import { spawn, type ChildProcess } from "node:child_process";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { ApiClient } from "../src/http-client.js";
import type { TaskRecord } from "../src/types.js";

export const REPO_ROOT = path.resolve(import.meta.dirname, "..");
const TSX = path.join(REPO_ROOT, "node_modules", ".bin", "tsx");

export interface E2E {
  dir: string;
  port: number;
  url: string;
  channels: number;
  scope: string;
  leaseTtlMs: number;
  serviceLog: string;
  client: ApiClient;
  children: ChildProcess[];
  service: ChildProcess | null;
  journalPath: string;
  jobDir: string;
  env: NodeJS.ProcessEnv;
}

export function makeTempDir(): string {
  return fs.mkdtempSync(path.join(os.tmpdir(), "tq-e2e-"));
}

export function baseEnv(dir: string, port: number, channels: number, scope: string, leaseTtlMs: number, extra: NodeJS.ProcessEnv = {}): NodeJS.ProcessEnv {
  return {
    ...process.env,
    TQ_DATA_DIR: dir,
    TQ_PORT: String(port),
    TQ_CHANNELS: String(channels),
    TQ_CHANNEL_SCOPE: scope,
    TQ_LEASE_TTL_MS: String(leaseTtlMs),
    TQ_HEARTBEAT_MS: String(Math.max(40, Math.floor(leaseTtlMs / 4))),
    TQ_RECLAIM_INTERVAL_MS: "50",
    TQ_POLL_MS: "40",
    TQ_LOG_LEVEL: "silent",
    ...extra,
  };
}

export async function setup(options: {
  channels?: number;
  leaseTtlMs?: number;
  port?: number;
  extraEnv?: NodeJS.ProcessEnv;
} = {}): Promise<E2E> {
  const dir = makeTempDir();
  const port = options.port ?? 20000 + Math.floor(Math.random() * 20000);
  const channels = options.channels ?? 2;
  const leaseTtlMs = options.leaseTtlMs ?? 1200;
  const scope = `tqe2e-${process.pid}-${Math.random().toString(36).slice(2, 8)}`;
  const env = baseEnv(dir, port, channels, scope, leaseTtlMs, options.extraEnv);
  const e2e: E2E = {
    dir,
    port,
    url: `http://127.0.0.1:${port}`,
    channels,
    scope,
    leaseTtlMs,
    serviceLog: path.join(dir, "service.log"),
    client: new ApiClient(`http://127.0.0.1:${port}`),
    children: [],
    service: null,
    journalPath: path.join(dir, "fixture-journal.jsonl"),
    jobDir: path.join(dir, "jobs"),
    env,
  };
  e2e.service = await startServiceProcess(e2e);
  return e2e;
}

export async function startServiceProcess(e2e: E2E): Promise<ChildProcess> {
  const out = fs.openSync(e2e.serviceLog, "a");
  const child = spawn(process.execPath, ["--disable-warning=ExperimentalWarning", "--import", "tsx", path.join(REPO_ROOT, "src", "index.ts")], {
    env: e2e.env,
    stdio: ["ignore", out, out],
    cwd: REPO_ROOT,
  });
  await waitFor(async () => {
    const res = await fetch(`${e2e.url}/health`).catch(() => null);
    return res?.ok === true;
  }, 15000, "service did not become healthy");
  return child;
}

export function spawnWorker(e2e: E2E, workerId: string, extraEnv: NodeJS.ProcessEnv = {}): ChildProcess {
  const child = spawn(process.execPath, ["--disable-warning=ExperimentalWarning", "--import", "tsx", path.join(REPO_ROOT, "src", "worker.ts")], {
    env: {
      ...e2e.env,
      TQ_WORKER_ID: workerId,
      TQ_SERVICE_URL: e2e.url,
      ...extraEnv,
    },
    stdio: "ignore",
    cwd: REPO_ROOT,
    detached: false,
  });
  e2e.children.push(child);
  return child;
}

export async function waitFor<T>(
  fn: () => Promise<T | false | null | undefined>,
  timeoutMs: number,
  message: string,
  intervalMs = 40,
): Promise<T> {
  const deadline = Date.now() + timeoutMs;
  let last: unknown = null;
  for (;;) {
    try {
      const value = await fn();
      if (value) return value;
      last = value;
    } catch (err) {
      last = err;
    }
    if (Date.now() >= deadline) {
      throw new Error(`${message} (waited ${timeoutMs}ms; last=${String(last)})`);
    }
    await new Promise((r) => setTimeout(r, intervalMs));
  }
}

export async function submit(e2e: E2E, body: Record<string, unknown>): Promise<TaskRecord> {
  const res = await fetch(`${e2e.url}/tasks`, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify(body),
  });
  if (!res.ok) throw new Error(`submit failed: ${res.status} ${await res.text()}`);
  return (await res.json()) as TaskRecord;
}

export async function getTask(e2e: E2E, id: string): Promise<TaskRecord> {
  const res = await fetch(`${e2e.url}/tasks/${id}`);
  if (!res.ok) throw new Error(`get task failed: ${res.status}`);
  return (await res.json()) as TaskRecord;
}

export async function getJson<T = Record<string, unknown>>(e2e: E2E, pathname: string): Promise<T> {
  const res = await fetch(`${e2e.url}${pathname}`);
  if (!res.ok) throw new Error(`GET ${pathname} failed: ${res.status} ${await res.text()}`);
  return (await res.json()) as T;
}

export async function waitForTerminal(e2e: E2E, id: string, timeoutMs = 20000): Promise<TaskRecord> {
  return waitFor(
    async () => {
      const task = await getTask(e2e, id);
      return task.state === "succeeded" || task.state === "failed" || task.state === "cancelled" ? task : false;
    },
    timeoutMs,
    `task ${id} did not reach a terminal state`,
  );
}

export function isAlive(pid: number): boolean {
  try {
    const stat = fs.readFileSync(`/proc/${pid}/stat`, "utf8");
    const state = stat.slice(stat.lastIndexOf(")") + 2).trim()[0];
    return state !== "Z";
  } catch {
    return false;
  }
}

/** Read a process's kernel start time (field 22 of /proc/<pid>/stat). */
export function procStartTime(pid: number): string | null {
  try {
    const raw = fs.readFileSync(`/proc/${pid}/stat`, "utf8");
    const rest = raw.slice(raw.lastIndexOf(")") + 2).trim().split(/\s+/);
    return rest[19] ?? null;
  } catch {
    return null;
  }
}

/**
 * Locate the detached channel-guard process for an attempt via the durable
 * guard.json the guard writes before touching any channel.
 */
export function readGuardInfo(e2e: E2E, attemptId: string): { pid: number; pgid: number; pidStart: string; attemptId: string; attemptNo: number } | null {
  try {
    return JSON.parse(
      fs.readFileSync(path.join(e2e.jobDir, attemptId, "guard.json"), "utf8"),
    ) as { pid: number; pgid: number; pidStart: string; attemptId: string; attemptNo: number };
  } catch {
    return null;
  }
}

/** Wait until an attempt row reaches one of the given statuses. */
export async function waitForAttemptStatus(
  e2e: E2E,
  taskId: string,
  attemptNo: number,
  statuses: string[],
  timeoutMs: number,
): Promise<AttemptRecordLike> {
  return waitFor(
    async () => {
      const body = await getJson<{ attempts: AttemptRecordLike[] }>(e2e, `/tasks/${taskId}/attempts`);
      const found = body.attempts.find((a) => a.attemptNo === attemptNo);
      return found && statuses.includes(found.status) ? found : false;
    },
    timeoutMs,
    `attempt ${attemptNo} of ${taskId} never reached ${statuses.join("/")}`,
  );
}

interface AttemptRecordLike {
  id: string;
  attemptNo: number;
  status: string;
  seat: number | null;
  pgid: number | null;
  pid: number | null;
  fixturePid: number | null;
}

export function readJournal(e2e: E2E): { at: number; event: string; attemptId: string; attemptNo: number; pid: number; pgid: number; seat: number; mode: string }[] {
  if (!fs.existsSync(e2e.journalPath)) return [];
  return fs
    .readFileSync(e2e.journalPath, "utf8")
    .split("\n")
    .filter(Boolean)
    .map((line) => JSON.parse(line) as { at: number; event: string; attemptId: string; attemptNo: number; pid: number; pgid: number; seat: number; mode: string });
}

/** Count process groups that currently hold a channel slot. */
export async function occupiedSeats(e2e: E2E): Promise<number> {
  const stats = await getJson<{ channels: { occupied: number } }>(e2e, "/stats");
  return stats.channels.occupied;
}

export async function killTree(e2e: E2E): Promise<void> {
  for (const child of e2e.children) {
    if (child.pid && isAlive(child.pid)) {
      try {
        child.kill("SIGKILL");
      } catch {
        /* gone */
      }
    }
  }
  // Guards are detached on purpose; kill any that belong to this temp dir. The
  // job directories are the durable record of which attempt/guard existed, so
  // use them in addition to the fixture journal (a guard that never reached the
  // fixture would otherwise leak).
  const pgids = new Set<number>();
  for (const line of readJournal(e2e)) if (line.pgid) pgids.add(line.pgid);
  if (fs.existsSync(e2e.jobDir)) {
    for (const attempt of fs.readdirSync(e2e.jobDir)) {
      try {
        const guard = JSON.parse(fs.readFileSync(path.join(e2e.jobDir, attempt, "guard.json"), "utf8")) as {
          pgid?: number;
        };
        if (guard.pgid) pgids.add(guard.pgid);
      } catch {
        /* no guard file */
      }
    }
  }
  for (const pgid of pgids) {
    try {
      process.kill(-pgid, "SIGKILL");
    } catch {
      /* gone */
    }
  }
  if (e2e.service && isAlive(e2e.service.pid ?? 0)) {
    try {
      e2e.service.kill("SIGKILL");
    } catch {
      /* gone */
    }
  }
  await new Promise((r) => setTimeout(r, 150));
  fs.rmSync(e2e.dir, { recursive: true, force: true });
}
