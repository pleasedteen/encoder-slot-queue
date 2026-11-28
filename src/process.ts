import fs from "node:fs";

export interface ProcStat {
  pid: number;
  state: string;
  ppid: number;
  pgid: number;
  startTime: string;
}

/**
 * Parse /proc/<pid>/stat. Field 2 (comm) may contain spaces and parentheses,
 * so parse from the last ')'.
 */
export function readProcStat(pid: number): ProcStat | null {
  let raw: string;
  try {
    raw = fs.readFileSync(`/proc/${pid}/stat`, "utf8");
  } catch {
    return null;
  }
  const close = raw.lastIndexOf(")");
  if (close < 0) return null;
  const open = raw.indexOf("(");
  if (open < 0) return null;
  const comm = raw.slice(open + 1, close);
  const rest = raw.slice(close + 2).trim().split(/\s+/);
  // rest[0] is field 3 (state); starttime is field 22 => rest[19]
  const state = rest[0];
  const ppid = Number(rest[1]);
  const pgid = Number(rest[2]);
  const startTime = rest[19];
  if (state === undefined || startTime === undefined) return null;
  return { pid, state, ppid, pgid, startTime };
}

/** True only if the pid exists, is not a zombie, and has the expected kernel start time. */
export function processIdentityMatches(pid: number | null, startTime: string | null): boolean {
  if (!pid || !startTime) return false;
  const stat = readProcStat(pid);
  return stat !== null && stat.state !== "Z" && stat.startTime === startTime;
}

export function isProcessAlive(pid: number | null): boolean {
  if (!pid) return false;
  const stat = readProcStat(pid);
  return stat !== null && stat.state !== "Z";
}

/** Send a signal to a whole process group, but only if the leader's identity is verified. */
export function signalGroupIfMatches(
  pgid: number | null,
  startTime: string | null,
  signal: NodeJS.Signals,
): boolean {
  if (!pgid) return false;
  if (startTime !== null && !processIdentityMatches(pgid, startTime)) return false;
  try {
    process.kill(-pgid, signal);
    return true;
  } catch (err) {
    const code = (err as NodeJS.ErrnoException).code;
    if (code === "ESRCH") return false;
    throw err;
  }
}

export function signalPidIfMatches(
  pid: number | null,
  startTime: string | null,
  signal: NodeJS.Signals,
): boolean {
  if (!pid) return false;
  if (!processIdentityMatches(pid, startTime)) return false;
  try {
    process.kill(pid, signal);
    return true;
  } catch (err) {
    if ((err as NodeJS.ErrnoException).code === "ESRCH") return false;
    throw err;
  }
}

export async function waitForExit(pids: (number | null)[], timeoutMs: number): Promise<boolean> {
  const deadline = Date.now() + timeoutMs;
  for (;;) {
    if (pids.every((pid) => !isProcessAlive(pid))) return true;
    if (Date.now() >= deadline) return false;
    await new Promise((r) => setTimeout(r, 25));
  }
}

export function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}
