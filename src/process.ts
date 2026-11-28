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

/**
 * Enumerate live, non-zombie processes that currently belong to a process
 * group. Used to find orphaned group members (typically the transcode fixture)
 * after the group leader — the channel guard — has been killed alone.
 */
export function listProcessGroup(pgid: number | null): number[] {
  if (!pgid) return [];
  const pids: number[] = [];
  let entries: fs.Dirent[];
  try {
    entries = fs.readdirSync("/proc", { withFileTypes: true });
  } catch {
    return [];
  }
  for (const entry of entries) {
    if (!entry.isDirectory() || !/^\d+$/.test(entry.name)) continue;
    const pid = Number(entry.name);
    const stat = readProcStat(pid);
    if (stat && stat.state !== "Z" && stat.pgid === pgid) pids.push(pid);
  }
  return pids;
}

/**
 * Target of a reclaim: the guard process group plus the durably registered
 * fixture process. Every id carries the kernel start time recorded when the
 * process was created, so PID reuse can never make us signal the wrong process.
 */
export interface ReclaimProcessInfo {
  pgid: number | null;
  pid: number | null;
  pidStart: string | null;
  fixturePid: number | null;
  fixturePidStart: string | null;
}

/**
 * True only when nothing of a reclaimed attempt is still running. All checks
 * are identity-based: a PID that has been recycled with a different start time
 * is treated as gone.
 */
export function isReclaimTargetDead(target: ReclaimProcessInfo): boolean {
  // The registered fixture is the authoritative second process when the guard
  // (the group leader) was killed alone.
  if (target.fixturePid) {
    if (processIdentityMatches(target.fixturePid, target.fixturePidStart)) return false;
  }
  // The guard itself.
  if (target.pid && processIdentityMatches(target.pid, target.pidStart)) return false;
  // Any remaining member of the original group covers fixtures that were never
  // durably registered (older rows) or unexpected descendants.
  if (target.pgid) {
    const members = listProcessGroup(target.pgid);
    if (target.fixturePid) {
      if (members.some((pid) => pid !== target.fixturePid && pid !== target.pid)) return false;
    } else if (members.length > 0) {
      return false;
    }
  }
  return true;
}

/**
 * Kill every process of a reclaimed attempt, in identity-verified layers:
 *
 *  1. The original path: signal the whole process group, but only when the
 *     guard leader still exists with its recorded kernel start time. This
 *     check is deliberately unchanged — a recycled PID must never be killed.
 *  2. If the guard is gone (it was killed alone), kill the registered fixture
 *     by its own (pid, start-time) identity.
 *  3. Sweep any other survivors of the original process group. A recycled
 *     group id would belong to a different session's process tree; we only
 *     signal members whose start time matches a registered identity, and any
 *     remaining member when the group's own leader identity is absent anyway.
 */
export function killReclaimTarget(target: ReclaimProcessInfo, signal: NodeJS.Signals = "SIGKILL"): { groupSignaled: boolean; fixtureSignaled: boolean; swept: number[] } {
  const swept: number[] = [];
  let groupSignaled = false;
  let fixtureSignaled = false;

  if (target.pgid) {
    // Layer 1: the guard still leads its group — one verified group kill takes
    // the guard and its fixture together.
    groupSignaled = signalGroupIfMatches(target.pgid, target.pidStart, signal);
    if (groupSignaled) return { groupSignaled, fixtureSignaled, swept };

    // Distinguish "leader gone" from "leader PID recycled to a stranger". Only
    // in the former case may we treat the whole original group as ours.
    const guardAlive = target.pid ? processIdentityMatches(target.pid, target.pidStart) : false;

    // Layer 2: guard leader is gone (or its identity no longer matches). Kill
    // the registered fixture directly, with its own identity check.
    if (target.fixturePid) {
      fixtureSignaled = signalPidIfMatches(target.fixturePid, target.fixturePidStart, signal);
    }

    // Layer 3: sweep whatever still lives in the original group. Members whose
    // identity we know are always checked against their recorded start time.
    // Unknown members are swept only when the recorded leader is genuinely
    // gone: a group with no live verified leader can only hold survivors of
    // this attempt. If the leader PID was recycled, the group is not ours and
    // we restrict ourselves to identity-verified members.
    const known = new Map<number, string | null>([
      [target.pid ?? -1, target.pidStart],
      [target.fixturePid ?? -2, target.fixturePidStart],
    ]);
    for (const pid of listProcessGroup(target.pgid)) {
      const expectedStart = known.get(pid) ?? null;
      if (expectedStart !== null) {
        if (!processIdentityMatches(pid, expectedStart)) continue;
      } else if (guardAlive) {
        // Unrelated member of a group whose recorded leader was recycled.
        continue;
      }
      try {
        process.kill(pid, signal);
        swept.push(pid);
      } catch (err) {
        if ((err as NodeJS.ErrnoException).code !== "ESRCH") throw err;
      }
    }
  } else if (target.fixturePid) {
    fixtureSignaled = signalPidIfMatches(target.fixturePid, target.fixturePidStart, signal);
  }
  return { groupSignaled, fixtureSignaled, swept };
}

export function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}
