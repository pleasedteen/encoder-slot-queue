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
  void comm;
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

/**
 * Verify that `pid` is still the same kernel process (same start time) and that
 * it belongs to the given process group. A PID reused by an unrelated process
 * can have a matching number but never both the start time and the group.
 */
export function processGroupMembershipMatches(
  pid: number,
  startTime: string,
  expectedPgid: number,
): boolean {
  const stat = readProcStat(pid);
  if (!stat || stat.state === "Z") return false;
  return stat.startTime === startTime && stat.pgid === expectedPgid;
}

/**
 * Find the PID currently holding the abstract UNIX socket named
 * `\0<abstractName>` (the abstract name without the leading NUL). Returns null
 * when nobody holds it or the owner cannot be established.
 *
 * Two kernel facts are joined: the socket's inode from /proc/net/unix and the
 * fd table (/proc/<pid>/fd/*) that references that inode.
 */
export function findAbstractSocketOwner(abstractName: string): number | null {
  let inode: string | null = null;
  let table: string;
  try {
    table = fs.readFileSync("/proc/net/unix", "utf8");
  } catch {
    return null;
  }
  const target = `@${abstractName}`; // /proc renders the leading NUL as @
  for (const line of table.split("\n")) {
    const at = line.lastIndexOf(" ");
    if (at < 0) continue;
    const name = line.slice(at + 1);
    if (name !== target) continue;
    const cols = line.trim().split(/\s+/);
    const candidate = cols[6];
    if (candidate && /^\d+$/.test(candidate)) {
      inode = candidate;
      break;
    }
  }
  if (!inode) return null;
  const wanted = `socket:[${inode}]`;
  let entries: string[];
  try {
    entries = fs.readdirSync("/proc");
  } catch {
    return null;
  }
  for (const entry of entries) {
    if (!/^\d+$/.test(entry)) continue;
    const pid = Number(entry);
    let fds: string[];
    try {
      fds = fs.readdirSync(`/proc/${pid}/fd`);
    } catch {
      continue; // process exited or not visible to us
    }
    for (const fd of fds) {
      try {
        const link = fs.readlinkSync(`/proc/${pid}/fd/${fd}`);
        if (link === wanted) return pid;
      } catch {
        /* fd closed between readdir and readlink */
      }
    }
  }
  return null;
}

/** Send a signal to a whole process group, but only if the leader's identity is verified. */
export function signalGroupIfMatches(
  pgid: number | null,
  startTime: string | null,
  signal: NodeJS.Signals,
): boolean {
  if (!pgid) return false;
  // A registered start time is mandatory for a reclaim kill: without the
  // kernel identity check, PID reuse could make us signal an unrelated group.
  if (startTime === null || startTime === "") return false;
  if (!processIdentityMatches(pgid, startTime)) return false;
  try {
    process.kill(-pgid, signal);
    return true;
  } catch (err) {
    const code = (err as NodeJS.ErrnoException).code;
    if (code === "ESRCH") return false;
    throw err;
  }
}

export function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}
