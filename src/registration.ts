/**
 * Service-side admission checks for process and seat registration.
 *
 * A worker is trusted with a worker bearer token, but the machine is shared:
 * even an authenticated worker may only register processes it actually started
 * for this attempt, and may only claim a kernel seat its own process group
 * currently holds. These checks keep a compromised or confused worker from
 * pointing the reaper at another tenant's PID.
 */
import fs from "node:fs";
import {
  findAbstractSocketOwner,
  processGroupMembershipMatches,
  readProcStat,
} from "./process.js";
import { seatAddress } from "./seats.js";

export class RegistrationError extends Error {
  constructor(
    readonly code:
      | "proc_not_found"
      | "proc_identity_mismatch"
      | "proc_not_owned"
      | "seat_foreign_process"
      | "seat_not_held",
    message: string,
  ) {
    super(message);
    this.name = "RegistrationError";
  }
}

export interface ProcRegistration {
  pid: number;
  pgid: number;
  pidStart: string;
}

export interface SeatRegistration {
  seat: number;
  scope: string;
  pid: number;
  pidStart: string;
}

/**
 * Identify a worker process by its command line: every worker runs the
 * `worker.ts` entry script (via tsx). The test harness and the production
 * launcher both spawn it that way, so this is stable and cannot be asserted by
 * an unrelated process without actually being that process.
 */
const WORKER_SCRIPT_MARKER = "worker.ts";

function isWorkerProcess(pid: number): boolean {
  const stat = readProcStat(pid);
  if (!stat || stat.state === "Z") return false;
  let cmdline: string[] | null = null;
  try {
    const raw = fs.readFileSync(`/proc/${pid}/cmdline`, "utf8");
    cmdline = raw.split("\0").filter((arg) => arg !== "");
  } catch {
    return false;
  }
  return cmdline.some((arg) => arg.endsWith(WORKER_SCRIPT_MARKER) || arg.includes(`${WORKER_SCRIPT_MARKER}?`));
}

/**
 * Walk the parent chain of `pid` until a process whose command line identifies
 * it as a queue worker. Returns the worker pid, or null when none is found.
 */
export function findWorkerAncestor(pid: number): number | null {
  let current = pid;
  const seen = new Set<number>();
  for (let hops = 0; hops < 64; hops++) {
    const stat = readProcStat(current);
    if (!stat) return null;
    if (isWorkerProcess(current)) return current;
    if (stat.ppid <= 0 || stat.ppid === current || seen.has(stat.ppid)) return null;
    seen.add(current);
    current = stat.ppid;
  }
  return null;
}

/**
 * The service sees the same /proc as the worker (single machine). A registered
 * guard must:
 *   1. exist and be the exact kernel process named (pid + start time);
 *   2. lead (or belong to) the declared process group;
 *   3. be a descendant of a live queue worker process.
 *
 * Parentage is derived from the kernel process table, not from any field in the
 * HTTP request, so a worker cannot register another tenant's process.
 */
export function verifyProcOwnership(info: ProcRegistration): void {
  const stat = readProcStat(info.pid);
  if (!stat || stat.state === "Z") {
    throw new RegistrationError(
      "proc_not_found",
      `pid ${info.pid} does not exist or is a zombie`,
    );
  }
  if (stat.startTime !== info.pidStart) {
    throw new RegistrationError(
      "proc_identity_mismatch",
      `pid ${info.pid} start time differs from the registered identity (PID reuse suspected)`,
    );
  }
  if (stat.pgid !== info.pgid) {
    throw new RegistrationError(
      "proc_identity_mismatch",
      `pid ${info.pid} is in group ${stat.pgid}, not the declared group ${info.pgid}`,
    );
  }
  const workerPid = findWorkerAncestor(info.pid);
  if (workerPid === null) {
    throw new RegistrationError(
      "proc_not_owned",
      `pid ${info.pid} has no queue worker in its process ancestry; only processes started for this attempt may be registered`,
    );
  }
}

/**
 * The seat socket must currently be held, in the kernel, by the very process
 * being registered. Anything else — free seat, a stranger holding it — fails
 * closed.
 */
export function verifySeatOwnership(info: SeatRegistration, guard: ProcRegistration): void {
  const address = seatAddress(info.scope, info.seat);
  const abstractName = address.slice(1); // drop the leading NUL
  const owner = findAbstractSocketOwner(abstractName);
  if (owner === null) {
    throw new RegistrationError(
      "seat_not_held",
      `seat ${info.seat} in scope ${info.scope} is not currently bound`,
    );
  }
  if (owner !== info.pid) {
    throw new RegistrationError(
      "seat_foreign_process",
      `seat ${info.seat} is held by pid ${owner}, not the registering pid ${info.pid}`,
    );
  }
  if (!processGroupMembershipMatches(info.pid, info.pidStart, guard.pgid)) {
    throw new RegistrationError(
      "seat_foreign_process",
      `seat holder pid ${info.pid} is not the guard process in group ${guard.pgid}`,
    );
  }
}
