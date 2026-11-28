/**
 * worker: an independent process that claims tasks, hosts each attempt in a
 * detached channel-guard process group, renews leases, and reports outcomes.
 *
 * The worker is deliberately disposable. If it dies, its guards keep running
 * and keep holding their channels; the queue service detects the lapsed lease
 * and kills those groups, which frees the channel in the kernel.
 */
import fs from "node:fs";
import path from "node:path";
import { spawn, type ChildProcess } from "node:child_process";
import { loadConfig, CHANNEL_GUARD_SRC, FIXTURE_SRC } from "./config.js";
import { ApiClient, ApiError, NetworkError } from "./http-client.js";
import type { ClaimedTask } from "./types.js";
import type { GuardOutcome } from "./guard-protocol.js";

interface InFlight {
  claimed: ClaimedTask;
  guard: ChildProcess | null;
  heartbeatTimer: NodeJS.Timeout | null;
  leaseLost: boolean;
}

/**
 * A terminal outcome whose report never got an acknowledgement because the
 * queue service was unreachable. Parked reports do NOT occupy a channel or a
 * claim slot — the guard has exited and released its kernel seat — so the
 * worker keeps claiming new work while retrying delivery in the background.
 * Heartbeats here keep the original lease alive across a short outage, letting
 * the same attempt's result be confirmed once the service recovers.
 */
interface PendingReport {
  attemptId: string;
  taskId: string;
  leaseToken: string;
  kind: "complete" | "fail" | "release";
  result?: GuardOutcome;
  reason?: string;
  timer: NodeJS.Timeout;
  expiresAt: number;
}

/** A terminal report is retried at most this long before it is abandoned. */
const REPORT_PARK_LIFETIME_MS = 10 * 60_000;

function log(msg: string, extra: Record<string, unknown> = {}): void {
  process.stdout.write(JSON.stringify({ at: new Date().toISOString(), role: "worker", msg, ...extra }) + "\n");
}

function readOutcome(jobDir: string, attemptId: string): GuardOutcome | null {
  try {
    const raw = fs.readFileSync(path.join(jobDir, attemptId, "outcome.json"), "utf8");
    return JSON.parse(raw) as GuardOutcome;
  } catch {
    return null;
  }
}

export interface WorkerOptions {
  serviceUrl: string;
  workerId: string;
  concurrency: number;
  pollMs: number;
  jobDir: string;
  fixtureJournal: string;
  channelScope: string;
  channels: number;
  killGuardsOnExit: boolean;
  heartbeatFallbackMs: number;
  reportRetryMs: number;
}

export async function runWorker(options: WorkerOptions): Promise<void> {
  const client = new ApiClient(options.serviceUrl, 5000);
  const inFlight = new Map<string, InFlight>();
  // Parked reports are intentionally excluded from the concurrency limit: the
  // channel they used is already free for the next task.
  const pendingReports = new Map<string, PendingReport>();
  let stopping = false;
  let fatal: Error | null = null;

  const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

  const stopHeartbeat = (entry: InFlight) => {
    if (entry.heartbeatTimer) {
      clearInterval(entry.heartbeatTimer);
      entry.heartbeatTimer = null;
    }
  };

  const buildReport = (
    outcome: GuardOutcome | null,
  ): PendingReport["kind"] | null => {
    if (outcome?.status === "completed" && outcome.result) return "complete";
    if (outcome?.status === "aborted") return "release";
    return "fail";
  };

  const sendReport = async (p: PendingReport): Promise<void> => {
    if (p.kind === "complete" && p.result) {
      const result = p.result as Extract<GuardOutcome, { status: "completed" }>;
      await client.complete(p.attemptId, p.leaseToken, result.result);
    } else if (p.kind === "release") {
      await client.release(p.attemptId, p.leaseToken, p.reason ?? "guard aborted before channel");
    } else {
      const error =
        p.result && "error" in p.result
          ? p.result.error
          : "guard exited without an outcome";
      await client.fail(p.attemptId, p.leaseToken, error.slice(0, 4000));
    }
  };

  const dropPending = (attemptId: string): void => {
    const parked = pendingReports.get(attemptId);
    if (parked) {
      clearInterval(parked.timer);
      pendingReports.delete(attemptId);
    }
  };

  /**
   * Deliver a terminal report in the background while the service is flapping.
   * Every tick first heartbeats to keep the original lease live, then retries
   * the report. On success (including an idempotent replay after the service
   * restarted) the parked entry is removed. A definitive 4xx/404 means the
   * lease was reclaimed and the queue now owns the task: stop retrying.
   */
  const parkReport = (
    entry: InFlight,
    outcome: GuardOutcome | null,
    firstError: string,
  ): void => {
    const attempt = entry.claimed.attempt;
    const kind = buildReport(outcome);
    if (!kind) return;
    const parked: PendingReport = {
      attemptId: attempt.id,
      taskId: entry.claimed.task.id,
      leaseToken: attempt.leaseToken,
      kind,
      result: outcome ?? undefined,
      reason: outcome?.status === "aborted" ? outcome.reason : undefined,
      timer: null as unknown as NodeJS.Timeout,
      expiresAt: Date.now() + REPORT_PARK_LIFETIME_MS,
    };
    pendingReports.set(attempt.id, parked);
    log("attempt.report_parked", {
      attemptId: attempt.id,
      taskId: entry.claimed.task.id,
      kind,
      message: firstError,
      parked: pendingReports.size,
    });

    parked.timer = setInterval(() => {
      void (async () => {
        if (stopping || Date.now() > parked.expiresAt) {
          dropPending(attempt.id);
          return;
        }
        try {
          // Keep the original lease alive while the service is reachable. A 409
          // here is non-fatal and must NOT stop delivery: the authoritative
          // complete() call below still succeeds idempotently if the result was
          // already committed, even when the lease has since expired.
          await client.heartbeat(attempt.id, attempt.leaseToken);
        } catch (hbErr) {
          if (hbErr instanceof ApiError) {
            // Lease gone / attempt unknown — let the report itself decide. An
            // already-committed result will replay; a never-committed one will
            // be rejected by the queue as required.
          } else if (hbErr instanceof NetworkError) {
            // Service still unreachable: leave the outcome parked and try again.
            return;
          }
        }
        try {
          await sendReport(parked);
          dropPending(attempt.id);
          log("attempt.report_delivered_after_retry", {
            attemptId: attempt.id,
            taskId: entry.claimed.task.id,
            kind,
            parked: pendingReports.size,
          });
        } catch (err) {
          if (err instanceof ApiError && (err.status === 409 || err.status === 404)) {
            // Lease reclaimed (or the attempt is otherwise terminal): the queue
            // now owns this task. An expired, never-committed report is refused
            // here exactly as required, and the task will run again.
            dropPending(attempt.id);
            log("attempt.parked_report_rejected", {
              attemptId: attempt.id,
              code: err.code,
              message: err.message,
            });
            return;
          }
          if (err instanceof NetworkError) {
            // Still no service; keep the report parked.
            return;
          }
          dropPending(attempt.id);
          fatal = err instanceof Error ? err : new Error(String(err));
          log("parked.report_fatal", { attemptId: attempt.id, message: (err as Error).message });
        }
      })();
    }, options.reportRetryMs);
    parked.timer.unref();
  };

  const finish = async (attemptId: string, entry: InFlight, outcome: GuardOutcome | null, exit: { code: number | null; signal: NodeJS.Signals | null }) => {
    stopHeartbeat(entry);
    inFlight.delete(attemptId);
    const attempt = entry.claimed.attempt;
    // On shutdown with killGuardsOnExit we SIGKILL the guard; its "exit" event
    // must not be misreported as a transcode failure. The queue reclaims the
    // attempt when the lease lapses.
    if (stopping && options.killGuardsOnExit) {
      log("attempt.abandoned_on_shutdown", { attemptId });
      return;
    }

    // A completed transcode always gets a chance to report, even if the
    // in-flight heartbeat saw a 409 during the outage: if the result was already
    // committed before the acknowledgement was lost, the queue replays it
    // idempotently; only a genuinely reclaimed, never-committed attempt is
    // refused (and then retried/re-queued) by the server. Non-completion outcomes
    // on a lost lease belong to the reaper, so they are not reported.
    if (entry.leaseLost && !(outcome?.status === "completed" && outcome.result)) {
      log("attempt.lease_lost", { attemptId, taskId: entry.claimed.task.id });
      return;
    }

    try {
      if (outcome?.status === "completed" && outcome.result) {
        await client.complete(attemptId, attempt.leaseToken, outcome.result);
        log("attempt.completed", { attemptId, taskId: entry.claimed.task.id, attemptNo: attempt.attemptNo });
        return;
      }
      if (outcome?.status === "aborted") {
        // No channel was ever consumed; give the attempt back without penalty.
        await client.release(attemptId, attempt.leaseToken, outcome.reason ?? "guard aborted before channel");
        log("attempt.released", { attemptId, reason: outcome.reason });
        return;
      }
      const error =
        outcome && "error" in outcome
          ? outcome.error
          : `guard exited without an outcome (code=${exit.code ?? "null"}, signal=${exit.signal ?? "null"})`;
      await client.fail(attemptId, attempt.leaseToken, error.slice(0, 4000));
      log("attempt.failed", { attemptId, error: error.slice(0, 300) });
    } catch (err) {
      if (err instanceof ApiError && (err.code === "lease_invalid" || err.code === "attempt_not_current" || err.code === "invalid_state")) {
        log("attempt.rejected_terminal_report", { attemptId, code: err.code, message: err.message });
        return;
      }
      if (err instanceof NetworkError) {
        // Service is unreachable at report time. The guard has exited and its
        // channel is already released by the kernel, so this report must not
        // hold a claim slot: park it and keep delivering in the background while
        // the claim loop takes new work. The durable outcome on disk plus the
        // original lease token are all we need to confirm the same result later.
        parkReport(entry, outcome, err.message);
        return;
      }
      throw err;
    }
  };

  const startAttempt = (claimed: ClaimedTask) => {
    const attempt = claimed.attempt;
    const entry: InFlight = { claimed, guard: null, heartbeatTimer: null, leaseLost: false };
    inFlight.set(attempt.id, entry);

    const env: NodeJS.ProcessEnv = {
      ...process.env,
      TQ_SERVICE_URL: options.serviceUrl,
      TQ_CHANNEL_SCOPE: options.channelScope,
      TQ_CHANNELS: String(options.channels),
      TQ_ATTEMPT_ID: attempt.id,
      TQ_LEASE_TOKEN: attempt.leaseToken,
      TQ_ATTEMPT_NO: String(attempt.attemptNo),
      TQ_WORKER_ID: options.workerId,
      TQ_JOB_DIR: options.jobDir,
      TQ_SOURCE: claimed.task.source,
      TQ_PROFILE: claimed.task.profile,
      TQ_CLIP_ID: claimed.task.clipId,
      TQ_SIM_MODE: claimed.task.simulation.mode ?? "normal",
      TQ_SIM_DURATION_MS: String(claimed.task.simulation.durationMs ?? 300),
      TQ_SIM_HANG_ON: JSON.stringify(claimed.task.simulation.hangOnAttempts ?? []),
      TQ_FIXTURE_SRC: FIXTURE_SRC,
      TQ_FIXTURE_JOURNAL: options.fixtureJournal,
      TQ_FIXTURE_KILL_GRACE_MS: String(300),
    };

    // Detached: guard leads its own process group so it survives worker death
    // and can be killed as a unit by the queue reaper.
    const guard = spawn(process.execPath, ["--disable-warning=ExperimentalWarning", "--import", "tsx", CHANNEL_GUARD_SRC], {
      env,
      detached: true,
      stdio: "ignore",
    });
    entry.guard = guard;
    guard.unref();
    log("attempt.started", { attemptId: attempt.id, taskId: claimed.task.id, guardPid: guard.pid, attemptNo: attempt.attemptNo });

    // Renew at the faster of the lease's advertised cadence and our fallback.
    // Taking the minimum is deliberate: a stale/slow server clock must not make
    // us renew less often than the lease can survive.
    const interval = Math.max(25, Math.min(attempt.heartbeatMs, options.heartbeatFallbackMs));
    entry.heartbeatTimer = setInterval(() => {
      void (async () => {
        try {
          await client.heartbeat(attempt.id, attempt.leaseToken);
        } catch (err) {
          if (err instanceof ApiError && err.status === 409) {
            entry.leaseLost = true;
            stopHeartbeat(entry);
            log("lease.lost", { attemptId: attempt.id, code: err.code });
          } else if (err instanceof ApiError && err.status === 404) {
            entry.leaseLost = true;
            stopHeartbeat(entry);
          }
        }
      })();
    }, interval);

    guard.once("exit", (code, signal) => {
      // The guard may not have flushed its outcome yet in the same tick.
      setTimeout(() => {
        const outcome = readOutcome(options.jobDir, attempt.id);
        void finish(attempt.id, entry, outcome, { code, signal }).catch((err) => {
          fatal = err instanceof Error ? err : new Error(String(err));
          log("fatal", { message: fatal.message });
        });
      }, 30);
    });
    guard.once("error", (err) => {
      log("guard.spawn_error", { attemptId: attempt.id, message: err.message });
      stopHeartbeat(entry);
      inFlight.delete(attempt.id);
    });
  };

  const claimLoop = async () => {
    while (!stopping) {
      if (inFlight.size >= options.concurrency) {
        await sleep(options.pollMs);
        continue;
      }
      let response: { claim: unknown | null; reason: string | null };
      try {
        response = await client.claim(options.workerId);
      } catch (err) {
        if (err instanceof NetworkError) {
          await sleep(Math.max(options.pollMs, 100));
          continue;
        }
        // A transient 5xx (e.g. the service restarting) is retryable; anything
        // else (bad request, auth) is a real bug and must surface.
        if (err instanceof ApiError && err.status >= 500) {
          log("claim.retry_after_server_error", { status: err.status, code: err.code });
          await sleep(Math.max(options.pollMs, 200));
          continue;
        }
        throw err;
      }
      if (response.claim) {
        startAttempt(response.claim as ClaimedTask);
        continue;
      }
      await sleep(options.pollMs);
    }
  };

  const shutdown = async () => {
    if (stopping) return;
    stopping = true;
    log("worker.stopping", { inFlight: inFlight.size, parked: pendingReports.size, killGuards: options.killGuardsOnExit });
    for (const parked of pendingReports.values()) clearInterval(parked.timer);
    pendingReports.clear();
    if (options.killGuardsOnExit) {
      for (const entry of inFlight.values()) {
        stopHeartbeat(entry);
        if (entry.guard?.pid) {
          try {
            process.kill(-entry.guard.pid, "SIGKILL");
          } catch {
            /* already gone */
          }
        }
      }
      await sleep(150);
    } else if (inFlight.size > 0) {
      // Leave guards running: this models a worker that vanished while its
      // transcodes were still occupying channels. Leases lapse and the queue
      // service reclaims them.
      for (const entry of inFlight.values()) stopHeartbeat(entry);
      log("worker.leaving_guards_running", { attempts: [...inFlight.keys()] });
    }
  };

  process.on("SIGTERM", () => void shutdown().then(() => process.exit(0)));
  process.on("SIGINT", () => void shutdown().then(() => process.exit(0)));

  log("worker.ready", { workerId: options.workerId, concurrency: options.concurrency });
  await claimLoop();

  if (fatal) throw fatal;
  await shutdown();
}

export function workerOptionsFromConfig(overrides: Partial<WorkerOptions> = {}): WorkerOptions {
  const config = loadConfig();
  return {
    serviceUrl: config.serviceUrl,
    workerId: config.workerId,
    concurrency: Math.max(1, config.channels),
    pollMs: config.pollMs,
    jobDir: config.jobDir,
    fixtureJournal: config.fixtureJournalPath,
    channelScope: config.channelScope,
    channels: config.channels,
    // Graceful stop (SIGTERM/SIGINT) tears down our own guards so a normal
    // deployment stop leaks no channels. A hard kill (SIGKILL) bypasses this
    // and models a vanished worker; the queue then reclaims on lease expiry.
    killGuardsOnExit: process.env.TQ_KILL_GUARDS_ON_EXIT !== "0",
    heartbeatFallbackMs: config.heartbeatMs,
    reportRetryMs: config.reportRetryMs,
    ...overrides,
  };
}

if (process.argv[1] && path.resolve(process.argv[1]) === path.resolve(import.meta.filename)) {
  runWorker(workerOptionsFromConfig()).catch((err) => {
    log("worker.crashed", { error: (err as Error).stack ?? String(err) });
    process.exit(1);
  });
}
