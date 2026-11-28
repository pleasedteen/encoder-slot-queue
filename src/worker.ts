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
}

export async function runWorker(options: WorkerOptions): Promise<void> {
  const client = new ApiClient(options.serviceUrl, 5000);
  const inFlight = new Map<string, InFlight>();
  let stopping = false;
  let fatal: Error | null = null;

  const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

  const stopHeartbeat = (entry: InFlight) => {
    if (entry.heartbeatTimer) {
      clearInterval(entry.heartbeatTimer);
      entry.heartbeatTimer = null;
    }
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

    if (entry.leaseLost) {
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
        // Service is unreachable. Keep the outcome on disk; the queue service
        // will reclaim on lease expiry, so a lost report is safe.
        log("attempt.report_unreachable", { attemptId, message: err.message });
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
    log("worker.stopping", { inFlight: inFlight.size, killGuards: options.killGuardsOnExit });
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
    // Defaults to one in-flight attempt per channel; tests may pin a worker to a
    // single slot (TQ_WORKER_CONCURRENCY=1) for deterministic ownership.
    concurrency: Math.max(
      1,
      Math.min(
        Math.max(1, config.channels),
        Number.parseInt(process.env.TQ_WORKER_CONCURRENCY ?? String(config.channels), 10) || config.channels,
      ),
    ),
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
    ...overrides,
  };
}

if (process.argv[1] && path.resolve(process.argv[1]) === path.resolve(import.meta.filename)) {
  runWorker(workerOptionsFromConfig()).catch((err) => {
    log("worker.crashed", { error: (err as Error).stack ?? String(err) });
    process.exit(1);
  });
}
