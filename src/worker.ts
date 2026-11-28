/**
 * worker: an independent process that claims tasks, hosts each attempt in a
 * detached channel-guard process group, renews leases, and reports outcomes.
 *
 * The worker is deliberately disposable. If it dies, its guards keep running
 * and keep holding their channels; the queue service detects the lapsed lease
 * and kills those groups, which frees the channel in the kernel.
 *
 * Rolling shutdown: on SIGTERM/SIGINT a worker drains. It stops claiming new
 * tasks and offers each in-flight attempt for handoff. A successor adopts the
 * attempt without restarting the transcode: the guard, its fixture, the seat,
 * the attempt id/number and the attempt budget all stay put; only the lease
 * credential moves. Once the queue confirms the handoff, the old worker exits
 * immediately. If no successor shows up before the handoff window closes, the
 * attempt is reclaimed by the ordinary lease-expiry path.
 */
import fs from "node:fs";
import path from "node:path";
import { spawn, type ChildProcess } from "node:child_process";
import { loadConfig, CHANNEL_GUARD_SRC, FIXTURE_SRC } from "./config.js";
import { ApiClient, ApiError, NetworkError } from "./http-client.js";
import type { ClaimedTask, HandoffClaim } from "./types.js";
import type { GuardOutcome } from "./guard-protocol.js";

interface InFlight {
  claimed: ClaimedTask;
  guard: ChildProcess | null;
  heartbeatTimer: NodeJS.Timeout | null;
  outcomeTimer: NodeJS.Timeout | null;
  leaseLost: boolean;
  /** The handoff window is open and the queue owns the next step. */
  handingOff: boolean;
  /** Set once the queue confirms the successor accepted; then we must stop. */
  handedOff: boolean;
  /** True for an attempt adopted from another worker; no guard was spawned. */
  adopted: boolean;
  guardPid: number | null;
  /** Process group of the guard that owns the seat (kept across handoffs). */
  guardPgid: number | null;
  /** When we first noticed the guard process is gone (for a short grace period). */
  guardGoneAt: number | null;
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

function pidAlive(pid: number | null): boolean {
  if (!pid) return false;
  try {
    const stat = fs.readFileSync(`/proc/${pid}/stat`, "utf8");
    const state = stat.slice(stat.lastIndexOf(")") + 2).trim()[0];
    return state !== "Z";
  } catch {
    return false;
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
  /** How long a draining worker waits for its handoffs to be accepted. */
  drainTimeoutMs?: number;
}

const DEFAULT_DRAIN_TIMEOUT_MS = 20_000;

export async function runWorker(options: WorkerOptions): Promise<void> {
  const client = new ApiClient(options.serviceUrl, 5000);
  const inFlight = new Map<string, InFlight>();
  let stopping = false;
  let draining = false;
  let fatal: Error | null = null;
  const drainTimeoutMs = options.drainTimeoutMs ?? DEFAULT_DRAIN_TIMEOUT_MS;

  const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

  const stopHeartbeat = (entry: InFlight) => {
    if (entry.heartbeatTimer) {
      clearInterval(entry.heartbeatTimer);
      entry.heartbeatTimer = null;
    }
  };

  const finish = async (
    attemptId: string,
    entry: InFlight,
    outcome: GuardOutcome | null,
    exit: { code: number | null; signal: NodeJS.Signals | null },
    opts: { flush?: boolean } = {},
  ) => {
    stopHeartbeat(entry);
    inFlight.delete(attemptId);
    const attempt = entry.claimed.attempt;
    // On shutdown with killGuardsOnExit we SIGKILL the guard; its "exit" event
    // must not be misreported as a transcode failure. The queue reclaims the
    // attempt when the lease lapses. A handed-off attempt is no longer ours at
    // all: the successor reports it, so we must stay silent.
    if (entry.handedOff) {
      log("attempt.handed_off", { attemptId });
      return;
    }
    if (entry.leaseLost) {
      log("attempt.lease_lost", { attemptId, taskId: entry.claimed.task.id });
      return;
    }

    // A finished transcode must never be thrown away just because the worker is
    // shutting down: if we still hold the lease, confirm the result. Only a
    // genuinely incomplete execution is abandoned to the reaper on shutdown.
    const finishedWork = outcome?.status === "completed" && outcome.result;
    if (!finishedWork && !opts.flush && stopping && options.killGuardsOnExit) {
      log("attempt.abandoned_on_shutdown", { attemptId });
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

  const startHeartbeat = (entry: InFlight) => {
    const attempt = entry.claimed.attempt;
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
            // During a handoff the successor takes the lease; a 409 is expected
            // and must not be treated as losing an attempt we already gave up.
            if (entry.handingOff || entry.handedOff) return;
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
  };

  const watchOutcome = (entry: InFlight, attemptId: string) => {
    // Poll for the outcome file rather than relying on a child exit event: an
    // adopted attempt has no child handle, and even for our own guard the file
    // is the authoritative truth after the process dies. If the guard itself
    // disappears without writing an outcome, report the failure so the task does
    // not sit until lease expiry.
    const timer = setInterval(() => {
      if (inFlight.get(attemptId) !== entry) {
        clearInterval(timer);
        return;
      }
      const outcome = readOutcome(options.jobDir, attemptId);
      if (outcome) {
        clearInterval(timer);
        entry.outcomeTimer = null;
        void finish(attemptId, entry, outcome, { code: null, signal: null }).catch((err) => {
          fatal = err instanceof Error ? err : new Error(String(err));
          log("fatal", { message: fatal.message });
        });
        return;
      }
      // Guard gone and no outcome: a guard that died mid-flight never wrote one.
      if (entry.guardPid !== null && !pidAlive(entry.guardPid)) {
        // Give the guard's last write a couple of ticks before declaring failure.
        if (!entry.guardGoneAt) entry.guardGoneAt = Date.now();
        if (Date.now() - entry.guardGoneAt > 500) {
          clearInterval(timer);
          entry.outcomeTimer = null;
          void finish(attemptId, entry, null, { code: null, signal: null }).catch((err) => {
            fatal = err instanceof Error ? err : new Error(String(err));
            log("fatal", { message: fatal.message });
          });
        }
      }
    }, 60);
    entry.outcomeTimer = timer;
    timer.unref();
  };

  const startAttempt = (claimed: ClaimedTask) => {
    const attempt = claimed.attempt;
    const entry: InFlight = {
      claimed,
      guard: null,
      heartbeatTimer: null,
      outcomeTimer: null,
      leaseLost: false,
      handingOff: false,
      handedOff: false,
      adopted: false,
      guardPid: null,
      guardPgid: null,
      guardGoneAt: null,
    };
    inFlight.set(attempt.id, entry);

    const env: NodeJS.ProcessEnv = {
      ...process.env,
      TQ_SERVICE_URL: options.serviceUrl,
      TQ_CHANNEL_SCOPE: options.channelScope,
      TQ_CHANNELS: String(options.channels),
      TQ_ATTEMPT_ID: attempt.id,
      TQ_GUARD_TOKEN: claimed.guardToken,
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
    entry.guardPid = guard.pid ?? null;
    // Detached spawn makes the guard its own group leader (pgid === pid).
    entry.guardPgid = guard.pid ?? null;
    guard.unref();
    log("attempt.started", { attemptId: attempt.id, taskId: claimed.task.id, guardPid: guard.pid, attemptNo: attempt.attemptNo });

    startHeartbeat(entry);
    watchOutcome(entry, attempt.id);

    guard.once("exit", (code, signal) => {
      // The outcome file is watched separately; the exit event just lets us
      // report promptly when the guard died without writing one.
      setTimeout(() => {
        if (inFlight.get(attempt.id) !== entry) return;
        const outcome = readOutcome(options.jobDir, attempt.id);
        if (outcome) {
          void finish(attempt.id, entry, outcome, { code, signal }).catch((err) => {
            fatal = err instanceof Error ? err : new Error(String(err));
            log("fatal", { message: fatal.message });
          });
        }
      }, 30);
    });
    guard.once("error", (err) => {
      log("guard.spawn_error", { attemptId: attempt.id, message: err.message });
      stopHeartbeat(entry);
      inFlight.delete(attempt.id);
    });
  };

  /**
   * Adopt an attempt from a draining worker. The guard and fixture keep running;
   * we only begin renewing the transferred lease and watching the same outcome
   * file. The result is reported exactly once by whoever ends up owning it.
   */
  const adoptAttempt = (claim: HandoffClaim) => {
    const attempt = claim.attempt;
    const claimed: ClaimedTask = {
      task: claim.task,
      attempt: {
        id: attempt.id,
        attemptNo: attempt.attemptNo,
        leaseToken: attempt.leaseToken,
        leaseExpiresAt: attempt.leaseExpiresAt,
        heartbeatMs: attempt.heartbeatMs,
      },
      guardToken: "",
    };
    const entry: InFlight = {
      claimed,
      guard: null,
      heartbeatTimer: null,
      outcomeTimer: null,
      leaseLost: false,
      handingOff: false,
      handedOff: false,
      adopted: true,
      guardPid: claim.guard.pid,
      guardPgid: claim.guard.pgid,
      guardGoneAt: null,
    };
    inFlight.set(attempt.id, entry);
    log("attempt.adopted", {
      attemptId: attempt.id,
      taskId: claim.task.id,
      attemptNo: attempt.attemptNo,
      from: claim.previousWorkerId,
      seat: attempt.seat,
      guardPid: claim.guard.pid,
    });
    startHeartbeat(entry);
    watchOutcome(entry, attempt.id);
  };

  const claimLoop = async () => {
    while (!stopping) {
      if (draining || inFlight.size >= options.concurrency) {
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

  /**
   * Successor loop: repeatedly look for handoffs and try to adopt one we have
   * room for. This is what lets a *new* worker rescue work from a draining one
   * without restarting any transcode.
   */
  const handoffLoop = async () => {
    while (!stopping && !draining) {
      if (inFlight.size >= options.concurrency) {
        await sleep(options.pollMs);
        continue;
      }
      let pending: { attemptId: string }[] = [];
      try {
        const res = await client.pendingHandoffs(options.workerId);
        pending = res.handoffs;
      } catch (err) {
        if (err instanceof NetworkError || (err instanceof ApiError && err.status >= 500)) {
          await sleep(Math.max(options.pollMs, 100));
          continue;
        }
        throw err;
      }
      if (pending.length === 0) {
        await sleep(Math.max(options.pollMs, 80));
        continue;
      }
      for (const h of pending) {
        if (inFlight.size >= options.concurrency || inFlight.has(h.attemptId)) break;
        try {
          const claim = await client.acceptHandoff(h.attemptId, options.workerId);
          adoptAttempt(claim as unknown as HandoffClaim);
        } catch (err) {
          // Someone else won the race, or the window closed; keep looking.
          if (err instanceof ApiError && err.status === 409) continue;
          if (err instanceof NetworkError) break;
          if (err instanceof ApiError && err.status === 404) continue;
          throw err;
        }
      }
      await sleep(Math.max(options.pollMs, 80));
    }
  };

  /** Advertise liveness/capacity so the service can route work sensibly. */
  const presenceLoop = async () => {
    while (!stopping) {
      try {
        await client.drain(options.workerId, {
          capacity: options.concurrency,
          inFlight: inFlight.size,
          draining,
          handoffs: [...inFlight.values()].filter((e) => e.handingOff).map((e) => e.claimed.attempt.id),
        });
      } catch {
        /* service restarting; retry next tick */
      }
      await sleep(Math.max(options.pollMs, 100));
    }
  };

  /**
   * Offer an in-flight attempt for handoff until the queue reports it accepted
   * (then we exit) or the handoff window closes. Keeps renewing the lease in the
   * meantime so the attempt never lapses while a successor is arriving.
   */
  const offerHandoff = async (entry: InFlight) => {
    const attempt = entry.claimed.attempt;
    entry.handingOff = true;
    const deadline = Date.now() + drainTimeoutMs;
    // Note: `stopping` is already true during shutdown, so this loop is bounded
    // by the drain deadline, not by the stop flag.
    while (Date.now() < deadline) {
      // Once the lease has moved to a successor our token is dead; a heartbeat
      // 409 means the transfer landed. Check the handoff record to confirm.
      if (entry.handedOff) return "accepted" as const;
      try {
        const statusRes = await client.handoffStatus(attempt.id);
        const h = statusRes.handoff;
        if (h?.status === "accepted") {
          entry.handedOff = true;
          stopHeartbeat(entry);
          log("handoff.accepted", { attemptId: attempt.id, taskId: entry.claimed.task.id, acceptedBy: h.acceptedBy });
          inFlight.delete(attempt.id);
          if (entry.outcomeTimer) clearInterval(entry.outcomeTimer);
          return "accepted" as const;
        }
        if (h?.status === "cancelled" || h?.status === "expired") {
          entry.handingOff = false;
          log("handoff.withdrawn", { attemptId: attempt.id, status: h.status });
          return "withdrawn" as const;
        }
        try {
          const res = await client.beginHandoff(attempt.id, attempt.leaseToken, options.workerId);
          if (res.handoff?.status === "accepted") {
            entry.handedOff = true;
            stopHeartbeat(entry);
            inFlight.delete(attempt.id);
            if (entry.outcomeTimer) clearInterval(entry.outcomeTimer);
            log("handoff.accepted", { attemptId: attempt.id, taskId: entry.claimed.task.id });
            return "accepted" as const;
          }
        } catch (err) {
          if (err instanceof ApiError && (err.status === 404 || err.status === 409)) {
            // Lease revoked mid-handoff: either it was accepted (our heartbeat
            // would fail) or the task was reclaimed. Report the attempt as lost
            // so the shutdown cleanup does not kill a successor's guard.
            entry.leaseLost = true;
            entry.handingOff = false;
            log("handoff.lease_lost", { attemptId: attempt.id, code: err.code });
            return "lost" as const;
          }
          if (!(err instanceof NetworkError)) throw err;
        }
      } catch (err) {
        if (!(err instanceof NetworkError)) throw err;
      }

      try {
        await client.heartbeat(attempt.id, attempt.leaseToken);
      } catch (err) {
        if (err instanceof ApiError && err.status === 409) {
          // Our token no longer works. If it was accepted, the successor owns
          // the attempt and we must not tear down its guard; verify.
          const statusRes = await client.handoffStatus(attempt.id).catch(() => null);
          if (statusRes?.handoff?.status === "accepted") {
            entry.handedOff = true;
            log("handoff.accepted", { attemptId: attempt.id, taskId: entry.claimed.task.id });
          } else {
            entry.leaseLost = true;
            log("handoff.lease_lost", { attemptId: attempt.id });
          }
          stopHeartbeat(entry);
          inFlight.delete(attempt.id);
          if (entry.outcomeTimer) clearInterval(entry.outcomeTimer);
          return entry.handedOff ? ("accepted" as const) : ("lost" as const);
        }
        if (err instanceof NetworkError) {
          /* keep trying while the service restarts */
        } else {
          throw err;
        }
      }
      await sleep(Math.max(options.pollMs, 100));
    }
    // Timed out. Before giving up, close the offer so a late successor cannot
    // adopt an attempt whose execution we are about to kill. But if the accept
    // actually landed in the final instant, the successor owns it: we must NOT
    // tear its guard down. Resolve that race by checking the final status.
    try {
      const statusRes = await client.handoffStatus(attempt.id);
      const status = statusRes.handoff?.status;
      if (status === "accepted") {
        entry.handedOff = true;
        stopHeartbeat(entry);
        inFlight.delete(attempt.id);
        if (entry.outcomeTimer) clearInterval(entry.outcomeTimer);
        log("handoff.accepted", { attemptId: attempt.id, taskId: entry.claimed.task.id });
        return "accepted" as const;
      }
      if (status === "pending") {
        await client.cancelHandoff(attempt.id, attempt.leaseToken, options.workerId);
        log("handoff.cancelled_on_timeout", { attemptId: attempt.id });
      }
    } catch {
      /* lease may already be gone; the reaper will expire the handoff */
    }
    entry.handingOff = false;
    return "timeout" as const;
  };

  const shutdown = async () => {
    if (stopping) return;
    stopping = true;
    draining = true;
    log("worker.draining", { inFlight: inFlight.size, killGuards: options.killGuardsOnExit });
    // Mark ourselves draining in the presence table first, so a starting
    // successor is preferred for handoffs and we stop being offered fresh work.
    await client
      .drain(options.workerId, { capacity: options.concurrency, inFlight: inFlight.size, draining: true, handoffs: [] })
      .catch(() => {});


    if (!options.killGuardsOnExit) {
      // Leave guards running: this models a worker that vanished while its
      // transcodes were still occupying channels. Leases lapse and the queue
      // service reclaims them.
      for (const entry of inFlight.values()) stopHeartbeat(entry);
      log("worker.leaving_guards_running", { attempts: [...inFlight.keys()] });
      return;
    }

    // Rolling shutdown: offer every attempt for handoff. A confirmed handoff
    // means we can exit immediately without touching the guard or the seat.
    const entries = [...inFlight.values()];
    const results = await Promise.all(
      entries.map((entry) =>
        offerHandoff(entry).catch((err) => {
          log("handoff.offer_error", { attemptId: entry.claimed.attempt.id, message: (err as Error).message });
          return "error" as const;
        }),
      ),
    );

    const remaining = [...inFlight.values()].filter((e) => !e.handedOff && !e.leaseLost);
    if (remaining.length > 0) {
      // Anything not handed off is torn down as before, so a normal deployment
      // stop leaks no channel. But if the transcode already produced a result we
      // must not discard it: report it with the lease we still hold, and only
      // then release the channel. (A lost handoff never loses finished work.)
      for (const entry of remaining) {
        if (entry.leaseLost || entry.handedOff) continue;
        const outcome = readOutcome(options.jobDir, entry.claimed.attempt.id);
        if (!outcome) continue;
        try {
          await finish(entry.claimed.attempt.id, entry, outcome, { code: 0, signal: null }, { flush: true });
        } catch (err) {
          log("handoff.flush_error", { attemptId: entry.claimed.attempt.id, message: (err as Error).message });
        }
      }
      for (const entry of remaining) stopHeartbeat(entry);
      for (const entry of remaining) {
        // finish() may have already removed an entry whose result was flushed.
        if (!inFlight.has(entry.claimed.attempt.id)) continue;
        if (entry.guardPid) {
          try {
            process.kill(entry.guardPgid ? -entry.guardPgid : entry.guardPid, "SIGKILL");
          } catch {
            /* already gone */
          }
        }
      }
      await sleep(150);
    }
    log("worker.stopped", {
      handedOff: results.filter((r) => r === "accepted").length,
      remaining: remaining.length,
    });
  };

  let shutdownPromise: Promise<void> | null = null;
  const requestShutdown = (): Promise<void> => {
    shutdownPromise ??= shutdown();
    return shutdownPromise;
  };
  process.on("SIGTERM", () => void requestShutdown().then(() => process.exit(0)));
  process.on("SIGINT", () => void requestShutdown().then(() => process.exit(0)));

  log("worker.ready", { workerId: options.workerId, concurrency: options.concurrency });
  void claimLoop();
  void handoffLoop();
  void presenceLoop();

  // Keep the process alive until a signal arrives; then requestShutdown() drains
  // (handing off what it can) and the handler exits.
  await new Promise<void>((resolve) => {
    process.once("SIGTERM", resolve);
    process.once("SIGINT", resolve);
  });
  await requestShutdown();
  if (fatal) throw fatal;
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
    drainTimeoutMs: Number(process.env.TQ_DRAIN_TIMEOUT_MS ?? DEFAULT_DRAIN_TIMEOUT_MS),
    ...overrides,
  };
}

if (process.argv[1] && path.resolve(process.argv[1]) === path.resolve(import.meta.filename)) {
  runWorker(workerOptionsFromConfig()).catch((err) => {
    log("worker.crashed", { error: (err as Error).stack ?? String(err) });
    process.exit(1);
  });
}
