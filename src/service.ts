import http from "node:http";
import fs from "node:fs";
import path from "node:path";
import { URL } from "node:url";
import { loadConfig, type Config } from "./config.js";
import { Store, StoreError } from "./db.js";
import { readOccupiedSeats } from "./seats.js";
import { signalGroupIfMatches, sleep } from "./process.js";
import type {
  ApiErrorBody,
  ClaimedTask,
  HandoffClaim,
  StatsResponse,
  TaskInput,
  TaskRecord,
  TaskState,
  TranscodeResult,
} from "./types.js";

class HttpError extends Error {
  constructor(
    readonly status: number,
    readonly code: string,
    message: string,
    readonly details?: unknown,
  ) {
    super(message);
  }
}

const TASK_STATES: TaskState[] = ["queued", "running", "succeeded", "failed", "cancelled"];

function json(res: http.ServerResponse, status: number, body: unknown): void {
  const payload = Buffer.from(JSON.stringify(body));
  res.writeHead(status, {
    "content-type": "application/json; charset=utf-8",
    "content-length": String(payload.byteLength),
    "cache-control": "no-store",
  });
  res.end(payload);
}

function errorBody(err: unknown): { status: number; body: ApiErrorBody } {
  if (err instanceof HttpError) {
    return {
      status: err.status,
      body: { error: { code: err.code, message: err.message, details: err.details } },
    };
  }
  if (err instanceof StoreError) {
    return { status: err.httpStatus, body: { error: { code: err.code, message: err.message } } };
  }
  const message = err instanceof Error ? err.message : String(err);
  return { status: 500, body: { error: { code: "internal", message } } };
}

async function readJson(req: http.IncomingMessage, limitBytes = 1 << 20): Promise<unknown> {
  const chunks: Buffer[] = [];
  let size = 0;
  for await (const chunk of req) {
    const buf = chunk as Buffer;
    size += buf.byteLength;
    if (size > limitBytes) throw new HttpError(413, "payload_too_large", "request body too large");
    chunks.push(buf);
  }
  if (size === 0) return {};
  const text = Buffer.concat(chunks).toString("utf8");
  try {
    return JSON.parse(text);
  } catch {
    throw new HttpError(400, "invalid_json", "request body is not valid JSON");
  }
}

function str(value: unknown, field: string, opts: { max?: number; optional?: boolean } = {}): string | undefined {
  if (value === undefined || value === null) {
    if (opts.optional) return undefined;
    throw new HttpError(400, "invalid_request", `${field} is required`);
  }
  if (typeof value !== "string" || value.trim() === "") {
    throw new HttpError(400, "invalid_request", `${field} must be a non-empty string`);
  }
  if (opts.max && value.length > opts.max) {
    throw new HttpError(400, "invalid_request", `${field} exceeds ${opts.max} characters`);
  }
  return value;
}

function num(value: unknown, field: string, opts: { min?: number; max?: number; optional?: boolean } = {}): number | undefined {
  if (value === undefined || value === null) {
    if (opts.optional) return undefined;
    throw new HttpError(400, "invalid_request", `${field} is required`);
  }
  if (typeof value !== "number" || !Number.isFinite(value)) {
    throw new HttpError(400, "invalid_request", `${field} must be a finite number`);
  }
  if (opts.min !== undefined && value < opts.min) {
    throw new HttpError(400, "invalid_request", `${field} must be >= ${opts.min}`);
  }
  if (opts.max !== undefined && value > opts.max) {
    throw new HttpError(400, "invalid_request", `${field} must be <= ${opts.max}`);
  }
  return value;
}

function parseTaskInput(body: unknown): TaskInput {
  if (typeof body !== "object" || body === null) {
    throw new HttpError(400, "invalid_request", "body must be a JSON object");
  }
  const b = body as Record<string, unknown>;
  const simRaw = b.simulation;
  let simulation: TaskInput["simulation"];
  if (simRaw !== undefined) {
    if (typeof simRaw !== "object" || simRaw === null) {
      throw new HttpError(400, "invalid_request", "simulation must be an object");
    }
    const s = simRaw as Record<string, unknown>;
    const mode = s.mode;
    if (mode !== undefined && mode !== "normal" && mode !== "hang" && mode !== "fail") {
      throw new HttpError(400, "invalid_request", "simulation.mode must be normal|hang|fail");
    }
    const durationMs = num(s.durationMs, "simulation.durationMs", { min: 1, max: 3_600_000, optional: true });
    const hangOnAttempts = s.hangOnAttempts;
    if (
      hangOnAttempts !== undefined &&
      (!Array.isArray(hangOnAttempts) ||
        hangOnAttempts.some((n) => typeof n !== "number" || !Number.isInteger(n) || n < 1))
    ) {
      throw new HttpError(400, "invalid_request", "simulation.hangOnAttempts must be an array of positive integers");
    }
    simulation = {
      ...(mode !== undefined ? { mode: mode as "normal" | "hang" | "fail" } : {}),
      ...(durationMs !== undefined ? { durationMs } : {}),
      ...(hangOnAttempts !== undefined ? { hangOnAttempts: hangOnAttempts as number[] } : {}),
    };
  }
  return {
    clipId: str(b.clipId, "clipId", { max: 200, optional: true }),
    source: str(b.source, "source", { max: 2000 })!,
    profile: str(b.profile, "profile", { max: 200, optional: true }),
    simulation,
    maxAttempts: num(b.maxAttempts, "maxAttempts", { min: 1, max: 10, optional: true }),
    clientRequestId: str(b.clientRequestId, "clientRequestId", { max: 200, optional: true }),
  };
}

function positiveInt(value: string | null, field: string, fallback: number, max: number): number {
  if (value === null || value === "") return fallback;
  const n = Number(value);
  if (!Number.isInteger(n) || n < 1 || n > max) {
    throw new HttpError(400, "invalid_request", `${field} must be an integer between 1 and ${max}`);
  }
  return n;
}

export interface ServiceHandle {
  url: string;
  port: number;
  store: Store;
  close: () => Promise<void>;
}

export async function startService(
  overrides: Partial<Config> = {},
  log: (msg: string, extra?: unknown) => void = () => {},
): Promise<ServiceHandle> {
  const config: Config = { ...loadConfig(), ...overrides };
  const store = new Store(config.dbPath, {
    taskLeaseTtlMs: config.leaseTtlMs,
    maxTaskAttempts: 3,
  });
  fs.mkdirSync(config.jobDir, { recursive: true });

  const startedAt = Date.now();
  let peakInFlight = Number(store.metaGet("peak_in_flight") ?? "0");
  let reclaimed = Number(store.metaGet("reclaimed_total") ?? "0");
  let stopping = false;

  const killAttemptProcess = (pgid: number | null, pidStart: string | null): void => {
    if (!pgid) return;
    // A kill failure must never abort the reap transaction that precedes it, or
    // one unkillable process would wedge the whole queue. The channel slot is
    // released by the kernel when the process eventually dies; the attempt is
    // already marked abandoned, so the task can still move on.
    try {
      const killed = signalGroupIfMatches(pgid, pidStart, "SIGKILL");
      log("reaper.kill", { pgid, pidStart, killed });
    } catch (err) {
      log("reaper.kill_error", { pgid, pidStart, error: (err as Error).message });
    }
  };

  const reapOnce = (): void => {
    const now = Date.now();
    // Expire unclaimed handoffs first: a source worker polling its handoff sees
    // the closure and resumes normal ownership; nothing about the attempt moves.
    try {
      const expiredHandoffs = store.expireHandoffs(now);
      if (expiredHandoffs.length > 0) log("handoff.expired", expiredHandoffs);
    } catch (err) {
      log("handoff.expire_error", { error: (err as Error).message });
    }
    const reaped = store.reapExpired(now, killAttemptProcess);
    if (reaped.length > 0) {
      reclaimed += reaped.filter((r) => r.taskRequeued).length;
      store.metaSet("reclaimed_total", String(reclaimed));
      log("reaper.reclaimed", reaped);
    }
    // Keep the reported concurrency watermark honest across restarts.
    const inFlight = store.attemptStats().inFlight;
    if (inFlight > peakInFlight) {
      peakInFlight = inFlight;
      store.metaSet("peak_in_flight", String(peakInFlight));
    }
  };

  const reaper = setInterval(() => {
    if (stopping) return;
    try {
      reapOnce();
    } catch (err) {
      log("reaper.error", { error: (err as Error).message });
    }
  }, config.reclaimIntervalMs);
  reaper.unref();

  const computeStats = (): StatsResponse => {
    const occupied = readOccupiedSeats(config.channelScope, config.channels).length;
    return {
      channels: {
        capacity: config.channels,
        occupied,
        available: Math.max(0, config.channels - occupied),
        scope: config.channelScope,
      },
      queue: store.queueStats(),
      attempts: store.attemptStats(),
      handoffs: store.handoffStats(),
      workers: store.liveWorkers(Math.max(config.leaseTtlMs * 3, 5_000)),
      peakConcurrencyTracked: peakInFlight,
      takeoverCount: reclaimed,
      uptimeMs: Date.now() - startedAt,
      startedAt,
    };
  };

  const server = http.createServer((req, res) => {
    void (async () => {
      try {
        const url = new URL(req.url ?? "/", `http://${req.headers.host ?? "localhost"}`);
        const segments = url.pathname.split("/").filter(Boolean);
        const method = req.method ?? "GET";

        if (segments.length === 0 || (segments.length === 1 && segments[0] === "health")) {
          json(res, 200, { ok: true, service: "transcode-queue", startedAt });
          return;
        }

        if (segments[0] === "config" && method === "GET" && segments.length === 1) {
          json(res, 200, {
            channels: config.channels,
            channelScope: config.channelScope,
            leaseTtlMs: config.leaseTtlMs,
            heartbeatMs: config.heartbeatMs,
            fixtureJournalPath: config.fixtureJournalPath,
            jobDir: config.jobDir,
          });
          return;
        }

        if (segments[0] === "stats" && method === "GET" && segments.length === 1) {
          json(res, 200, computeStats());
          return;
        }

        if (segments[0] === "tasks") {
          if (segments.length === 1 && method === "POST") {
            const input = parseTaskInput(await readJson(req));
            const { task, created } = store.createTask(input);
            json(res, created ? 201 : 200, task);
            return;
          }
          if (segments.length === 1 && method === "GET") {
            const limit = positiveInt(url.searchParams.get("limit"), "limit", 50, 500);
            const stateParam = url.searchParams.get("state");
            if (stateParam !== null && !TASK_STATES.includes(stateParam as TaskState)) {
              throw new HttpError(400, "invalid_request", `state must be one of ${TASK_STATES.join(", ")}`);
            }
            json(res, 200, {
              tasks: store.listTasks(limit, (stateParam ?? undefined) as TaskState | undefined),
            });
            return;
          }
          if (segments.length === 2) {
            const id = segments[1]!;
            const task = store.getTask(id);
            if (!task) throw new HttpError(404, "not_found", `task ${id} not found`);
            if (method === "GET") {
              json(res, 200, task);
              return;
            }
            if (method === "DELETE") {
              json(res, 200, store.cancel(id));
              return;
            }
          }
          if (segments.length === 3 && segments[2] === "attempts" && method === "GET") {
            const id = segments[1]!;
            if (!store.getTask(id)) throw new HttpError(404, "not_found", `task ${id} not found`);
            json(res, 200, { attempts: store.listAttempts(id) });
            return;
          }
          if (segments.length === 3 && segments[2] === "events" && method === "GET") {
            const id = segments[1]!;
            if (!store.getTask(id)) throw new HttpError(404, "not_found", `task ${id} not found`);
            json(res, 200, { events: store.eventsForTask(id) });
            return;
          }
        }

        if (segments[0] === "claims") {
          if (segments.length === 1 && method === "POST") {
            const body = (await readJson(req)) as Record<string, unknown>;
            const workerId = str(body.workerId, "workerId", { max: 200 })!;

            // Admission control. `occupied` is measured from the kernel ledger
            // (bound abstract sockets), so it is authoritative even across a
            // service restart. `waiting` counts attempts already committed to a
            // worker but not yet holding a slot; subtracting it keeps us from
            // promising the same free slot to two claims.
            const occupied = readOccupiedSeats(config.channelScope, config.channels).length;
            const waiting = store.attemptsWaitingForSeat();
            const available = config.channels - occupied - waiting;
            if (available <= 0) {
              json(res, 200, { claim: null, reason: "no_channel" });
              return;
            }
            const claimed = store.claim(workerId);
            if (!claimed) {
              json(res, 200, { claim: null, reason: "no_task" });
              return;
            }
            const payload: ClaimedTask = {
              task: claimed.task,
              attempt: {
                id: claimed.attempt.id,
                attemptNo: claimed.attempt.attemptNo,
                leaseToken: claimed.leaseToken,
                leaseExpiresAt: claimed.attempt.leaseExpiresAt,
                heartbeatMs: config.heartbeatMs,
              },
              guardToken: claimed.guardToken,
            };
            json(res, 200, { claim: payload, reason: null });
            return;
          }
        }

        if (segments[0] === "attempts" && segments.length >= 3) {
          const attemptId = segments[1]!;
          const action = segments[2];
          if (segments.length === 3 && method === "POST") {
            const body = (await readJson(req)) as Record<string, unknown>;
            if (action === "started") {
              // Guard-authenticated: the channel guard keeps its credential
              // across a handoff, so this uses guardToken rather than the lease.
              const guardToken = str(body.guardToken, "guardToken", { max: 200 })!;
              const info = body.proc as Record<string, unknown> | undefined;
              if (!info) throw new HttpError(400, "invalid_request", "proc is required");
              const pid = num(info.pid, "proc.pid", { min: 1 })!;
              const pgid = num(info.pgid, "proc.pgid", { min: 1 })!;
              const pidStart = str(info.pidStart, "proc.pidStart", { max: 64 })!;
              store.registerProc(attemptId, guardToken, { pid, pgid, pidStart });
              const seatInfo = body.seat as Record<string, unknown> | undefined;
              if (seatInfo) {
                const seat = num(seatInfo.seat, "seat.seat", { min: 0, max: 63 })!;
                const scope = str(seatInfo.scope, "seat.scope", { max: 64 })!;
                const seatPid = num(seatInfo.pid, "seat.pid", { min: 1 })!;
                const seatPidStart = str(seatInfo.pidStart, "seat.pidStart", { max: 64 })!;
                store.registerSeat(attemptId, guardToken, { seat, scope, pid: seatPid, pidStart: seatPidStart });
              }
              json(res, 200, { ok: true });
              return;
            }
            if (action === "guard-lease") {
              const guardToken = str(body.guardToken, "guardToken", { max: 200 })!;
              const status = store.guardStatus(attemptId, guardToken);
              json(res, 200, {
                valid: status.active,
                status: status.status,
                leaseExpiresAt: status.leaseExpiresAt,
                handoff: status.handoff ? { status: status.handoff.status } : null,
              });
              return;
            }
            const leaseToken = str(body.leaseToken, "leaseToken", { max: 200 })!;
            if (action === "heartbeat") {
              const expires = store.heartbeat(attemptId, leaseToken);
              json(res, 200, { ok: true, leaseExpiresAt: expires });
              return;
            }
            if (action === "complete") {
              const r = (body.result ?? {}) as Record<string, unknown>;
              const result: Omit<TranscodeResult, "attemptId" | "attemptNo" | "workerId" | "completedAt"> = {
                outputPath: str(r.outputPath, "result.outputPath", { max: 4000 })!,
                checksum: str(r.checksum, "result.checksum", { max: 200 })!,
                frames: num(r.frames, "result.frames", { min: 0 })!,
                bytes: num(r.bytes, "result.bytes", { min: 0 })!,
                clipId: str(r.clipId, "result.clipId", { max: 200 })!,
                profile: str(r.profile, "result.profile", { max: 200 })!,
                simulatedDurationMs: num(r.simulatedDurationMs, "result.simulatedDurationMs", { min: 0 })!,
              };
              const task = store.complete(attemptId, leaseToken, result);
              json(res, 200, task);
              return;
            }
            if (action === "fail") {
              const message = str(body.error, "error", { max: 4000 })!;
              const task = store.failAttempt(attemptId, leaseToken, message);
              json(res, 200, task);
              return;
            }
            if (action === "release") {
              const reason = str(body.reason, "reason", { max: 4000, optional: true }) ?? "released";
              const task = store.release(attemptId, leaseToken, reason);
              json(res, 200, task);
              return;
            }
            if (action === "lease") {
              json(res, 200, store.leaseStatus(attemptId, leaseToken));
              return;
            }
            if (action === "handoff") {
              const workerId = str(body.workerId, "workerId", { max: 200 })!;
              const handoff = store.beginHandoff(attemptId, leaseToken, workerId);
              // Tell the source worker whether it is now free to exit. If the
              // handoff is already accepted, the old lease is dead and it must stop.
              json(res, 200, { ok: true, handoff });
              return;
            }
          }

          // Handoff cancel: POST /attempts/:id/handoff/cancel.
          if (segments.length === 4 && segments[2] === "handoff" && segments[3] === "cancel" && method === "POST") {
            const body = (await readJson(req)) as Record<string, unknown>;
            const leaseToken = str(body.leaseToken, "leaseToken", { max: 200 })!;
            const workerId = str(body.workerId, "workerId", { max: 200 })!;
            const handoff = store.cancelHandoff(attemptId, leaseToken, workerId);
            json(res, 200, { ok: true, handoff });
            return;
          }
        }

        // Pending handoffs a candidate successor may adopt. `workerId` is the
        // asking worker; the answer never contains lease tokens.
        if (segments[0] === "handoffs" && segments.length === 1 && method === "GET") {
          const workerId = str(url.searchParams.get("workerId"), "workerId", { max: 200 })!;
          const pending = store.listPendingHandoffs().filter((h) => h.fromWorkerId !== workerId);
          json(res, 200, {
            handoffs: pending.map((h) => ({
              attemptId: h.attemptId,
              taskId: h.taskId,
              status: h.status,
              expiresAt: h.expiresAt,
            })),
          });
          return;
        }

        // Handoff status by attempt. Deliberately unauthenticated: it exposes
        // only the lifecycle state (which the source worker needs after its own
        // lease was revoked by the transfer), never a credential.
        if (segments[0] === "handoffs" && segments.length === 2 && method === "GET") {
          const attemptId = segments[1]!;
          const handoff = store.getHandoff(attemptId);
          json(res, 200, {
            handoff: handoff
              ? {
                  attemptId: handoff.attemptId,
                  taskId: handoff.taskId,
                  status: handoff.status,
                  expiresAt: handoff.expiresAt,
                  acceptedBy: handoff.acceptedBy,
                }
              : null,
          });
          return;
        }

        // Successor adopts a handoff. Idempotent for the same worker so a retry
        // after a lost response (or a service restart) resumes the same attempt
        // with the same derived lease token.
        if (segments[0] === "handoffs" && segments.length === 3 && segments[2] === "accept" && method === "POST") {
          const attemptId = segments[1]!;
          const body = (await readJson(req)) as Record<string, unknown>;
          const workerId = str(body.workerId, "workerId", { max: 200 })!;
          const accepted = store.acceptHandoff(attemptId, workerId);
          const attempt = accepted.attempt;
          const handoffClaim: HandoffClaim = {
            task: accepted.task,
            attempt: {
              id: attempt.id,
              attemptNo: attempt.attemptNo,
              leaseToken: accepted.leaseToken,
              leaseExpiresAt: attempt.leaseExpiresAt,
              heartbeatMs: config.heartbeatMs,
              seat: attempt.seat,
            },
            previousWorkerId: accepted.handoff.fromWorkerId,
            guard: { pid: attempt.pid, pgid: attempt.pgid, pidStart: attempt.pidStart },
            outcomePath: path.join(config.jobDir, attempt.id, "outcome.json"),
            handoffExpiresAt: accepted.handoff.expiresAt,
          };
          json(res, 200, handoffClaim);
          return;
        }

        // Worker presence + drain signalling. A draining worker stops claiming
        // new tasks; the service routes pending handoffs only to non-draining
        // workers with spare capacity.
        if (segments[0] === "workers" && segments.length === 2 && method === "POST") {
          const body = (await readJson(req)) as Record<string, unknown>;
          const workerId = str(body.workerId, "workerId", { max: 200 })!;
          if (segments[1] === "drain") {
            store.workerHeartbeat(workerId, {
              capacity: num(body.capacity, "capacity", { min: 1, max: 64 })!,
              inFlight: num(body.inFlight, "inFlight", { min: 0, max: 64 })!,
              draining: body.draining === true,
            });
            json(res, 200, { ok: true });
            return;
          }
          if (segments[1] === "leave") {
            store.workerLeave(workerId);
            json(res, 200, { ok: true });
            return;
          }
          throw new HttpError(404, "not_found", `no route for ${method} ${url.pathname}`);
        }

        throw new HttpError(404, "not_found", `no route for ${method} ${url.pathname}`);
      } catch (err) {
        const { status, body } = errorBody(err);
        if (status >= 500) log("http.error", { error: (err as Error).stack ?? String(err) });
        json(res, status, body);
      }
    })();
  });

  server.keepAliveTimeout = 5000;
  server.requestTimeout = 30_000;

  await new Promise<void>((resolve, reject) => {
    server.once("error", reject);
    server.listen(config.port, config.host, () => resolve());
  });
  const address = server.address();
  if (address === null || typeof address === "string") throw new Error("unexpected listen address");
  const url = `http://${config.host}:${address.port}`;

  // Startup recovery: anything whose lease died while we were down is reclaimed now.
  reapOnce();
  log("service.started", { url, channels: config.channels, scope: config.channelScope });

  return {
    url,
    port: address.port,
    store,
    close: async () => {
      stopping = true;
      clearInterval(reaper);
      await new Promise<void>((resolve) => {
        server.close(() => resolve());
        server.closeIdleConnections();
      });
      // Give in-flight handlers a moment to finish writing. Durability does not
      // depend on the checkpoint: every terminal transition commits with
      // synchronous=FULL, so a crash immediately after this point loses nothing.
      await sleep(10);
      try {
        store.db.exec("PRAGMA wal_checkpoint(TRUNCATE)");
      } catch {
        /* another process is reading; the WAL is still valid */
      }
      store.close();
    },
  };
}
