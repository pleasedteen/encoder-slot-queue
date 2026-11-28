import http from "node:http";
import fs from "node:fs";
import path from "node:path";
import { URL } from "node:url";
import { loadConfig, type Config } from "./config.js";
import { Store, StoreError } from "./db.js";
import { readOccupiedSeats } from "./seats.js";
import { processIdentityMatches, signalGroupIfMatches, sleep } from "./process.js";
import { AuthError, authorize, classifyEndpoint } from "./auth.js";
import {
  RegistrationError,
  verifyProcOwnership,
  verifySeatOwnership,
  type ProcRegistration,
  type SeatRegistration,
} from "./registration.js";
import type {
  ApiErrorBody,
  ClaimedTask,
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
  if (err instanceof AuthError) {
    return { status: err.status, body: { error: { code: err.code, message: err.message } } };
  }
  if (err instanceof RegistrationError) {
    // All registration refusals are conflicts: the lease is fine, but the
    // process/seat facts do not belong to this attempt.
    return { status: 409, body: { error: { code: err.code, message: err.message } } };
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

  /**
   * Final gate before a reclaim signal. The attempt row has already been closed
   * at this point, but a signal is only sent when:
   *   - the group leader still has the exact kernel start time we registered
   *     (defeats PID reuse), and
   *   - no other still-live attempt has bound that group.
   * Everything else suppresses the kill while the queue still moves on.
   */
  const isSafeToReapGroup = (
    target: { attemptId: string; pgid: number; pidStart: string | null },
    liveBindings: { attemptId: string; pgid: number; pidStart: string | null }[],
  ): boolean => {
    if (target.pidStart === null || target.pidStart === "") {
      log("reaper.kill_suppressed", { reason: "no registered start time", ...target });
      return false;
    }
    if (!processIdentityMatches(target.pgid, target.pidStart)) {
      log("reaper.kill_suppressed", { reason: "identity mismatch (PID reused)", ...target });
      return false;
    }
    const foreignOwner = liveBindings.find(
      (b) => b.pgid === target.pgid && b.attemptId !== target.attemptId,
    );
    if (foreignOwner) {
      log("reaper.kill_suppressed", { reason: "group owned by another live attempt", ...target, foreignOwner });
      return false;
    }
    return true;
  };

  const reapOnce = (): void => {
    const now = Date.now();
    const reaped = store.reapExpired(now, killAttemptProcess, isSafeToReapGroup);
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

        // Authorization boundary. Submission/observation stays open to
        // submitter tokens; claiming and attempt control require a worker
        // token, so untrusted HTTP clients cannot drive execution or registers.
        authorize(
          req.headers,
          classifyEndpoint(method, segments),
          { submitter: config.submitterTokens, worker: config.workerTokens },
        );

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
            // Never echo the bearer tokens themselves; only their configuration.
            auth: {
              submitterTokenCount: config.submitterTokens.length,
              workerTokenCount: config.workerTokens.length,
              credentialsPath: config.credentialsPath,
            },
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
            const leaseToken = str(body.leaseToken, "leaseToken", { max: 200 })!;
            if (action === "heartbeat") {
              const expires = store.heartbeat(attemptId, leaseToken);
              json(res, 200, { ok: true, leaseExpiresAt: expires });
              return;
            }
            if (action === "started") {
              const info = body.proc as Record<string, unknown> | undefined;
              if (!info) throw new HttpError(400, "invalid_request", "proc is required");
              const pid = num(info.pid, "proc.pid", { min: 1 })!;
              const pgid = num(info.pgid, "proc.pgid", { min: 1 })!;
              const pidStart = str(info.pidStart, "proc.pidStart", { max: 64 })!;
              const procInfo: ProcRegistration = { pid, pgid, pidStart };

              // Only a process the calling worker actually started may be
              // registered for this attempt. Parentage is verified against the
              // live /proc process tree, not request-supplied fields.
              verifyProcOwnership(procInfo);
              store.registerProc(attemptId, leaseToken, procInfo);

              const seatInfo = body.seat as Record<string, unknown> | undefined;
              if (seatInfo) {
                const seat = num(seatInfo.seat, "seat.seat", { min: 0, max: 63 })!;
                const scope = str(seatInfo.scope, "seat.scope", { max: 64 })!;
                const seatPid = num(seatInfo.pid, "seat.pid", { min: 1 })!;
                const seatPidStart = str(seatInfo.pidStart, "seat.pidStart", { max: 64 })!;
                if (scope !== config.channelScope) {
                  throw new HttpError(409, "seat_foreign_process", "seat scope does not match this service");
                }
                if (seat >= config.channels) {
                  throw new HttpError(409, "seat_foreign_process", "seat number exceeds the configured capacity");
                }
                const seatReg: SeatRegistration = { seat, scope, pid: seatPid, pidStart: seatPidStart };
                // Kernel fact: the abstract socket must really be held by this
                // guard process right now. A duplicate registration that names a
                // different holder is refused before it can touch the database.
                verifySeatOwnership(seatReg, procInfo);
                store.registerSeat(attemptId, leaseToken, seatReg);
              }
              json(res, 200, { ok: true });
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
          }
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
