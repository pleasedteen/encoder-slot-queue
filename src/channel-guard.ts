/**
 * channel-guard: one process per transcode attempt.
 *
 * It runs in its own process group (detached from the worker), registers that
 * group with the queue service so a reaper can always find it, atomically takes
 * a channel slot, then hosts the transcode fixture for the slot's entire
 * lifetime. The slot is a bound abstract UNIX socket: the kernel frees it the
 * instant this process dies, including SIGKILL, so a wedged transcode can never
 * permanently leak a channel.
 *
 * Written to be self-contained; it is launched by a worker, never imported by
 * the service.
 */
import fs from "node:fs";
import path from "node:path";
import { spawn } from "node:child_process";
import { acquireAnySeat } from "./seats.js";
import { readProcStat } from "./process.js";
import { ApiClient, ApiError, NetworkError } from "./http-client.js";
import type { TranscodeResult } from "./types.js";

interface GuardEnv {
  serviceUrl: string;
  scope: string;
  capacity: number;
  attemptId: string;
  leaseToken: string;
  jobDir: string;
  attemptNo: number;
  workerId: string;
  source: string;
  profile: string;
  clipId: string;
  simulation: { mode?: string; durationMs?: number; hangOnAttempts?: number[] };
  fixtureSrc: string;
  fixtureJournal: string | undefined;
  killGraceMs: number;
}

function readEnv(): GuardEnv {
  const e = process.env;
  const need = (name: string): string => {
    const value = e[name];
    if (value === undefined || value === "") throw new Error(`missing env ${name}`);
    return value;
  };
  return {
    serviceUrl: need("TQ_SERVICE_URL"),
    scope: need("TQ_CHANNEL_SCOPE"),
    capacity: Number(need("TQ_CHANNELS")),
    attemptId: need("TQ_ATTEMPT_ID"),
    leaseToken: need("TQ_LEASE_TOKEN"),
    jobDir: need("TQ_JOB_DIR"),
    attemptNo: Number(e.TQ_ATTEMPT_NO ?? "1"),
    workerId: need("TQ_WORKER_ID"),
    source: need("TQ_SOURCE"),
    profile: e.TQ_PROFILE ?? "h264-720p",
    clipId: e.TQ_CLIP_ID ?? need("TQ_ATTEMPT_ID"),
    simulation: {
      mode: e.TQ_SIM_MODE ?? "normal",
      durationMs: Number(e.TQ_SIM_DURATION_MS ?? "300"),
      hangOnAttempts: e.TQ_SIM_HANG_ON ? (JSON.parse(e.TQ_SIM_HANG_ON) as number[]) : [],
    },
    fixtureSrc: need("TQ_FIXTURE_SRC"),
    fixtureJournal: e.TQ_FIXTURE_JOURNAL,
    killGraceMs: Number(e.TQ_FIXTURE_KILL_GRACE_MS ?? "300"),
  };
}

function writeAtomic(file: string, body: unknown): void {
  const tmp = `${file}.${process.pid}.tmp`;
  fs.mkdirSync(path.dirname(file), { recursive: true });
  fs.writeFileSync(tmp, JSON.stringify(body, null, 2));
  fs.renameSync(tmp, file);
}

function logTo(dir: string, event: string, extra: Record<string, unknown> = {}): void {
  const line = JSON.stringify({ at: new Date().toISOString(), pid: process.pid, event, ...extra });
  try {
    fs.appendFileSync(path.join(dir, "guard.log"), line + "\n");
  } catch {
    /* never let logging take down a guard */
  }
}

async function main(): Promise<void> {
  const env = readEnv();
  const workDir = path.join(env.jobDir, env.attemptId);
  fs.mkdirSync(workDir, { recursive: true });
  const outcomePath = path.join(workDir, "outcome.json");
  const client = new ApiClient(env.serviceUrl, 4000);

  const stat = readProcStat(process.pid);
  if (!stat) throw new Error("cannot read own /proc stat");
  const self = { pid: process.pid, pgid: stat.pgid, pidStart: stat.startTime };

  // From here on, an abrupt death of this process group must leave an outcome.
  writeAtomic(path.join(workDir, "guard.json"), { ...self, attemptId: env.attemptId, attemptNo: env.attemptNo });
  logTo(workDir, "guard.started", self);

  // 1. Become reclaimable before touching a channel. If the lease is already
  //    invalid (worker died and the queue took the task back) we exit without
  //    ever consuming a slot. A service restart is not a lease failure: retry
  //    until the service is reachable again or the lease is definitively gone.
  const register = async (): Promise<"ok" | "lease_invalid"> => {
    const deadline = Date.now() + 60_000;
    for (;;) {
      try {
        await client.started(env.attemptId, env.leaseToken, self);
        return "ok";
      } catch (err) {
        if (err instanceof ApiError && (err.status === 404 || err.status === 409)) {
          logTo(workDir, "guard.lease_invalid_before_seat", { code: err.code });
          return "lease_invalid";
        }
        if (err instanceof NetworkError && Date.now() < deadline) {
          logTo(workDir, "guard.waiting_for_service", { error: err.message });
          await new Promise((r) => setTimeout(r, 100));
          continue;
        }
        throw err;
      }
    }
  };
  if ((await register()) === "lease_invalid") process.exit(3);

  // 2. Take a channel slot atomically. Capacity is enforced by the kernel, not
  //    by a counter, so no combination of races can exceed the configured cap.
  let aborted = false;
  let seat: { seat: number; server: import("node:net").Server } | null = null;
  const leaseWatch = setInterval(() => {
    void (async () => {
      try {
        const status = await client.lease(env.attemptId, env.leaseToken);
        if (!status.valid) {
          aborted = true;
          logTo(workDir, "guard.lease_lost", { status });
        }
      } catch {
        /* service unreachable: keep waiting; a restart may still find us valid */
      }
    })();
  }, 200);
  leaseWatch.unref();

  try {
    while (!aborted && !seat) {
      seat = await acquireAnySeat(env.scope, env.capacity, {
        pollMs: 40,
        shouldAbort: () => aborted,
      });
      if (!seat) await new Promise((r) => setTimeout(r, 40));
    }
  } finally {
    clearInterval(leaseWatch);
  }
  if (!seat || aborted) {
    logTo(workDir, "guard.aborted_before_seat");
    writeAtomic(outcomePath, { status: "aborted", reason: "lease lost before channel acquired" });
    process.exit(3);
  }
  const { seat: seatNo, server } = seat;
  server.unref();
  logTo(workDir, "guard.seat_acquired", { seat: seatNo });

  // 3. Announce the real occupancy. The DB now records which process holds which slot.
  //    A service restart here is transient: keep retrying (up to the lease
  //    horizon) while our lease is still live rather than reporting a failure
  //    for work that is actually healthy.
  let registration: "ok" | "lease_invalid" = "lease_invalid";
  const seatDeadline = Date.now() + 60_000;
  for (;;) {
    try {
      await client.started(env.attemptId, env.leaseToken, self, {
        seat: seatNo,
        scope: env.scope,
        pid: process.pid,
        pidStart: self.pidStart,
      });
      registration = "ok";
      break;
    } catch (err) {
      if (err instanceof ApiError && (err.status === 404 || err.status === 409)) {
        registration = "lease_invalid";
        break;
      }
      if (err instanceof NetworkError && Date.now() < seatDeadline) {
        logTo(workDir, "guard.waiting_for_service_after_seat", { error: err.message });
        await new Promise((r) => setTimeout(r, 100));
        continue;
      }
      logTo(workDir, "guard.seat_registration_failed", { error: String(err) });
      break;
    }
  }
  if (registration !== "ok") {
    writeAtomic(outcomePath, { status: "aborted", reason: "seat registration rejected" });
    process.exit(3);
  }

  // 4. Host the transcode fixture in this process group so a group kill frees
  //    the slot and the fixture together.
  const fixtureEnv: NodeJS.ProcessEnv = {
    ...process.env,
    TQ_MODE: env.simulation.mode ?? "normal",
    TQ_DURATION_MS: String(env.simulation.durationMs ?? 300),
    TQ_HANG_ON_ATTEMPTS: JSON.stringify(env.simulation.hangOnAttempts ?? []),
    TQ_ATTEMPT_ID: env.attemptId,
    TQ_ATTEMPT_NO: String(env.attemptNo),
    TQ_WORKER_ID: env.workerId,
    TQ_CLIP_ID: env.clipId,
    TQ_SOURCE: env.source,
    TQ_PROFILE: env.profile,
    TQ_SEAT: String(seatNo),
    TQ_SCOPE: env.scope,
    TQ_WORK_DIR: workDir,
    TQ_FIXTURE_JOURNAL: env.fixtureJournal,
  };
  delete fixtureEnv.TQ_LEASE_TOKEN;

  const fixture = spawn(process.execPath, ["--disable-warning=ExperimentalWarning", "--import", "tsx", env.fixtureSrc], {
    env: fixtureEnv,
    stdio: ["ignore", "pipe", "pipe"],
  });
  let fixtureLog = "";
  const capture = (chunk: Buffer) => {
    fixtureLog += chunk.toString("utf8");
    if (fixtureLog.length > 64_000) fixtureLog = fixtureLog.slice(-32_000);
  };
  fixture.stdout?.on("data", capture);
  fixture.stderr?.on("data", capture);
  logTo(workDir, "fixture.spawned", { pid: fixture.pid, seat: seatNo });

  // Durably register the fixture's own process identity. This is what lets the
  // queue reclaim a hung transcode when THIS guard is killed alone: the guard's
  // group leadership is gone, but the fixture's (pid, kernel start time) is in
  // the database and can be verified and signalled directly. A service
  // restart is transient; a definitive 404/409 means the lease is over and the
  // task was taken back, so the fixture must not keep running.
  const fixtureStat = fixture.pid ? readProcStat(fixture.pid) : null;
  if (fixtureStat) {
    let fixtureReg: "ok" | "lease_invalid" | "error" = "error";
    const fixtureDeadline = Date.now() + 60_000;
    for (;;) {
      try {
        await client.started(
          env.attemptId,
          env.leaseToken,
          self,
          undefined,
          { pid: fixtureStat.pid, pidStart: fixtureStat.startTime },
        );
        fixtureReg = "ok";
        break;
      } catch (err) {
        if (err instanceof ApiError && (err.status === 404 || err.status === 409)) {
          fixtureReg = "lease_invalid";
          break;
        }
        if (err instanceof NetworkError && Date.now() < fixtureDeadline) {
          logTo(workDir, "guard.waiting_to_register_fixture", { error: err.message });
          await new Promise((r) => setTimeout(r, 100));
          continue;
        }
        logTo(workDir, "guard.fixture_registration_failed", { error: String(err) });
        break;
      }
    }
    if (fixtureReg === "lease_invalid") {
      logTo(workDir, "guard.lease_invalid_after_spawn");
      try {
        process.kill(fixtureStat.pid, "SIGKILL");
      } catch {
        /* already gone */
      }
      writeAtomic(outcomePath, { status: "aborted", reason: "lease lost after fixture spawn" });
      process.exit(3);
    }
  }

  let terminating = false;
  const stop = (signal: NodeJS.Signals) => {
    if (terminating) return;
    terminating = true;
    logTo(workDir, "guard.terminating", { signal });
    if (fixture.pid) {
      try {
        process.kill(fixture.pid, signal);
      } catch {
        /* already gone */
      }
    }
    setTimeout(() => {
      if (fixture.pid) {
        try {
          process.kill(fixture.pid, "SIGKILL");
        } catch {
          /* already gone */
        }
      }
    }, env.killGraceMs).unref();
  };
  // Graceful worker shutdown asks the guard to stop; the lease watcher does the
  // same when the queue has already taken the task back.
  process.on("SIGTERM", () => stop("SIGTERM"));
  process.on("SIGINT", () => stop("SIGINT"));
  const abortWatch = setInterval(() => {
    if (aborted && !terminating) {
      logTo(workDir, "guard.aborting_hung_fixture", { seat: seatNo });
      stop("SIGKILL");
    }
  }, 100);
  abortWatch.unref();
  void client;

  const exit = await new Promise<{ code: number | null; signal: NodeJS.Signals | null }>((resolve) => {
    fixture.once("exit", (code, signal) => resolve({ code, signal }));
    fixture.once("error", (err) => {
      capture(Buffer.from(String(err)));
      resolve({ code: 127, signal: null });
    });
  });
  clearInterval(abortWatch);
  logTo(workDir, "fixture.exited", { ...exit, seat: seatNo });

  if (exit.code === 0) {
    let result: TranscodeResult | null = null;
    try {
      result = JSON.parse(fs.readFileSync(path.join(workDir, "result.json"), "utf8")) as TranscodeResult;
    } catch {
      /* fall through to failure outcome */
    }
    if (result) {
      writeAtomic(outcomePath, { status: "completed", result, seat: seatNo, guardPid: process.pid });
      logTo(workDir, "guard.completed", { seat: seatNo });
      process.exit(0);
    }
    writeAtomic(outcomePath, { status: "failed", error: "fixture produced no result.json" });
    process.exit(2);
  }

  const error = fixtureLog.trim().split("\n").slice(-8).join("\n") || `fixture exited with ${exit.code ?? exit.signal}`;
  writeAtomic(outcomePath, {
    status: terminating ? "terminated" : "failed",
    error,
    exitCode: exit.code,
    signal: exit.signal,
    seat: seatNo,
  });
  logTo(workDir, "guard.ending", { exitCode: exit.code, signal: exit.signal });
  process.exit(exit.code ?? (exit.signal ? 143 : 1));
}

main().catch((err) => {
  const dir = process.env.TQ_JOB_DIR;
  const attemptId = process.env.TQ_ATTEMPT_ID;
  if (dir && attemptId) {
    try {
      fs.mkdirSync(path.join(dir, attemptId), { recursive: true });
      writeAtomic(path.join(dir, attemptId, "outcome.json"), {
        status: "failed",
        error: `guard crashed: ${(err as Error).stack ?? String(err)}`,
      });
      logTo(path.join(dir, attemptId), "guard.crashed", { error: String(err) });
    } catch {
      /* nothing else to do */
    }
  }
  process.exit(1);
});
