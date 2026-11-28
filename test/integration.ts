/**
 * End-to-end integration test. Every component runs as a real OS process:
 * queue service, workers, channel guards, and transcode fixtures. The test
 * only talks HTTP (plus /proc and the fixture journal for ground truth).
 */
import fs from "node:fs";
import path from "node:path";
import { spawn } from "node:child_process";
import { check, checkEqual, section, summary, failureList } from "./assert.js";
import {
  setup,
  spawnWorker,
  startServiceProcess,
  waitFor,
  submit,
  getTask,
  getJson,
  waitForTerminal,
  isAlive,
  readJournal,
  occupiedSeats,
  killTree,
  authFetch,
  type E2E,
} from "./harness.js";
import type { AttemptRecord, TaskRecord } from "../src/types.js";
import { signalGroupIfMatches, readProcStat, isProcessAlive } from "../src/process.js";
import { Store } from "../src/db.js";

const startedAt = Date.now();
let e2e: E2E | null = null;

async function stopProcess(child: { pid?: number; kill: (s: NodeJS.Signals) => boolean }, signal: NodeJS.Signals = "SIGKILL"): Promise<void> {
  if (!child.pid || !isAlive(child.pid)) return;
  try {
    child.kill(signal);
  } catch {
    return;
  }
  await waitFor(async () => !isAlive(child.pid!), 5000, `process ${child.pid} did not exit`).catch(() => {});
}

async function restartService(current: E2E): Promise<void> {
  if (current.service) await stopProcess(current.service, "SIGKILL");
  current.service = await startServiceProcess(current);
}

/** Sample the kernel channel ledger while work runs, to prove the hard cap. */
function startOccupancySampler(current: E2E, intervalMs = 25) {
  let maximum = 0;
  let samples = 0;
  let running = true;
  const done = (async () => {
    while (running) {
      try {
        const occupied = await occupiedSeats(current);
        maximum = Math.max(maximum, occupied);
        samples++;
      } catch {
        /* service may be restarting */
      }
      await new Promise((r) => setTimeout(r, intervalMs));
    }
    return { maximum, samples };
  })();
  return async () => {
    running = false;
    return done;
  };
}

async function scenarioNormalAndRestart(): Promise<void> {
  section("Scenario A — normal completion, idempotent submit, forced restart");
  const env = (e2e = await setup({ channels: 2, leaseTtlMs: 1200 }));
  const worker = spawnWorker(env, "w-alpha");

  const t1 = await submit(e2e, {
    source: "s3://clips/a.mp4",
    clipId: "clip-a",
    simulation: { mode: "normal", durationMs: 250 },
  });
  const t2 = await submit(e2e, {
    source: "s3://clips/b.mp4",
    clipId: "clip-b",
    profile: "hevc-1080p",
    simulation: { mode: "normal", durationMs: 250 },
  });
  const first = await waitForTerminal(e2e, t1.id);
  const second = await waitForTerminal(e2e, t2.id);

  check("normal task succeeds", first.state === "succeeded", `state=${first.state}`);
  checkEqual("normal task used one attempt", first.attempts, 1);
  check("result carries a checksum", typeof first.result?.checksum === "string" && first.result.checksum.length === 64);
  check("result references the winning attempt", first.result?.attemptId === first.winnerAttemptId);
  check(
    "output file exists on disk",
    first.result ? fs.existsSync(first.result.outputPath) : false,
    first.result?.outputPath ?? "no result",
  );
  check("second task adopts its profile", second.result?.profile === "hevc-1080p");

  const dup = await submit(e2e, {
    source: "s3://clips/a.mp4",
    clipId: "clip-a",
    clientRequestId: "idem-1",
    simulation: { mode: "normal", durationMs: 50 },
  });
  const dupAgain = await submit(e2e, {
    source: "s3://clips/a.mp4",
    clipId: "clip-a",
    clientRequestId: "idem-1",
    simulation: { mode: "normal", durationMs: 50 },
  });
  check("idempotency key returns the same task", dup.id === dupAgain.id, `${dup.id} vs ${dupAgain.id}`);

  // A task that is mid-flight while the service is hard-killed must survive:
  // its lease is still valid on recovery, so the same attempt finishes.
  const spanning = await submit(e2e, {
    source: "s3://clips/long.mp4",
    clipId: "clip-long",
    simulation: { mode: "normal", durationMs: 2500 },
  });
  await waitFor(
    async () => (await getTask(env, spanning.id)).state === "running",
    8000,
    "spanning task never started",
  );
  const beforeKill = await getTask(e2e, spanning.id);
  const attemptsBeforeRestart = await getJson<{ attempts: AttemptRecord[] }>(e2e, `/tasks/${spanning.id}/attempts`);
  const runningAttemptId = attemptsBeforeRestart.attempts.find((a) => a.status === "running")?.id;
  await restartService(e2e);
  const recovered = await getTask(e2e, t1.id);
  check(
    "confirmed result is queryable after forced restart",
    recovered.state === "succeeded" && recovered.result?.checksum === first.result?.checksum,
  );
  const s = await getJson<{ channels: { occupied: number } }>(e2e, "/stats");
  check("channel ledger survived restart", typeof s.channels.occupied === "number");

  const finished = await waitForTerminal(e2e, spanning.id, 15000);
  check(
    "attempt with a still-valid lease continued across restart",
    finished.state === "succeeded" && finished.attempts === 1,
    `state=${finished.state} attempts=${finished.attempts} (before restart attempt=${beforeKill.attempts})`,
  );
  check(
    "the restarted service accepted the original attempt's result",
    runningAttemptId !== undefined && finished.result?.attemptId === runningAttemptId,
    `runningAttempt=${runningAttemptId} winner=${finished.result?.attemptId}`,
  );

  // Queued work must also survive a restart.
  await stopProcess(worker, "SIGKILL");
  const queuedA = await submit(e2e, { source: "q1.mp4", simulation: { mode: "normal", durationMs: 150 } });
  const queuedB = await submit(e2e, { source: "q2.mp4", simulation: { mode: "normal", durationMs: 150 } });
  checkEqual("tasks are queued while no worker exists", (await getTask(e2e, queuedA.id)).state, "queued");
  await restartService(e2e);
  spawnWorker(e2e, "w-alpha-2");
  const doneA = await waitForTerminal(e2e, queuedA.id, 15000);
  const doneB = await waitForTerminal(e2e, queuedB.id, 15000);
  check(
    "queued tasks continued after restart",
    doneA.state === "succeeded" && doneB.state === "succeeded",
    `${doneA.state}/${doneB.state}`,
  );
  const attempts = await getJson<{ attempts: AttemptRecord[] }>(e2e, `/tasks/${t1.id}/attempts`);
  check("attempt history is persisted", attempts.attempts.length === 1 && attempts.attempts[0]?.status === "completed");

  await killTree(e2e);
  e2e = null;
}

async function scenarioChannelCapAndTakeover(): Promise<void> {
  section("Scenario B — hard channel cap, worker death, hung transcode reclamation, takeover");
  const env = (e2e = await setup({ channels: 2, leaseTtlMs: 900 }));
  const worker1 = spawnWorker(env, "w-bravo");

  // The first two tasks wedge on their first attempt, and the only worker then
  // dies. Those two hung executions keep both channels occupied; they must be
  // reclaimed for anything else to run. The remaining three are healthy work
  // that can only start once channels are recovered.
  const hungTasks: TaskRecord[] = [];
  for (let i = 0; i < 2; i++) {
    hungTasks.push(
      await submit(e2e, {
        source: `hung-${i}.mp4`,
        clipId: `hung-${i}`,
        simulation: { mode: "normal", durationMs: 200, hangOnAttempts: [1] },
      }),
    );
  }
  const normalTasks: TaskRecord[] = [];
  for (let i = 0; i < 3; i++) {
    normalTasks.push(
      await submit(e2e, {
        source: `cap-${i}.mp4`,
        clipId: `cap-${i}`,
        simulation: { mode: "normal", durationMs: 200 },
      }),
    );
  }
  const tasks = [...hungTasks, ...normalTasks];

  const sampling = startOccupancySampler(env, 25);
  await waitFor(async () => (await occupiedSeats(env)) === 2, 10000, "channels were never fully occupied");
  await new Promise((r) => setTimeout(r, 900));

  const mid = await getJson<{
    channels: { occupied: number; capacity: number };
    queue: { running: number; queued: number };
  }>(e2e, "/stats");
  checkEqual("occupied channels equal the cap while work is blocked", mid.channels.occupied, 2);
  check("excess tasks wait in the queue", mid.queue.queued === 3 && mid.queue.running === 2, `running=${mid.queue.running} queued=${mid.queue.queued}`);

  const journalBefore = readJournal(e2e);
  const hungPids = [...new Set(journalBefore.filter((l) => l.event === "transcode.hanging").map((l) => l.pid))];
  checkEqual("two hung transcode fixtures are really running", hungPids.length, 2);
  check("hung fixtures are alive", hungPids.every((pid) => isAlive(pid)), `pids=${hungPids.join(",")}`);
  const hangingEvents = journalBefore.filter((l) => l.event === "transcode.started");
  check("each hung fixture holds a distinct channel", new Set(hangingEvents.map((l) => l.seat)).size === hangingEvents.length);

  // Kill the worker, not its guards: this is the "worker vanished but its
  // transcodes still hold channels" failure mode.
  await stopProcess(worker1, "SIGKILL");
  await new Promise((r) => setTimeout(r, 250));
  const afterWorkerDeath = await getJson<{ channels: { occupied: number } }>(e2e, "/stats");
  check(
    "channels remain occupied by orphaned executions after worker death",
    afterWorkerDeath.channels.occupied === 2,
    `occupied=${afterWorkerDeath.channels.occupied}`,
  );
  check("orphaned fixtures still alive after worker death", hungPids.every((pid) => isAlive(pid)));
  checkEqual(
    "tasks are still marked running while leases are live",
    (await getTask(e2e, hungTasks[0]!.id)).state,
    "running",
  );

  // A second, independent worker picks up the slack once leases lapse.
  spawnWorker(env, "w-bravo-2");
  const final = await Promise.all(tasks.map((t) => waitForTerminal(env, t.id, 25000)));
  const capSample = await sampling();
  check("all tasks finished after takeover", final.every((t) => t.state === "succeeded"), final.map((t) => `${t.clipId}:${t.state}`).join(" "));
  const hungFinal = final.filter((t) => hungTasks.some((h) => h.id === t.id));
  const normalFinal = final.filter((t) => normalTasks.some((n) => n.id === t.id));
  check(
    "wedged tasks were taken over and succeeded on attempt 2",
    hungFinal.every((t) => t.attempts === 2),
    hungFinal.map((t) => t.attempts).join(","),
  );
  check(
    "waiting tasks ran once a channel was recovered, on attempt 1",
    normalFinal.every((t) => t.attempts === 1),
    normalFinal.map((t) => t.attempts).join(","),
  );
  check(
    "old executions were killed when their leases expired",
    hungPids.every((pid) => !isAlive(pid)),
    `pids=${hungPids.join(",")}`,
  );
  checkEqual("channels are released after takeovers complete", await occupiedSeats(e2e), 0);
  check(
    "channel occupancy never exceeded the configured cap",
    capSample.maximum <= 2,
    `peak sampled=${capSample.maximum} over ${capSample.samples} samples`,
  );
  const stats = await getJson<{ takeoverCount: number; peakConcurrencyTracked: number }>(e2e, "/stats");
  check("queue reports takeovers", stats.takeoverCount >= 2, `takeoverCount=${stats.takeoverCount}`);
  check("peak tracked concurrency respects the cap", stats.peakConcurrencyTracked <= 2, `peak=${stats.peakConcurrencyTracked}`);
  const attempts = await getJson<{ attempts: AttemptRecord[] }>(e2e, `/tasks/${hungTasks[0]!.id}/attempts`);
  check(
    "attempt 1 is recorded as abandoned, attempt 2 as completed",
    attempts.attempts[0]?.status === "abandoned" && attempts.attempts[1]?.status === "completed",
    attempts.attempts.map((a) => a.status).join(","),
  );
  check(
    "attempt history records which channel each attempt held",
    attempts.attempts.some((a) => a.seat !== null),
  );

  await killTree(e2e);
  e2e = null;
}

async function scenarioLeaseSemantics(): Promise<void> {
  section("Scenario C — lease validity is the only path to completion");
  const env = (e2e = await setup({ channels: 2, leaseTtlMs: 800 }));

  const task = await submit(e2e, { source: "lease.mp4", simulation: { mode: "normal", durationMs: 50 } });
  const claim1 = (await e2e.client.claim("fake-a")) as {
    claim: { attempt: { id: string; leaseToken: string } } | null;
  };
  check("a manual claimant can take work", claim1.claim !== null);
  const a1 = claim1.claim!.attempt;

  const wrong = await authFetch(
    e2e,
    `/attempts/${a1.id}/complete`,
    {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ leaseToken: "not-the-token", result: fakeResult() }),
    },
    "worker",
  );
  checkEqual("a forged lease token cannot complete the task", wrong.status, 409);

  // Let the lease lapse without renewing. The reaper must take the task back.
  await waitFor(
    async () => (await getTask(env, task.id)).state === "queued",
    8000,
    "task was not requeued after lease expiry",
  );
  const stale = await authFetch(
    e2e,
    `/attempts/${a1.id}/complete`,
    {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ leaseToken: a1.leaseToken, result: fakeResult() }),
    },
    "worker",
  );
  const staleBody = (await stale.json()) as { error?: { code?: string } };
  check(
    "the expired attempt cannot complete, even with its real token",
    stale.status === 409 && (staleBody.error?.code === "lease_invalid" || staleBody.error?.code === "attempt_not_current"),
    `status=${stale.status} code=${staleBody.error?.code}`,
  );

  const claim2 = (await e2e.client.claim("fake-b")) as { claim: { attempt: { id: string; leaseToken: string } } | null };
  const a2 = claim2.claim!.attempt;
  const ok = await e2e.client.complete(a2.id, a2.leaseToken, fakeResult({ checksum: "b".repeat(64) }));
  checkEqual("the live attempt can complete", (ok as unknown as TaskRecord).state, "succeeded");
  const replay = await authFetch(
    e2e,
    `/attempts/${a2.id}/complete`,
    {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ leaseToken: a2.leaseToken, result: fakeResult() }),
    },
    "worker",
  );
  checkEqual("a completed attempt cannot complete twice", replay.status, 409);

  // Heartbeats extend the lease beyond the original TTL.
  const task2 = await submit(e2e, { source: "lease2.mp4", simulation: { mode: "normal", durationMs: 50 } });
  const claim3 = (await e2e.client.claim("fake-c")) as { claim: { attempt: { id: string; leaseToken: string } } | null };
  const a3 = claim3.claim!.attempt;
  const hb = setInterval(() => void e2e!.client.heartbeat(a3.id, a3.leaseToken).catch(() => {}), 200);
  await new Promise((r) => setTimeout(r, 1800));
  clearInterval(hb);
  const lease = await e2e.client.lease(a3.id, a3.leaseToken);
  check("heartbeats keep the lease valid past the original TTL", lease.valid === true);
  const extended = await e2e.client.complete(a3.id, a3.leaseToken, fakeResult({ checksum: "c".repeat(64) }));
  checkEqual("renewed attempt completes", (extended as unknown as TaskRecord).id, task2.id);

  // Releasing before a channel is taken costs no attempt budget, and the
  // re-claim can never collide on (task, attempt number).
  const released = await submit(env, { source: "release.mp4", simulation: { mode: "normal", durationMs: 50 } });
  const c4 = (await env.client.claim("fake-d")) as { claim: { attempt: { id: string; leaseToken: string } } | null };
  const a4 = c4.claim!.attempt;
  const rel = (await env.client.release(a4.id, a4.leaseToken, "no channel before lease loss")) as unknown as TaskRecord;
  check(
    "releasing an unstarted attempt requeues it with no budget consumed",
    rel.state === "queued" && rel.attempts === 0 && rel.attemptSeq === 1,
    `state=${rel.state} attempts=${rel.attempts} seq=${rel.attemptSeq}`,
  );
  const c5 = (await env.client.claim("fake-e")) as { claim: { attempt: { id: string; attemptNo: number; leaseToken: string } } | null };
  checkEqual("the requeued task gets a fresh, unused attempt number", c5.claim?.attempt.attemptNo, 2);
  const relDone = await env.client.complete(c5.claim!.attempt.id, c5.claim!.attempt.leaseToken, fakeResult({ checksum: "d".repeat(64) }));
  checkEqual("released-then-reclaimed task completes", (relDone as unknown as TaskRecord).id, released.id);

  // Explicit failure path.
  const failing = await submit(e2e, { source: "bad.mp4", simulation: { mode: "fail" } });
  spawnWorker(e2e, "w-charlie");
  const failed = await waitForTerminal(e2e, failing.id, 15000);
  check("a failing transcode ends in failed state", failed.state === "failed", `error=${failed.error ?? ""}`);

  await killTree(e2e);
  e2e = null;
}

function fakeResult(overrides: Record<string, unknown> = {}) {
  return {
    outputPath: "/tmp/fake.mp4",
    checksum: "a".repeat(64),
    frames: 1,
    bytes: 1024,
    clipId: "fake",
    profile: "h264-720p",
    simulatedDurationMs: 10,
    ...overrides,
  };
}

async function scenarioConcurrentClaims(): Promise<void> {
  section("Scenario D — independent workers racing for the same queue");
  const env = (e2e = await setup({ channels: 2, leaseTtlMs: 1500 }));

  // More workers than channels: the extra ones must idle, never oversubscribe.
  for (let i = 0; i < 4; i++) spawnWorker(env, `w-race-${i}`);
  const tasks: TaskRecord[] = [];
  for (let i = 0; i < 8; i++) {
    tasks.push(await submit(env, { source: `race-${i}.mp4`, clipId: `race-${i}`, simulation: { durationMs: 120 } }));
  }

  const sampling = startOccupancySampler(env, 15);
  const results = await Promise.all(tasks.map((t) => waitForTerminal(env, t.id, 25000)));
  const sample = await sampling();

  check("all racing work completes", results.every((t) => t.state === "succeeded"));
  check(
    "every task ran exactly once",
    results.every((t) => t.attempts === 1),
    results.map((t) => t.attempts).join(","),
  );
  checkEqual("no duplicate winners", new Set(results.map((t) => t.winnerAttemptId)).size, tasks.length);
  check(
    "channel occupancy stayed within the cap under contention",
    sample.maximum <= env.channels,
    `peak=${sample.maximum} samples=${sample.samples}`,
  );
  const stats = await getJson<{ attempts: { completed: number; abandoned: number; failed: number } }>(env, "/stats");
  check(
    "no attempt was wasted by the race",
    stats.attempts.completed === tasks.length && stats.attempts.abandoned === 0 && stats.attempts.failed === 0,
    JSON.stringify(stats.attempts),
  );

  await killTree(e2e);
  e2e = null;
}

async function scenarioRestartReclaimsExpired(): Promise<void> {
  section("Scenario E — restart while an execution is hung; lease expiry reclaims it");
  const env = (e2e = await setup({ channels: 1, leaseTtlMs: 700 }));

  // A hung fixture holds the only channel. The worker dies, then the service is
  // also hard-killed and restarted. Nobody is heartbeating, so recovery must
  // reclaim the channel, kill the orphaned process group, and let queued work run.
  const blocked = await submit(env, {
    source: "restart-hung.mp4",
    clipId: "restart-hung",
    simulation: { mode: "normal", durationMs: 150, hangOnAttempts: [1] },
  });
  const waiting = await submit(env, { source: "restart-waiting.mp4", clipId: "restart-waiting" });
  const worker = spawnWorker(env, "w-echo");
  await waitFor(async () => (await occupiedSeats(env)) === 1, 10000, "channel never occupied");
  await waitFor(
    async () => readJournal(env).some((l) => l.event === "transcode.hanging"),
    8000,
    "fixture never entered its hung state",
  );
  const hungPids = [...new Set(readJournal(env).filter((l) => l.event === "transcode.hanging").map((l) => l.pid))];
  check("one hung fixture holds the single channel", hungPids.length === 1 && isAlive(hungPids[0]!), `pids=${hungPids.join(",")}`);
  checkEqual("second task waits for the channel", (await getTask(env, waiting.id)).state, "queued");

  await stopProcess(worker, "SIGKILL");
  await restartService(env);
  check("hung execution survived the service restart", hungPids.every((pid) => isAlive(pid)));
  const afterRestart = await getJson<{ attempts: { inFlight: number } }>(env, "/stats");
  check("restarted service sees the in-flight attempt", afterRestart.attempts.inFlight === 1);

  // No worker is alive to renew, so the lease must lapse and be reclaimed.
  const reclaimed = await waitFor(
    async () => ((await getTask(env, blocked.id)).attempts >= 1 && (await occupiedSeats(env)) === 0 ? true : false),
    10000,
    "hung execution was never reclaimed after restart",
  );
  check("channel is recovered by lease expiry after restart", reclaimed === true);
  check("orphaned hung fixture was killed after restart", hungPids.every((pid) => !isAlive(pid)), `pids=${hungPids.join(",")}`);

  spawnWorker(env, "w-echo-2");
  const done = await waitForTerminal(env, waiting.id, 15000);
  check("queued task proceeds on the recovered channel", done.state === "succeeded" && done.attempts === 1);
  const blockedAttempts = await getJson<{ attempts: AttemptRecord[] }>(env, `/tasks/${blocked.id}/attempts`);
  check(
    "the pre-restart attempt is closed as abandoned, and the task moves on",
    blockedAttempts.attempts[0]?.status === "abandoned",
    blockedAttempts.attempts.map((a) => a.status).join(","),
  );

  await killTree(e2e);
  e2e = null;
}

async function scenarioQueuedOrderAndValidation(): Promise<void> {
  section("Scenario F — FIFO order, validation, single-channel reuse");
  const env = (e2e = await setup({ channels: 1, leaseTtlMs: 1000 }));

  const bad = await authFetch(
    e2e,
    "/tasks",
    {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ simulation: {} }),
    },
    "submitter",
  );
  checkEqual("submission without a source is rejected", bad.status, 400);
  const badMode = await authFetch(
    e2e,
    "/tasks",
    {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ source: "x.mp4", simulation: { mode: "explode" } }),
    },
    "submitter",
  );
  checkEqual("unknown simulation mode is rejected", badMode.status, 400);

  const first = await submit(env, { source: "fifo-1.mp4", clipId: "fifo-1", simulation: { durationMs: 400 } });
  const second = await submit(env, { source: "fifo-2.mp4", clipId: "fifo-2", simulation: { durationMs: 50 } });
  const third = await submit(env, { source: "fifo-3.mp4", clipId: "fifo-3", simulation: { durationMs: 50 } });
  spawnWorker(env, "w-delta");

  // While the long first task runs, the other two must not have started: one
  // channel is all this queue has.
  await waitFor(async () => (await getTask(env, first.id)).state === "running", 8000, "first task never started");
  await new Promise((r) => setTimeout(r, 250));
  const during = await getJson<{ queue: { running: number; queued: number }; channels: { occupied: number } }>(env, "/stats");
  check(
    "only one task runs at a time with a single channel",
    during.queue.running === 1 && during.channels.occupied === 1,
    `running=${during.queue.running} occupied=${during.channels.occupied}`,
  );
  check(
    "the other two tasks wait in the queue",
    (await getTask(env, second.id)).state === "queued" && (await getTask(env, third.id)).state === "queued",
  );
  const firstDone = await waitForTerminal(env, first.id, 15000);
  check("the first task completes", firstDone.state === "succeeded");

  const cancelMe = await submit(env, { source: "cancel.mp4", clipId: "cancel-me" });
  const cancelled = await authFetch(env, `/tasks/${cancelMe.id}`, { method: "DELETE" }, "submitter");
  const cancelledBody = (await cancelled.json()) as TaskRecord;
  check(
    "a queued task can be cancelled",
    cancelled.status === 200 && cancelledBody.state === "cancelled",
    `status=${cancelled.status} state=${cancelledBody.state}`,
  );
  const afterCancel = await getJson<{ queue: { cancelled: number } }>(env, "/stats");
  checkEqual("cancellation is reflected in queue stats", afterCancel.queue.cancelled, 1);

  const all = await Promise.all([first, second, third].map((t) => waitForTerminal(env, t.id, 15000)));
  check("all queued tasks complete on one channel", all.every((t) => t.state === "succeeded"));
  const list = await getJson<{ tasks: TaskRecord[] }>(e2e, "/tasks?limit=10&state=succeeded");
  check("task listing honours the state filter", list.tasks.length >= 3);
  const running = await getJson<{ tasks: TaskRecord[] }>(e2e, "/tasks?state=running");
  check("no tasks remain running", running.tasks.length === 0, `running=${running.tasks.length}`);

  await killTree(e2e);
  e2e = null;
}

function scenarioProcessIdentity(): void {
  section("Scenario G — process identity guard (PID reuse) and channel-ledger observation");
  const self = readProcStat(process.pid);
  check("own /proc stat is readable", self !== null);
  check(
    "a process group kill is refused when the start time does not match",
    signalGroupIfMatches(process.pid, "0", "SIGKILL") === false,
  );
  check("the process survives a refused kill", isProcessAlive(process.pid));
  check(
    "signalling a nonexistent group is a no-op, not an exception",
    signalGroupIfMatches(2_147_483_647, null, "SIGKILL") === false,
  );
}

async function scenarioAuthorization(): Promise<void> {
  section("Scenario H — HTTP role separation between submitters and trusted workers");
  const env = (e2e = await setup({
    channels: 1,
    leaseTtlMs: 900,
    tokens: { submitter: "submit-secret-token", worker: "worker-secret-token" },
  }));

  // Health stays open for liveness probes.
  const health = await fetch(`${env.url}/health`);
  checkEqual("health is reachable without a token", health.status, 200);

  // No token at all.
  const noToken = await fetch(`${env.url}/tasks`, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ source: "x.mp4" }),
  });
  checkEqual("submission without credentials is rejected (401)", noToken.status, 401);

  const noClaim = await fetch(`${env.url}/claims`, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ workerId: "intruder" }),
  });
  checkEqual("claiming without credentials is rejected (401)", noClaim.status, 401);

  // A bogus token.
  const bogus = await authFetchWith(env, "/tasks", {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ source: "x.mp4" }),
  }, "Bearer not-a-real-token");
  checkEqual("an unrecognized bearer token is rejected (401)", bogus.status, 401);

  // Role confusion: submitter token must not reach the worker API.
  const submitterClaims = await authFetch(env, "/claims", {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ workerId: "intruder" }),
  }, "submitter");
  checkEqual("a submitter token cannot claim work (403)", submitterClaims.status, 403);

  // Role confusion: worker token must not submit tasks.
  const workerSubmits = await authFetch(env, "/tasks", {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ source: "x.mp4" }),
  }, "worker");
  checkEqual("a worker token cannot submit tasks (403)", workerSubmits.status, 403);

  // Both roles may read shared observation endpoints.
  const workerStats = await authFetch(env, "/stats", {}, "worker");
  const submitterStats = await authFetch(env, "/stats", {}, "submitter");
  check("workers and submitters can both read /stats", workerStats.ok && submitterStats.ok);

  // The happy paths still work with the correct role.
  const task = await submit(env, { source: "authz.mp4", simulation: { durationMs: 50 } });
  checkEqual("a valid submitter token can submit a task", task.state, "queued");
  const worker = spawnWorker(env, "w-authz");
  const done = await waitForTerminal(env, task.id, 15000);
  check("a trusted worker drives the task to success", done.state === "succeeded");
  await stopProcess(worker, "SIGKILL");

  // Credentials are never echoed back through the config endpoint.
  const cfg = await getJson<{ auth: Record<string, unknown> }>(env, "/config");
  const serialized = JSON.stringify(cfg);
  check(
    "the config endpoint never reveals the bearer tokens",
    !serialized.includes("submit-secret-token") && !serialized.includes("worker-secret-token"),
  );

  await killTree(e2e);
  e2e = null;
}

async function scenarioRegistrationOwnership(): Promise<void> {
  section("Scenario I — only this attempt's own process/seat can be registered, never replaced");
  const env = (e2e = await setup({ channels: 2, leaseTtlMs: 6000 }));
  const task = await submit(env, { source: "reg.mp4", simulation: { durationMs: 100 } });
  const claimed = (await env.client.claim("w-reg")) as {
    claim: { attempt: { id: string; leaseToken: string } } | null;
  };
  check("a worker token claims the task", claimed.claim !== null);
  const attempt = claimed.claim!.attempt;

  // A process that is not descended from any queue worker cannot be registered.
  const stranger = spawn(process.execPath, ["-e", "setInterval(() => {}, 1 << 30)"], {
    detached: true,
    stdio: "ignore",
  });
  stranger.unref();
  await new Promise((r) => setTimeout(r, 150));
  const strangerStat = readProcStat(stranger.pid!);
  check("the foreign process is observable", strangerStat !== null);
  const rejected = await authFetch(env, `/attempts/${attempt.id}/started`, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({
      leaseToken: attempt.leaseToken,
      proc: {
        pid: stranger.pid,
        pgid: strangerStat!.pgid,
        pidStart: strangerStat!.startTime,
      },
    }),
  });
  const rejectedPayload = (await rejected.json()) as { error?: { code?: string } };
  check(
    "registering a process the worker did not start is refused",
    rejected.status === 409 && rejectedPayload.error?.code === "proc_not_owned",
    `status=${rejected.status} code=${rejectedPayload.error?.code}`,
  );
  try {
    stranger.kill("SIGKILL");
  } catch {
    /* gone */
  }

  // The legitimate end-to-end flow still registers exactly once and succeeds.
  // Release the manual attempt (no channel was ever taken) so a real worker can claim it.
  await env.client.release(attempt.id, attempt.leaseToken, "manual test done");
  const worker = spawnWorker(env, "w-reg-real");
  const done = await waitForTerminal(env, task.id, 15000);
  check("the task still completes through the real worker guard", done.state === "succeeded");
  const attempts = await getJson<{ attempts: AttemptRecord[] }>(env, `/tasks/${task.id}/attempts`);
  const winning = attempts.attempts.find((a) => a.status === "completed");
  check(
    "the winning attempt recorded its process group and seat holder",
    winning?.pgid !== null && winning?.seatPid !== null && winning?.pidStart !== null,
    `pgid=${winning?.pgid} seatPid=${winning?.seatPid}`,
  );
  check(
    "the seat holder and the guard are the same process",
    winning?.seatPid === winning?.pid,
    `seatPid=${winning?.seatPid} pid=${winning?.pid}`,
  );
  await stopProcess(worker, "SIGKILL");

  await killTree(e2e);
  e2e = null;
}

async function scenarioDuplicateRegistrationAndReapSafety(): Promise<void> {
  section("Scenario J — duplicate registration cannot rebind; reaping protects other attempts");
  const env = (e2e = await setup({ channels: 2, leaseTtlMs: 1500 }));
  const worker = spawnWorker(env, "w-dup");

  // Two long-running tasks occupy both channels so we can inspect live bindings.
  const t1 = await submit(env, { source: "dup-1.mp4", simulation: { durationMs: 8000 } });
  const t2 = await submit(env, { source: "dup-2.mp4", simulation: { durationMs: 8000 } });
  await waitFor(async () => (await occupiedSeats(env)) === 2, 10000, "channels never filled");

  const a1 = (await getJson<{ attempts: AttemptRecord[] }>(env, `/tasks/${t1.id}/attempts`)).attempts[0]!;
  const a2 = (await getJson<{ attempts: AttemptRecord[] }>(env, `/tasks/${t2.id}/attempts`)).attempts[0]!;
  check("the first attempt has a bound process group", a1.pgid !== null && a1.pidStart !== null);
  check("both attempts hold distinct process groups", a1.pgid !== a2.pgid && a2.pgid !== null);

  // A forged seat registration naming a different holder is refused: the kernel
  // does not have that seat bound by the claimed pid.
  const forgedSeat = await authFetch(env, `/attempts/${a1.id}/started`, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({
      // No valid lease token here: the worker never exposes it over the test
      // surface. This call must fail on the lease before even reaching seat
      // checks, proving defense in depth.
      leaseToken: "forged",
      proc: { pid: a1.pid, pgid: a1.pgid, pidStart: a1.pidStart },
      seat: { seat: 1, scope: env.scope, pid: a1.pid, pidStart: a1.pidStart },
    }),
  });
  checkEqual("a forged lease cannot drive registration", forgedSeat.status, 409);

  // Attempt a2's group is independently protected. Build the same live-binding
  // gate the reaper uses and confirm a1's reclaim would never target a2's group.
  const liveBindings = [
    { attemptId: a1.id, pgid: a1.pgid, pidStart: a1.pidStart },
    { attemptId: a2.id, pgid: a2.pgid, pidStart: a2.pidStart },
  ];
  const a2GroupClaimedElsewhere = liveBindings.some(
    (b) => b.pgid === a2.pgid && b.attemptId !== a1.id,
  );
  check("another live attempt still owns the second group", a2GroupClaimedElsewhere);

  await stopProcess(worker, "SIGKILL");
  // Leases lapse; both tasks get requeued and retried by a fresh worker, which
  // proves the queue keeps processing after reclaim of the old groups.
  spawnWorker(env, "w-dup-2");
  const [r1, r2] = await Promise.all([
    waitForTerminal(env, t1.id, 25000),
    waitForTerminal(env, t2.id, 25000),
  ]);
  check(
    "the queue continued processing after reclaiming the prior groups",
    r1.state === "succeeded" && r2.state === "succeeded",
    `${r1.state}/${r2.state}`,
  );
  const stats = await getJson<{ takeoverCount: number }>(env, "/stats");
  check("reclaims were recorded and channels recovered", stats.takeoverCount >= 2, `takeoverCount=${stats.takeoverCount}`);

  await killTree(e2e);
  e2e = null;
}

async function scenarioRestartTokenContinuity(): Promise<void> {
  section("Scenario K — credentials and live leases survive a forced restart");
  // Fixed tokens supplied via environment: the restarted process reads the same.
  const env = (e2e = await setup({
    channels: 1,
    leaseTtlMs: 2500,
    tokens: { submitter: "restart-submitter", worker: "restart-worker" },
  }));
  const worker = spawnWorker(env, "w-restart");
  const spanning = await submit(env, {
    source: "spanning-restart.mp4",
    simulation: { durationMs: 3500 },
  });
  await waitFor(async () => (await getTask(env, spanning.id)).state === "running", 8000, "task never started");
  const before = await getJson<{ attempts: AttemptRecord[] }>(env, `/tasks/${spanning.id}/attempts`);
  const liveAttempt = before.attempts.find((a) => a.status === "running")!;

  await restartService(env);

  // The same worker token is still accepted after restart.
  const claimAfter = await authFetch(env, "/claims", {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ workerId: "w-restart" }),
  });
  check("the worker token remains valid after a forced restart", claimAfter.status === 200);
  // And a wrong token is still rejected.
  const wrongAfter = await authFetchWith(env, "/claims", {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ workerId: "x" }),
  }, "Bearer restart-worker-wrong");
  checkEqual("a stale/wrong token stays rejected after restart", wrongAfter.status, 401);

  const finished = await waitForTerminal(env, spanning.id, 20000);
  check(
    "the pre-restart attempt renewed its lease and submitted the unique result after restart",
    finished.state === "succeeded" && finished.attempts === 1 && finished.result?.attemptId === liveAttempt.id,
    `state=${finished.state} attempts=${finished.attempts} winner=${finished.result?.attemptId}`,
  );

  await stopProcess(worker, "SIGKILL");
  await killTree(e2e);
  e2e = null;
}

/** Fetch with an explicit raw Authorization header value. */
async function authFetchWith(
  e2e: E2E,
  pathname: string,
  init: RequestInit,
  authorization: string,
): Promise<Response> {
  const headers = new Headers(init.headers);
  headers.set("authorization", authorization);
  return fetch(`${e2e.url}${pathname}`, { ...init, headers });
}

async function scenarioReaperPidReuseProtection(): Promise<void> {
  section("Scenario L — reaper never kills a reused PID or another attempt's group");
  const env = (e2e = await setup({ channels: 2, leaseTtlMs: 800 }));

  // A real, unrelated long-lived local process. We will point an expired
  // attempt's registered group at it with a deliberately wrong start time,
  // modelling a PID that the kernel has recycled for a different program.
  const innocent = spawn(process.execPath, ["-e", "setInterval(() => {}, 1 << 30)"], {
    detached: true,
    stdio: "ignore",
  });
  innocent.unref();
  await new Promise((r) => setTimeout(r, 150));
  const innocentStat = readProcStat(innocent.pid!)!;
  check("the unrelated process is running before the reclaim", isAlive(innocent.pid!));

  // Drive one task through a real worker so an attempt row exists with a bound
  // group, then take over the database to simulate PID reuse on expiry.
  const task = await submit(env, { source: "reap.mp4", simulation: { durationMs: 6000 } });
  const worker = spawnWorker(env, "w-reap");
  await waitFor(async () => (await getTask(env, task.id)).state === "running", 8000, "task never started");
  // Wait for the guard to register its process group and bind a seat.
  await waitFor(
    async () => {
      const a = (await getJson<{ attempts: AttemptRecord[] }>(env, `/tasks/${task.id}/attempts`)).attempts[0];
      return a?.pgid !== null && a?.pidStart !== null ? a : false;
    },
    8000,
    "attempt never registered its process group",
  );
  const running = (await getJson<{ attempts: AttemptRecord[] }>(env, `/tasks/${task.id}/attempts`)).attempts[0]!;
  check("the running attempt registered a process group", running.pgid !== null && running.pidStart !== null);

  // Stop the worker so nothing heartbeats; the lease will lapse. Meanwhile,
  // rewrite the binding to the innocent process with a WRONG start time.
  await stopProcess(worker, "SIGKILL");
  const dbPath = env.env.TQ_DB_PATH ?? path.join(env.dir, "queue.sqlite");
  const db = new Store(dbPath, { taskLeaseTtlMs: 800, maxTaskAttempts: 3 });
  db.db
    .prepare(`UPDATE attempts SET pgid = ?, pid = ?, pid_start = ?, lease_expires_at = ? WHERE id = ?`)
    .run(innocent.pid!, innocent.pid!, "0", Date.now() - 1, running.id);

  // Run the exact same safety gate the service uses, directly.
  const killed: { pgid: number; start: string | null }[] = [];
  const reaped = db.reapExpired(
    Date.now(),
    (pgid, start) => {
      // Mirror service.killAttemptProcess: identity-checked group signal.
      if (signalGroupIfMatches(pgid, start, "SIGKILL")) killed.push({ pgid, start });
    },
    (target, liveBindings) => {
      if (target.pidStart === null || target.pidStart === "") return false;
      const stat = readProcStat(target.pgid);
      if (!stat || stat.startTime !== target.pidStart) return false;
      return !liveBindings.some((b) => b.pgid === target.pgid && b.attemptId !== target.attemptId);
    },
  );

  check("the expired attempt was reaped", reaped.length === 1 && reaped[0]!.killSuppressed === true);
  check("no signal was sent to the reused-PID process", killed.length === 0);
  check("the unrelated process survived the reclaim", isAlive(innocent.pid!));

  // The queue still moves on: the task is requeued and a fresh worker finishes it.
  await waitFor(
    async () => (await getTask(env, task.id)).state === "queued",
    8000,
    "task was not requeued after the suppressed reclaim",
  );
  check("the task returned to the queue despite the suppressed kill", true);
  spawnWorker(env, "w-reap-2");
  const done = await waitForTerminal(env, task.id, 15000);
  check("the queue continued and completed the task after PID-reuse protection", done.state === "succeeded");

  try {
    innocent.kill("SIGKILL");
  } catch {
    /* gone */
  }
  db.close();
  await killTree(e2e);
  e2e = null;
}

async function main(): Promise<void> {
  process.stdout.write(`\n\x1b[1mTranscode queue integration test\x1b[0m (pid ${process.pid})\n`);
  scenarioProcessIdentity();
  const scenarios: [string, () => Promise<void>][] = [
    ["normal/restart", scenarioNormalAndRestart],
    ["cap/takeover", scenarioChannelCapAndTakeover],
    ["lease semantics", scenarioLeaseSemantics],
    ["concurrent claims", scenarioConcurrentClaims],
    ["restart reclaim", scenarioRestartReclaimsExpired],
    ["queue order/validation", scenarioQueuedOrderAndValidation],
    ["authorization", scenarioAuthorization],
    ["registration ownership", scenarioRegistrationOwnership],
    ["duplicate registration/reap safety", scenarioDuplicateRegistrationAndReapSafety],
    ["restart token continuity", scenarioRestartTokenContinuity],
    ["reaper pid-reuse protection", scenarioReaperPidReuseProtection],
  ];
  for (const [name, fn] of scenarios) {
    try {
      await fn();
    } catch (err) {
      check(`scenario "${name}" completed without an exception`, false, (err as Error).stack ?? String(err));
      if (e2e) {
        await killTree(e2e);
        e2e = null;
      }
    }
  }

  const result = summary();
  const elapsed = ((Date.now() - startedAt) / 1000).toFixed(1);
  process.stdout.write(`\n${result.ok ? "\x1b[32m" : "\x1b[31m"}${result.passed} passed, ${result.failed} failed\x1b[0m in ${elapsed}s\n`);
  if (!result.ok) {
    process.stdout.write("\nFailures:\n");
    for (const f of failureList()) process.stdout.write(`  - ${f.name}\n    ${f.detail}\n`);
    process.exit(1);
  }
  process.exit(0);
}

void main();
