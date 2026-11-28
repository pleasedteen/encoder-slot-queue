/**
 * End-to-end integration test. Every component runs as a real OS process:
 * queue service, workers, channel guards, and transcode fixtures. The test
 * only talks HTTP (plus /proc and the fixture journal for ground truth).
 */
import fs from "node:fs";
import path from "node:path";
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
  type E2E,
} from "./harness.js";
import type { AttemptRecord, TaskRecord } from "../src/types.js";
import { signalGroupIfMatches, readProcStat, isProcessAlive } from "../src/process.js";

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

  const wrong = await fetch(`${e2e.url}/attempts/${a1.id}/complete`, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ leaseToken: "not-the-token", result: fakeResult() }),
  });
  checkEqual("a forged lease token cannot complete the task", wrong.status, 409);

  // Let the lease lapse without renewing. The reaper must take the task back.
  await waitFor(
    async () => (await getTask(env, task.id)).state === "queued",
    8000,
    "task was not requeued after lease expiry",
  );
  const stale = await fetch(`${e2e.url}/attempts/${a1.id}/complete`, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ leaseToken: a1.leaseToken, result: fakeResult() }),
  });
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
  const replay = await fetch(`${e2e.url}/attempts/${a2.id}/complete`, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ leaseToken: a2.leaseToken, result: fakeResult() }),
  });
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

  const bad = await fetch(`${e2e.url}/tasks`, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ simulation: {} }),
  });
  checkEqual("submission without a source is rejected", bad.status, 400);
  const badMode = await fetch(`${e2e.url}/tasks`, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ source: "x.mp4", simulation: { mode: "explode" } }),
  });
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
  const cancelled = await fetch(`${env.url}/tasks/${cancelMe.id}`, { method: "DELETE" });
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

/** Wait until the service stops answering (hard-kill is in progress). */
async function waitForServiceDown(current: E2E): Promise<void> {
  await waitFor(
    async () => {
      const res = await fetch(`${current.url}/health`).catch(() => null);
      return res === null ? true : false;
    },
    8000,
    "service never went down",
  );
}

/** Read the durable attempt ids a worker used for a task. */
async function attemptIds(current: E2E, taskId: string): Promise<string[]> {
  const data = await getJson<{ attempts: AttemptRecord[] }>(current, `/tasks/${taskId}/attempts`);
  return data.attempts.map((a) => a.id);
}

async function scenarioReportAcrossOutage(): Promise<void> {
  section("Scenario H — reports survive a queue outage: pre-commit outage and lost-acknowledgement replay");

  // ── H1: the service disappears BEFORE the result is committed, while the
  // original lease is still valid. The worker must keep the lease alive and
  // re-deliver the original result after recovery; the parked report must not
  // block the freed channels from taking new work.
  {
    const env = (e2e = await setup({ channels: 2, leaseTtlMs: 1500 }));
    // Slower parked-report cadence makes the "free channel keeps working while
    // a report awaits delivery" ordering deterministic.
    const worker = spawnWorker(env, "w-outage", { TQ_REPORT_RETRY_MS: "600" });

    const taskA = await submit(env, {
      source: "outage-a.mp4",
      clipId: "outage-a",
      simulation: { mode: "normal", durationMs: 300 },
    });
    const taskB = await submit(env, {
      source: "outage-b.mp4",
      clipId: "outage-b",
      simulation: { mode: "normal", durationMs: 300 },
    });
    await waitFor(async () => (await occupiedSeats(env)) === 2, 10000, "both channels never occupied");

    // Kill the service while both transcodes are still encoding: no result has
    // been committed anywhere yet. The outage stays shorter than the lease TTL,
    // so both original leases are valid when the service returns.
    await new Promise((r) => setTimeout(r, 150));
    await stopProcess(env.service!, "SIGKILL");
    env.service = null;
    await waitForServiceDown(env);
    const killAt = Date.now();
    await new Promise((r) => setTimeout(r, 600));

    // Restart before the 1500ms lease horizon. The guards finish in the meantime
    // and their outcomes sit parked in the worker (channels already released).
    const restartAt = Date.now();
    env.service = await startServiceProcess(env);
    const outageMs = restartAt - killAt;
    const idsABefore = await attemptIds(env, taskA.id);

    // A new task must be claimable immediately even though A's report is parked.
    const taskC = await submit(env, {
      source: "outage-c.mp4",
      clipId: "outage-c",
      simulation: { mode: "normal", durationMs: 250 },
    });
    const cClaim = await waitFor(
      async () => {
        const t = await getTask(env, taskC.id);
        return t.state === "running" || t.state === "succeeded" ? t : false;
      },
      8000,
      "new task never started while reports were parked",
    );
    check(
      "the freed channel accepted new work while A's report was awaiting delivery",
      cClaim.state === "running",
      `state=${cClaim.state}`,
    );
    check(
      "the outage was shorter than the lease TTL so the original lease survived",
      outageMs < env.leaseTtlMs,
      `outageMs=${outageMs} ttlMs=${env.leaseTtlMs}`,
    );

    const doneA = await waitForTerminal(env, taskA.id, 15000);
    const doneB = await waitForTerminal(env, taskB.id, 15000);
    const doneC = await waitForTerminal(env, taskC.id, 15000);
    const idsAAfter = await attemptIds(env, taskA.id);

    check("task whose report crossed the outage succeeds once", doneA.state === "succeeded" && doneA.attempts === 1, `state=${doneA.state} attempts=${doneA.attempts}`);
    check("the second parked report also succeeds once", doneB.state === "succeeded" && doneB.attempts === 1, `state=${doneB.state} attempts=${doneB.attempts}`);
    check(
      "the original attempt — not a re-claim — produced A's result",
      idsABefore.length === 1 && idsAAfter.length === 1 && idsABefore[0] === idsAAfter[0] && doneA.result?.attemptId === idsABefore[0],
      `before=${idsABefore.join(",")} after=${idsAAfter.join(",")} winner=${doneA.result?.attemptId}`,
    );
    const cEvents = await getJson<{ events: { at: number; kind: string }[] }>(env, `/tasks/${taskC.id}/events`);
    const aEvents = await getJson<{ events: { at: number; kind: string }[] }>(env, `/tasks/${taskA.id}/events`);
    const cClaimedAt = cEvents.events.find((e) => e.kind === "attempt_claimed")?.at ?? 0;
    const aSucceededAt = aEvents.events.find((e) => e.kind === "task_succeeded")?.at ?? 0;
    check(
      "C was claimed on the free channel before A's parked report was confirmed",
      cClaimedAt > 0 && aSucceededAt > 0 && cClaimedAt < aSucceededAt,
      `cClaimedAt=${cClaimedAt} aSucceededAt=${aSucceededAt}`,
    );
    check("new work while reports were parked also completes once", doneC.state === "succeeded" && doneC.attempts === 1);
    checkEqual("no channel leaks after the outage", await occupiedSeats(env), 0);

    await stopProcess(worker, "SIGKILL");
    await killTree(env);
    e2e = null;
  }

  // ── H2: the result commits durably, but the acknowledgement is lost when the
  // service crashes immediately after the commit. After restart — even once the
  // old lease has expired — replaying the same report with the original lease
  // confirms the same task exactly once. An expired, never-committed report is
  // still rejected.
  {
    const env = (e2e = await setup({
      channels: 1,
      leaseTtlMs: 1000,
      extraEnv: { TQ_CRASH_AFTER_COMPLETE: "1" },
    }));
    const worker = spawnWorker(env, "w-lostack", { TQ_REPORT_RETRY_MS: "300" });

    const taskD = await submit(env, {
      source: "lost-ack.mp4",
      clipId: "lost-ack",
      simulation: { mode: "normal", durationMs: 200 },
    });
    const idsBefore = await waitFor(
      async () => {
        const t = await getTask(env, taskD.id).catch(() => null);
        if (!t || t.state !== "running") return false;
        return attemptIds(env, taskD.id).catch(() => null);
      },
      10000,
      "task D never started",
    );

    // The worker's completion triggers the crash hook: the commit is durable
    // (WAL, synchronous=FULL) but the HTTP response is never sent.
    await waitFor(async () => env.service !== null && !isAlive(env.service.pid!), 10000, "service never crashed after complete");
    env.service = null;

    // Let the original lease fully expire before bringing the service back,
    // this time without the crash hook.
    await new Promise((r) => setTimeout(r, env.leaseTtlMs + 500));
    env.env = { ...env.env, TQ_CRASH_AFTER_COMPLETE: "0" };
    env.service = await startServiceProcess(env);

    // The task is already succeeded in the durable DB (the commit predates the
    // crash), so wait specifically for the worker's parked replay to arrive
    // rather than for a terminal state it already has.
    await waitFor(
      async () => {
        const data = await getJson<{ events: { kind: string }[] }>(env, `/tasks/${taskD.id}/events`);
        return data.events.some((e) => e.kind === "attempt_complete_replayed");
      },
      15000,
      "the parked report was never replayed after restart",
    );
    const doneD = await getTask(env, taskD.id);
    const attemptsD = await getJson<{ attempts: AttemptRecord[] }>(env, `/tasks/${taskD.id}/attempts`);
    check(
      "the committed result is confirmed after restart despite lease expiry",
      doneD.state === "succeeded" && doneD.attempts === 1,
      `state=${doneD.state} attempts=${doneD.attempts}`,
    );
    check(
      "the task completed exactly once, on the original attempt",
      attemptsD.attempts.length === 1 &&
        attemptsD.attempts[0]?.status === "completed" &&
        attemptsD.attempts[0]?.id === idsBefore[0] &&
        doneD.winnerAttemptId === idsBefore[0],
      attemptsD.attempts.map((a) => `${a.id}:${a.status}`).join(","),
    );
    const replayEvents = await getJson<{ events: { kind: string }[] }>(env, `/tasks/${taskD.id}/events`);
    check(
      "the restarted service recorded an idempotent replay rather than a second completion",
      replayEvents.events.filter((e) => e.kind === "task_succeeded").length === 1 &&
        replayEvents.events.some((e) => e.kind === "attempt_complete_replayed"),
      replayEvents.events.map((e) => e.kind).join(","),
    );

    // Direct endpoint semantics: a manual claim completed normally establishes a
    // committed result we can replay with the real token. An identical replay is
    // a no-op success (also after the lease has expired); a divergent payload is
    // a conflict.
    const idemTask = await submit(env, { source: "idem-replay.mp4", clipId: "idem-replay", simulation: { durationMs: 50 } });
    const idemClaim = (await env.client.claim("idem-claimant")) as {
      claim: { attempt: { id: string; leaseToken: string } } | null;
    };
    check("an idempotency probe task was claimed directly", idemClaim.claim !== null);
    const idemPayload = replayPayload({ result: null } as TaskRecord, { clipId: "idem-replay" });
    const firstComplete = await env.client.complete(idemClaim.claim!.attempt.id, idemClaim.claim!.attempt.leaseToken, idemPayload);
    checkEqual("the direct probe completes once", (firstComplete as unknown as TaskRecord).state, "succeeded");
    await new Promise((r) => setTimeout(r, env.leaseTtlMs + 400));
    const okReplay = await fetch(`${env.url}/attempts/${idemClaim.claim!.attempt.id}/complete`, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ leaseToken: idemClaim.claim!.attempt.leaseToken, result: idemPayload }),
    });
    checkEqual("an identical report replays idempotently even after lease expiry", okReplay.status, 200);
    const conflict = await fetch(`${env.url}/attempts/${idemClaim.claim!.attempt.id}/complete`, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ leaseToken: idemClaim.claim!.attempt.leaseToken, result: { ...idemPayload, checksum: "f".repeat(64) } }),
    });
    checkEqual("a replayed report with a different result is rejected", conflict.status, 409);
    const idemFinal = await getTask(env, idemTask.id);
    check("the probe task still has exactly one winning attempt", idemFinal.state === "succeeded" && idemFinal.attempts === 1 && idemFinal.winnerAttemptId === idemClaim.claim!.attempt.id);

    // Expired and NEVER committed: drive a lease to lapse, then attempt a late
    // completion with the genuine token — it must be refused and the task must
    // be taken over instead.
    const taskE = await submit(env, {
      source: "late-report.mp4",
      clipId: "late-report",
      simulation: { mode: "normal", durationMs: 50 },
    });
    const claimE = (await env.client.claim("late-claimant")) as {
      claim: { attempt: { id: string; leaseToken: string } } | null;
    };
    check("a late-report attempt was claimed", claimE.claim !== null);
    await stopProcess(worker, "SIGKILL");
    await waitFor(
      async () => (await getTask(env, taskE.id)).state === "queued",
      8000,
      "expired task was not requeued",
    );
    const late = await fetch(`${env.url}/attempts/${claimE.claim!.attempt.id}/complete`, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ leaseToken: claimE.claim!.attempt.leaseToken, result: replayPayload(doneD, { clipId: "late-report" }) }),
    });
    const lateBody = (await late.json()) as { error?: { code?: string } };
    check(
      "an expired, never-committed report is rejected even with the real token",
      late.status === 409 && (lateBody.error?.code === "lease_invalid" || lateBody.error?.code === "attempt_not_current"),
      `status=${late.status} code=${lateBody.error?.code}`,
    );
    spawnWorker(env, "w-lostack-2");
    const doneE = await waitForTerminal(env, taskE.id, 15000);
    const attemptsE = await getJson<{ attempts: AttemptRecord[] }>(env, `/tasks/${taskE.id}/attempts`);
    check(
      "the rejected task is taken over on a fresh attempt and succeeds exactly once overall",
      doneE.state === "succeeded" &&
        doneE.attempts === 2 &&
        attemptsE.attempts[0]?.id === claimE.claim!.attempt.id &&
        attemptsE.attempts[0]?.status === "abandoned" &&
        attemptsE.attempts[1]?.status === "completed" &&
        doneE.winnerAttemptId === attemptsE.attempts[1]?.id,
      `state=${doneE.state} attempts=${doneE.attempts} statuses=${attemptsE.attempts.map((a) => a.status).join(",")}`,
    );

    await killTree(env);
    e2e = null;
  }
}

function replayPayload(_task: TaskRecord | null, overrides: Record<string, unknown> = {}): Record<string, unknown> {
  return {
    outputPath: "/tmp/replay.mp4",
    checksum: "a".repeat(64),
    frames: 12,
    bytes: 12288,
    clipId: "replay",
    profile: "h264-720p",
    simulatedDurationMs: 50,
    ...overrides,
  };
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
    ["reports across outage", scenarioReportAcrossOutage],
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
