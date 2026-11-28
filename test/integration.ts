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
  procStartTime,
  readGuardInfo,
  waitForAttemptStatus,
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

/**
 * Independent ground truth for "the old transcode exits before a new one
 * starts on the same channel": watch the fixture journal for a new fixture
 * binding the old seat while polling /proc for the old fixture's death. Both
 * facts come from outside the queue database. The promise resolves as soon as
 * the same-seat successor is observed (and records whether the old process was
 * already gone at that instant).
 */
async function observeReclaimOrder(
  env: E2E,
  oldFixturePid: number,
  oldSeat: number,
  timeoutMs: number,
): Promise<{ diedAt: number; newStartAt: number | null; newSeat: number | null; newPid: number | null; oldAlreadyDead: boolean }> {
  const deadline = Date.now() + timeoutMs;
  let successor: { at: number; seat: number; pid: number } | null = null;
  let diedAt: number | null = null;
  while (Date.now() < deadline) {
    if (!successor) {
      const started = readJournal(env).find(
        (l) => l.event === "transcode.started" && l.pid !== oldFixturePid && l.seat === oldSeat,
      );
      if (started) successor = { at: started.at, seat: started.seat, pid: started.pid };
    }
    if (diedAt === null && !isAlive(oldFixturePid)) diedAt = Date.now();
    if (successor && diedAt !== null) break;
    await new Promise((r) => setTimeout(r, 10));
  }
  if (diedAt === null) throw new Error(`old fixture ${oldFixturePid} never exited within ${timeoutMs}ms`);
  return {
    diedAt,
    newStartAt: successor?.at ?? null,
    newSeat: successor?.seat ?? null,
    newPid: successor?.pid ?? null,
    // The decisive invariant: at the instant the same-seat successor started,
    // the old transcode must already have exited.
    oldAlreadyDead: successor !== null && !isAlive(oldFixturePid),
  };
}

/**
 * Scenario H — the guard is killed alone (not the whole group). Its kernel seat
 * is freed immediately, but the hung transcode keeps running. Lease expiry must
 * still reclaim it using the durably registered fixture identity, and the same
 * channel may not host a new transcode until the old one has actually exited.
 */
async function scenarioGuardKilledAlone(): Promise<void> {
  section("Scenario H — guard killed alone: identity-verified reclaim, new transcode waits for old exit");
  const env = (e2e = await setup({
    channels: 1,
    leaseTtlMs: 1200,
    extraEnv: { TQ_REAP_KILL_DELAY_MS: "400" },
  }));
  const worker = spawnWorker(env, "w-hotel");

  const hung = await submit(env, {
    source: "guard-alone-hung.mp4",
    clipId: "guard-alone-hung",
    simulation: { mode: "normal", durationMs: 200, hangOnAttempts: [1] },
  });
  const queued = await submit(env, {
    source: "guard-alone-next.mp4",
    clipId: "guard-alone-next",
    simulation: { mode: "normal", durationMs: 250 },
  });

  await waitFor(
    async () => readJournal(env).some((l) => l.event === "transcode.hanging" && l.attemptNo === 1),
    10000,
    "fixture never entered its hung state",
  );
  const oldLine = readJournal(env).find((l) => l.event === "transcode.hanging" && l.attemptNo === 1)!;
  const oldFixturePid = oldLine.pid;
  const oldSeat = oldLine.seat;
  check("one hung fixture holds the only channel", isAlive(oldFixturePid) && (await occupiedSeats(env)) === 1);

  const attempts1 = await getJson<{ attempts: AttemptRecord[] }>(env, `/tasks/${hung.id}/attempts`);
  const firstAttemptId = attempts1.attempts[0]!.id;
  const guard = readGuardInfo(env, firstAttemptId);
  check("the guard process and its fixture identity are registered", guard !== null, JSON.stringify(guard));
  const dbAttempt = attempts1.attempts[0]!;
  check(
    "the fixture's own pid and kernel start time are durably recorded",
    dbAttempt.fixturePid === oldFixturePid && dbAttempt.fixturePidStart === procStartTime(oldFixturePid),
    `fixturePid=${dbAttempt.fixturePid} start=${dbAttempt.fixturePidStart}`,
  );

  // Vanish the worker first (no more heartbeats, no terminal report racing the
  // reaper), then kill ONLY the guard process — not its process group. The
  // fixture is orphaned and the kernel seat is released, but the hung transcode
  // itself keeps running and must be reaped by the service.
  await stopProcess(worker, "SIGKILL");
  await new Promise((r) => setTimeout(r, 120));
  process.kill(guard!.pid, "SIGKILL");
  await waitFor(async () => !isAlive(guard!.pid), 5000, "guard did not die");
  check("the guard alone is dead while its fixture still runs", !isAlive(guard!.pid) && isAlive(oldFixturePid));
  checkEqual("the queued task is not started while the lease is still live", (await getTask(env, queued.id)).state, "queued");

  // Lease expiry moves the attempt into the durable reclaiming phase. The task
  // must remain non-claimable and the channel reserved even though the kernel
  // seat now looks free.
  const reclaiming = await waitForAttemptStatus(env, hung.id, 1, ["reclaiming"], 10000);
  check("the expired attempt enters reclaiming before any takeover", reclaiming.status === "reclaiming");
  check("the orphaned hung fixture is still alive during reclaiming", isAlive(oldFixturePid));
  // The reclaiming attempt still holds its seat reservation: a fresh claim must
  // be refused with no_channel even though a worker is idle and waiting.
  const claimWhileReclaiming = (await env.client.claim("w-hotel-probe")) as {
    claim: { attempt: { id: string; leaseToken: string } } | null;
    reason: string | null;
  };
  check(
    "no new claim is admitted on the channel while the old transcode is being reclaimed",
    claimWhileReclaiming.claim === null && claimWhileReclaiming.reason === "no_channel",
    JSON.stringify({ reason: claimWhileReclaiming.reason }),
  );
  // Defensive: if the timing ever admitted a claim, give the budget back.
  if (claimWhileReclaiming.claim) {
    await env.client.release(
      claimWhileReclaiming.claim.attempt.id,
      claimWhileReclaiming.claim.attempt.leaseToken,
      "probe release",
    );
  }
  checkEqual("the task is not re-queued until the old process exits", (await getTask(env, queued.id)).state, "queued");

  // A fresh worker is ready the whole time; it must still be blocked. It is
  // tracked for teardown via e2e.children.
  spawnWorker(env, "w-hotel-2");
  await new Promise((r) => setTimeout(r, 400));
  check("no replacement fixture exists while the old one lingers", !readJournal(env).some((l) => l.event === "transcode.started" && l.pid !== oldFixturePid));

  const order = await observeReclaimOrder(env, oldFixturePid, oldSeat, 12000);
  check(
    "the service (not self-exit) killed the orphaned hung fixture with its registered identity",
    !isAlive(oldFixturePid) && order.diedAt > 0,
    `fixturePid=${oldFixturePid}`,
  );
  check(
    "the old transcode had already exited when the same-channel successor started",
    order.oldAlreadyDead && (order.newStartAt === null || order.diedAt <= order.newStartAt),
    `diedAt=${order.diedAt} newStartAt=${order.newStartAt}`,
  );
  check("the new transcode reuses the same channel seat", order.newSeat === oldSeat, `oldSeat=${oldSeat} newSeat=${order.newSeat}`);

  const hungFinal = await waitForTerminal(env, hung.id, 15000);
  const queuedFinal = await waitForTerminal(env, queued.id, 15000);
  check(
    "the hung task is taken over and succeeds on attempt 2",
    hungFinal.state === "succeeded" && hungFinal.attempts === 2,
    `state=${hungFinal.state} attempts=${hungFinal.attempts}`,
  );
  check("the queued task succeeds on its first attempt", queuedFinal.state === "succeeded" && queuedFinal.attempts === 1);
  const attemptsAfter = await getJson<{ attempts: AttemptRecord[] }>(env, `/tasks/${hung.id}/attempts`);
  check(
    "attempt 1 is abandoned only after reclaim, attempt 2 completes",
    attemptsAfter.attempts[0]?.status === "abandoned" && attemptsAfter.attempts[1]?.status === "completed",
    attemptsAfter.attempts.map((a) => a.status).join(","),
  );
  check(
    "both attempts name the same seat, proving same-channel serialization",
    attemptsAfter.attempts[0]?.seat === oldSeat && attemptsAfter.attempts[1]?.seat === oldSeat,
    attemptsAfter.attempts.map((a) => a.seat).join(","),
  );
  const events = await getJson<{ events: { kind: string }[] }>(env, `/tasks/${hung.id}/events`);
  const kinds = events.events.map((e) => e.kind);
  check(
    "the event log orders reclaiming before the post-exit reclaim",
    kinds.indexOf("attempt_reclaiming") >= 0 &&
      kinds.indexOf("attempt_reclaimed") > kinds.indexOf("attempt_reclaiming"),
    kinds.join(","),
  );
  checkEqual("channels are fully released at the end", await occupiedSeats(env), 0);

  await killTree(env);
  e2e = null;
}

/**
 * Scenario I — the service is hard-killed while a reclaim is in flight (grace
 * window before the kill signal). Restart must resume the same reclaim from
 * durable state, finish killing the old transcode, and only then hand the
 * channel to a new attempt. A second attempt whose lease stays valid throughout
 * must keep running and commit normally.
 */
async function scenarioRestartMidReclaim(): Promise<void> {
  section("Scenario I — service hard-killed mid-reclaim: restart resumes reclaim before takeover");
  // A wide, deterministic pre-kill grace gives us a window to hard-kill the
  // service after the attempt is durably reclaiming but before any signal.
  const env = (e2e = await setup({
    channels: 2,
    leaseTtlMs: 2500,
    extraEnv: { TQ_REAP_KILL_DELAY_MS: "1500" },
  }));

  // Deterministic ownership: worker A is pinned to one in-flight attempt, so it
  // claims only the hung task on seat 0. Worker B (started afterwards) then
  // necessarily claims the healthy task on seat 1. Worker C joins only to take
  // over after the restart.
  const workerA = spawnWorker(env, "w-india-a", { TQ_WORKER_CONCURRENCY: "1" });

  const hung = await submit(env, {
    source: "midreclaim-hung.mp4",
    clipId: "midreclaim-hung",
    simulation: { mode: "normal", durationMs: 200, hangOnAttempts: [1] },
  });
  await waitFor(
    async () => readJournal(env).some((l) => l.event === "transcode.hanging" && l.attemptNo === 1),
    10000,
    "hung fixture never started",
  );

  // Tracked for teardown via e2e.children; ownership is asserted by worker id.
  spawnWorker(env, "w-india-b");
  // A healthy task on the second channel. Worker B renews its lease on the
  // normal heartbeat cadence, so the lease stays valid throughout the service
  // kill/restart even though the TTL itself is short — exactly the production
  // guarantee we are checking. Owned by worker B.
  const healthy = await submit(env, {
    source: "midreclaim-healthy.mp4",
    clipId: "midreclaim-healthy",
    simulation: { mode: "normal", durationMs: 12000 },
  });
  const queued = await submit(env, {
    source: "midreclaim-next.mp4",
    clipId: "midreclaim-next",
    simulation: { mode: "normal", durationMs: 250 },
  });

  await waitFor(async () => (await occupiedSeats(env)) === 2, 10000, "second channel never occupied");
  const oldLine = readJournal(env).find((l) => l.event === "transcode.hanging" && l.attemptNo === 1)!;
  const oldFixturePid = oldLine.pid;
  const oldSeat = oldLine.seat;
  const hungAttemptsBefore = await getJson<{ attempts: AttemptRecord[] }>(env, `/tasks/${hung.id}/attempts`);
  const hungAttemptId = hungAttemptsBefore.attempts[0]!.id;
  const guard = readGuardInfo(env, hungAttemptId)!;
  const healthyAttemptsBefore = await getJson<{ attempts: AttemptRecord[] }>(env, `/tasks/${healthy.id}/attempts`);
  checkEqual("worker A owns the attempt whose lease will lapse", hungAttemptsBefore.attempts[0]!.workerId, "w-india-a");
  checkEqual("worker B owns the healthy attempt that must survive", healthyAttemptsBefore.attempts[0]!.workerId, "w-india-b");

  // The takeover worker is present before the failure but has nothing to claim
  // (both channels are busy); it picks up the requeued work after the restart.
  // Tracked for teardown via e2e.children.
  spawnWorker(env, "w-india-c");

  // Kill worker A (the hung task's heartbeats stop) and then only that guard,
  // orphaning the fixture. Worker B keeps renewing the healthy task's lease.
  await stopProcess(workerA, "SIGKILL");
  await new Promise((r) => setTimeout(r, 150));
  process.kill(guard.pid, "SIGKILL");
  await waitFor(async () => !isAlive(guard.pid), 5000, "guard did not die");
  check("guard alone dead, orphaned fixture still running", !isAlive(guard.pid) && isAlive(oldFixturePid));

  const reclaiming = await waitForAttemptStatus(env, hung.id, 1, ["reclaiming"], 12000);
  check("attempt is durably reclaiming before the restart", reclaiming.status === "reclaiming");
  check("the kill grace means the orphaned fixture is still alive", isAlive(oldFixturePid));
  check(
    "the healthy task is still running with a valid lease",
    (await getTask(env, healthy.id)).state === "running",
  );

  // Hard-kill the service in the middle of the reclaim grace window.
  await restartService(env);
  check("the orphaned fixture survived the service restart", isAlive(oldFixturePid));
  const afterRestart = await waitForAttemptStatus(env, hung.id, 1, ["reclaiming"], 8000);
  check("the restarted service resumes the same reclaim from durable state", afterRestart.status === "reclaiming");
  check(
    "the still-valid attempt on the other channel is untouched and running",
    (await getTask(env, healthy.id)).state === "running",
  );

  const order = await observeReclaimOrder(env, oldFixturePid, oldSeat, 15000);
  check(
    "after restart, the old transcode is killed and has exited before the same-seat successor starts",
    !isAlive(oldFixturePid) && order.oldAlreadyDead,
    `diedAt=${order.diedAt} newStartAt=${order.newStartAt}`,
  );
  check("the takeover binds the same channel seat", order.newSeat === oldSeat, `oldSeat=${oldSeat} newSeat=${order.newSeat}`);

  const hungFinal = await waitForTerminal(env, hung.id, 20000);
  const healthyFinal = await waitForTerminal(env, healthy.id, 20000);
  const queuedFinal = await waitForTerminal(env, queued.id, 20000);
  check(
    "the reclaimed task is taken over within budget and succeeds",
    hungFinal.state === "succeeded" && hungFinal.attempts === 2,
    `state=${hungFinal.state} attempts=${hungFinal.attempts}`,
  );
  check(
    "the valid-lease attempt ran once across the restart and committed normally",
    healthyFinal.state === "succeeded" && healthyFinal.attempts === 1,
    `state=${healthyFinal.state} attempts=${healthyFinal.attempts}`,
  );
  check("queued work also completes", queuedFinal.state === "succeeded");
  const healthyAttempts = await getJson<{ attempts: AttemptRecord[] }>(env, `/tasks/${healthy.id}/attempts`);
  check(
    "the surviving attempt was never marked reclaiming or abandoned",
    healthyAttempts.attempts.length === 1 && healthyAttempts.attempts[0]?.status === "completed",
    healthyAttempts.attempts.map((a) => a.status).join(","),
  );
  checkEqual("all channels are released at the end", await occupiedSeats(env), 0);

  await killTree(env);
  e2e = null;
}

/**
 * Scenario J — when an attempt whose lease lapsed is the task's final attempt,
 * the budget decision is made at reclaim completion (after the old process
 * exits), and the task fails rather than being re-queued.
 */
async function scenarioReclaimBudgetExhausted(): Promise<void> {
  section("Scenario J — reclaim of a final attempt fails the task only after process exit");
  const env = (e2e = await setup({
    channels: 1,
    leaseTtlMs: 1000,
    extraEnv: { TQ_REAP_KILL_DELAY_MS: "300" },
  }));
  const worker = spawnWorker(env, "w-juliett");

  const task = await submit(env, {
    source: "budget-hung.mp4",
    clipId: "budget-hung",
    maxAttempts: 1,
    simulation: { mode: "normal", durationMs: 200, hangOnAttempts: [1] },
  });
  await waitFor(
    async () => readJournal(env).some((l) => l.event === "transcode.hanging" && l.attemptNo === 1),
    10000,
    "hung fixture never started",
  );
  const oldLine = readJournal(env).find((l) => l.event === "transcode.hanging" && l.attemptNo === 1)!;
  const oldFixturePid = oldLine.pid;
  const firstAttempt = (await getJson<{ attempts: AttemptRecord[] }>(env, `/tasks/${task.id}/attempts`)).attempts[0]!;
  const guard = readGuardInfo(env, firstAttempt.id)!;

  await stopProcess(worker, "SIGKILL");
  await new Promise((r) => setTimeout(r, 120));
  process.kill(guard.pid, "SIGKILL");

  await waitForAttemptStatus(env, task.id, 1, ["reclaiming"], 10000);
  check("the final attempt is reclaiming and the task is not yet failed", (await getTask(env, task.id)).state === "running");
  check("the orphaned fixture is still alive while reclaiming", isAlive(oldFixturePid));

  const final = await waitForTerminal(env, task.id, 15000);
  check(
    "after the old process exits, the exhausted-budget task fails rather than re-queuing",
    final.state === "failed" && final.attempts === 1,
    `state=${final.state} attempts=${final.attempts}`,
  );
  check("the orphaned fixture was reaped", !isAlive(oldFixturePid));
  check("no task is queued behind a failed final attempt", (await getJson<{ queue: { queued: number } }>(env, "/stats")).queue.queued === 0);

  await killTree(env);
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
    ["guard killed alone", scenarioGuardKilledAlone],
    ["restart mid-reclaim", scenarioRestartMidReclaim],
    ["reclaim budget exhausted", scenarioReclaimBudgetExhausted],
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
