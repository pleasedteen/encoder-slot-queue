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
  workerLog,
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

async function scenarioManualHandoffCredentials(): Promise<void> {
  section("Scenario J — manual handoff: old credential is revoked, result confirmed once");
  const env = (e2e = await setup({ channels: 1, leaseTtlMs: 2500 }));

  const task = await submit(env, { source: "manual-handoff.mp4", clipId: "manual-handoff" });
  const c1 = (await env.client.claim("w-manual")) as {
    claim: { attempt: { id: string; leaseToken: string; attemptNo: number } } | null;
  };
  const a1 = c1.claim!.attempt;

  // The original owner offers a handoff with its own (known) token.
  const begun = await env.client.beginHandoff(a1.id, a1.leaseToken, "w-manual");
  checkEqual("the handoff is pending", begun.handoff?.status, "pending");

  // A successor adopts it. The attempt identity and number are preserved.
  const adopted = await env.client.acceptHandoff(a1.id, "w-successor");
  checkEqual("the successor adopts the same attempt", adopted.attempt.id, a1.id);
  checkEqual("the attempt number is unchanged", adopted.attempt.attemptNo, a1.attemptNo);
  check("the successor gets a fresh lease token", adopted.attempt.leaseToken !== a1.leaseToken);

  const successorToken = adopted.attempt.leaseToken;

  // The old credential is now dead for renewal...
  const oldHeartbeat = await fetch(`${env.url}/attempts/${a1.id}/heartbeat`, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ leaseToken: a1.leaseToken }),
  });
  checkEqual("the old credential cannot renew after the handoff", oldHeartbeat.status, 409);

  // ...and for reporting. The attempt is still current (unchanged), so the only
  // reason the old owner is rejected is the revoked token.
  const oldComplete = await fetch(`${env.url}/attempts/${a1.id}/complete`, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ leaseToken: a1.leaseToken, result: fakeResult() }),
  });
  const oldCompleteBody = (await oldComplete.json()) as { error?: { code?: string } };
  check(
    "the old credential cannot complete after the handoff",
    oldComplete.status === 409 && oldCompleteBody.error?.code === "lease_invalid",
    `status=${oldComplete.status} code=${oldCompleteBody.error?.code}`,
  );

  // The successor confirms the original attempt's result exactly once.
  const done = (await env.client.complete(a1.id, successorToken, fakeResult({ checksum: "e".repeat(64) }))) as unknown as TaskRecord;
  checkEqual("the successor confirms the task", done.state, "succeeded");
  checkEqual("the result is attributed to the original attempt", done.result?.attemptId, a1.id);
  checkEqual("the task still used one attempt", done.attempts, 1);

  const replay = await fetch(`${env.url}/attempts/${a1.id}/complete`, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ leaseToken: successorToken, result: fakeResult() }),
  });
  checkEqual("the result cannot be confirmed twice", replay.status, 409);
  const finalTask = await getTask(env, task.id);
  checkEqual("the confirmed result is stable", finalTask.result?.checksum, "e".repeat(64));

  // Even the successor's handoff replay is idempotent and does not mint a new attempt.
  const acceptedAgain = await env.client.acceptHandoff(a1.id, "w-successor");
  checkEqual("a repeated accept reuses the same token", acceptedAgain.attempt.leaseToken, successorToken);
  checkEqual("no new attempt row appears", (await getJson<{ attempts: AttemptRecord[] }>(env, `/tasks/${task.id}/attempts`)).attempts.length, 1);

  await killTree(e2e);
  e2e = null;
}

async function scenarioRollingHandoff(): Promise<void> {
  section("Scenario H — rolling drain: handoff keeps the original transcode alive");
  const env = (e2e = await setup({ channels: 1, leaseTtlMs: 1200 }));

  // A long encode occupies the single channel. We drain its worker and start a
  // successor while the encode is still running; the successor must adopt the
  // very same attempt (same id, number and seat) and confirm the same result.
  const task = await submit(env, {
    source: "rolling.mp4",
    clipId: "rolling",
    simulation: { mode: "normal", durationMs: 2200 },
  });

  const oldWorker = spawnWorker(env, "w-old", { TQ_DRAIN_TIMEOUT_MS: "8000" });
  await waitFor(
    async () => (await getTask(env, task.id)).state === "running" && (await occupiedSeats(env)) === 1,
    10000,
    "task never started on the old worker",
  );
  const before = await getJson<{ attempts: AttemptRecord[] }>(env, `/tasks/${task.id}/attempts`);
  const originalAttempt = before.attempts[0]!;
  check("the attempt holds a seat before the drain", originalAttempt.seat !== null);
  check("the attempt counts one unit of budget", (await getTask(env, task.id)).attempts === 1);
  const originalGuardPid = originalAttempt.pid ?? 0;
  check("the guard process is running before the drain", isAlive(originalGuardPid), `pid=${originalGuardPid}`);

  // Start the successor first so it can adopt as soon as the old worker offers.
  const newWorker = spawnWorker(env, "w-new", { TQ_DRAIN_TIMEOUT_MS: "3000" });
  await new Promise((r) => setTimeout(r, 200));

  // Drain (SIGTERM) the old worker. It stops claiming, offers its in-flight
  // attempt, and should exit as soon as the successor accepts.
  oldWorker.kill("SIGTERM");

  await waitFor(
    async () => workerLog(oldWorker).includes("\"msg\":\"worker.stopped\"") && !isAlive(oldWorker.pid!),
    15000,
    "old worker did not drain and exit",
  );
  check("old worker exited after handing off", !isAlive(oldWorker.pid ?? 0));

  const log = workerLog(oldWorker);
  check("old worker logged a confirmed handoff", /handoff\.accepted/.test(log), log.slice(-2000));
  // The transcode process must never have been restarted: the guard and seat
  // identity are preserved, and the fixture was never killed/restarted.
  check(
    "the original guard process survived the handoff",
    isAlive(originalGuardPid),
    `pid=${originalGuardPid} alive=${isAlive(originalGuardPid)}`,
  );
  check(
    "the successor adopted the same attempt",
    /attempt\.adopted/.test(workerLog(newWorker)),
    workerLog(newWorker).slice(-2000),
  );

  const afterAdopt = await getJson<{ attempts: AttemptRecord[] }>(env, `/tasks/${task.id}/attempts`);
  checkEqual("still exactly one attempt row", afterAdopt.attempts.length, 1);
  checkEqual("the attempt id is unchanged", afterAdopt.attempts[0]?.id, originalAttempt.id);
  checkEqual("the attempt number is unchanged", afterAdopt.attempts[0]?.attemptNo, originalAttempt.attemptNo);
  checkEqual("the seat is unchanged", afterAdopt.attempts[0]?.seat, originalAttempt.seat);
  checkEqual(
    "the lease owner moved to the successor",
    afterAdopt.attempts[0]?.leaseOwner,
    "w-new",
  );

  // The old worker's own credential was revoked by the transfer. Scenario J
  // proves this with the real token; here we prove the attempt itself is fine.
  const finished = await waitForTerminal(env, task.id, 20000);
  check("the task succeeds", finished.state === "succeeded", `state=${finished.state}`);
  checkEqual("the task still used exactly one attempt (no extra budget)", finished.attempts, 1);
  checkEqual(
    "the winner is still the original attempt",
    finished.result?.attemptId,
    originalAttempt.id,
  );

  // A late completion from the retired worker must be rejected and must not
  // overwrite the confirmed result. (Its token was revoked on acceptance.)
  const late = await fetch(`${env.url}/attempts/${originalAttempt.id}/complete`, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ leaseToken: "retired-worker-token", result: fakeResult() }),
  });
  checkEqual("a late report on the finished attempt is rejected", late.status, 409);
  const confirmedAgain = await getTask(env, task.id);
  checkEqual(
    "the result is confirmed exactly once",
    confirmedAgain.result?.checksum,
    finished.result?.checksum,
  );

  // The channel was released and the successor is still healthy.
  checkEqual("the channel is released after completion", await occupiedSeats(env), 0);

  await killTree(e2e);
  e2e = null;
}

async function scenarioHandoffAcrossRestart(): Promise<void> {
  section("Scenario I — service killed mid-handoff: original lease continues the handoff");
  const env = (e2e = await setup({ channels: 1, leaseTtlMs: 4000 }));

  const task = await submit(env, {
    source: "restart-handoff.mp4",
    clipId: "restart-handoff",
    simulation: { mode: "normal", durationMs: 4000 },
  });

  // A single worker owns the attempt and starts an encode.
  const owner = spawnWorker(env, "w-owner", { TQ_DRAIN_TIMEOUT_MS: "15000" });
  await waitFor(
    async () => (await getTask(env, task.id)).state === "running" && (await occupiedSeats(env)) === 1,
    10000,
    "task never started",
  );
  const attemptsBefore = await getJson<{ attempts: AttemptRecord[] }>(env, `/tasks/${task.id}/attempts`);
  const originalAttempt = attemptsBefore.attempts[0]!;
  const guardPid = originalAttempt.pid ?? 0;

  // Drain the owner *before* any successor exists, so it records a pending
  // handoff but nobody can accept yet. The service is then hard-killed with the
  // handoff in flight and the original lease still live.
  owner.kill("SIGTERM");
  await waitFor(
    async () => {
      const res = await fetch(`${env.url}/handoffs/${originalAttempt.id}`).catch(() => null);
      if (!res?.ok) return false;
      const body = (await res.json()) as { handoff: { status: string } | null };
      return body.handoff?.status === "pending";
    },
    10000,
    "handoff never became pending before the service was killed",
  );

  await restartService(env);

  // The pending handoff and the still-valid lease are durable across the crash.
  const afterRestart = await getJson<{ handoff: { status: string } | null }>(
    env,
    `/handoffs/${originalAttempt.id}`,
  );
  check(
    "the pending handoff survived the service restart",
    afterRestart.handoff?.status === "pending",
    JSON.stringify(afterRestart.handoff),
  );
  checkEqual("the original lease is still valid after the restart", (await getTask(env, task.id)).state, "running");
  check("the original guard is still running after the restart", isAlive(guardPid), `pid=${guardPid}`);

  // A successor started after the restart adopts the same attempt and finishes
  // the original execution's result.
  spawnWorker(env, "w-successor", { TQ_DRAIN_TIMEOUT_MS: "12000" });
  const finished = await waitForTerminal(env, task.id, 30000);
  check("the task finishes after the mid-handoff restart", finished.state === "succeeded", `state=${finished.state}`);
  checkEqual("no extra attempt was consumed", finished.attempts, 1);
  checkEqual("the winner is the original attempt", finished.result?.attemptId, originalAttempt.id);

  const attemptsAfter = await getJson<{ attempts: AttemptRecord[] }>(env, `/tasks/${task.id}/attempts`);
  checkEqual("still one attempt row", attemptsAfter.attempts.length, 1);
  checkEqual("that attempt is completed", attemptsAfter.attempts[0]?.status, "completed");
  checkEqual("the seat was preserved across the handoff", attemptsAfter.attempts[0]?.seat, originalAttempt.seat);
  checkEqual("the attempt id is unchanged", attemptsAfter.attempts[0]?.id, originalAttempt.id);
  checkEqual("the lease owner is the successor", attemptsAfter.attempts[0]?.leaseOwner, "w-successor");

  const lookup = await getTask(env, task.id);
  check("the result is queryable through the original task", lookup.state === "succeeded" && lookup.result !== null);
  const hstat = await getJson<{ handoffs: { accepted: number } }>(env, "/stats");
  check("the handoff was eventually accepted", hstat.handoffs.accepted >= 1, JSON.stringify(hstat.handoffs));

  await killTree(e2e);
  e2e = null;
}


async function scenarioHandoffNoSuccessor(): Promise<void> {
  section("Scenario K — drain with no successor: lease expiry reclaims and takes over as usual");
  const env = (e2e = await setup({ channels: 1, leaseTtlMs: 700 }));

  // A long encode is running when its worker is drained. There is no successor
  // to adopt it, so the handoff window lapses, the attempt's lease is reclaimed
  // on expiry, and a later worker takes the task over as a fresh attempt. The
  // encode is deliberately longer than the drain window so it cannot finish and
  // be flushed; this exercises the fallback, not the finished-work path.
  const task = await submit(env, {
    source: "no-successor.mp4",
    clipId: "no-successor",
    simulation: { mode: "normal", durationMs: 5000 },
  });
  const owner = spawnWorker(env, "w-solo", { TQ_DRAIN_TIMEOUT_MS: "1500" });
  await waitFor(
    async () => (await getTask(env, task.id)).state === "running" && (await occupiedSeats(env)) === 1,
    10000,
    "task never started",
  );
  const firstAttempt = (await getJson<{ attempts: AttemptRecord[] }>(env, `/tasks/${task.id}/attempts`)).attempts[0]!;
  const firstGuard = firstAttempt.pid ?? 0;

  owner.kill("SIGTERM");
  await waitFor(
    async () => /worker\.stopped/.test(workerLog(owner)) && !isAlive(owner.pid ?? 0),
    10000,
    "draining worker did not give up and exit",
  );
  check("draining worker exited without a successor", !isAlive(owner.pid ?? 0));
  check(
    "no handoff was accepted",
    (await getJson<{ handoffs: { accepted: number } }>(env, "/stats")).handoffs.accepted === 0,
  );
  check("the abandoned guard was torn down", !isAlive(firstGuard), `pid=${firstGuard}`);

  // The lease lapses and the task is requeued; a fresh worker takes over.
  await waitFor(async () => (await getTask(env, task.id)).state === "queued", 10000, "task was not requeued");
  spawnWorker(env, "w-late");
  const done = await waitForTerminal(env, task.id, 20000);
  check("the task is taken over and succeeds", done.state === "succeeded", `state=${done.state}`);
  check("the takeover consumed a fresh attempt", done.attempts === 2, `attempts=${done.attempts}`);

  const attempts = await getJson<{ attempts: AttemptRecord[] }>(env, `/tasks/${task.id}/attempts`);
  checkEqual("the first attempt is closed as abandoned", attempts.attempts[0]?.status, "abandoned");
  checkEqual("the second attempt completed", attempts.attempts[1]?.status, "completed");
  check("the winner is the second attempt", done.result?.attemptId === attempts.attempts[1]?.id);
  const hstat = await getJson<{ handoffs: { accepted: number; expired: number; cancelled: number } }>(env, "/stats");
  check(
    "the unclaimed handoff was withdrawn rather than adopted",
    hstat.handoffs.accepted === 0 && hstat.handoffs.cancelled + hstat.handoffs.expired >= 1,
    JSON.stringify(hstat.handoffs),
  );

  await killTree(e2e);
  e2e = null;
}

async function scenarioHandoffFinishedWorkNotLost(): Promise<void> {
  section("Scenario L — unconfirmed handoff never discards an already-finished result");
  const env = (e2e = await setup({ channels: 1, leaseTtlMs: 5000 }));

  // The encode finishes *during* the handoff window, while there is no successor
  // to accept. The result already exists on disk, so when the handoff lapses the
  // old worker — still holding a live lease — must confirm it instead of
  // discarding it with the channel.
  const task = await submit(env, {
    source: "finished-late.mp4",
    clipId: "finished-late",
    simulation: { mode: "normal", durationMs: 900 },
  });
  const owner = spawnWorker(env, "w-finisher", { TQ_DRAIN_TIMEOUT_MS: "2500" });
  await waitFor(
    async () => (await getTask(env, task.id)).state === "running" && (await occupiedSeats(env)) === 1,
    10000,
    "task never started",
  );
  const firstAttempt = (await getJson<{ attempts: AttemptRecord[] }>(env, `/tasks/${task.id}/attempts`)).attempts[0]!;

  // Drain with no successor. The encode completes mid-window; the result must
  // be confirmed exactly once by the same attempt, never lost.
  owner.kill("SIGTERM");
  const done = await waitForTerminal(env, task.id, 20000);
  check("the finished result is not lost", done.state === "succeeded", `state=${done.state} error=${done.error ?? ""}`);
  checkEqual("the finished work stayed on the original attempt", done.attempts, 1);
  checkEqual("the winner is the original attempt", done.result?.attemptId, firstAttempt.id);

  const attempts = await getJson<{ attempts: AttemptRecord[] }>(env, `/tasks/${task.id}/attempts`);
  checkEqual("there is exactly one attempt row", attempts.attempts.length, 1);
  checkEqual("that attempt is completed, not abandoned", attempts.attempts[0]?.status, "completed");
  const hstat = await getJson<{ handoffs: { accepted: number } }>(env, "/stats");
  checkEqual("no handoff was accepted", hstat.handoffs.accepted, 0);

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
    ["rolling handoff", scenarioRollingHandoff],
    ["manual handoff credentials", scenarioManualHandoffCredentials],
    ["handoff across restart", scenarioHandoffAcrossRestart],
    ["handoff no successor", scenarioHandoffNoSuccessor],
    ["handoff finished-work", scenarioHandoffFinishedWorkNotLost],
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
