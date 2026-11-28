/**
 * Standalone transcode fixture. Launched by channel-guard as a separate
 * process, inheriting the guard's process group, so that killing the group
 * kills this too.
 *
 * Modes:
 *   normal — "encode" for TQ_DURATION_MS, write result.json, exit 0
 *   hang   — block forever (SIGTERM/SIGINT ignored) to model a wedged encoder
 *   fail   — write an error, exit 1
 * If TQ_ATTEMPT_NO is in TQ_HANG_ON_ATTEMPTS, the attempt hangs regardless.
 *
 * Progress is appended to the fixture journal so tests can prove a process was
 * really running (and really killed) independently of the queue database.
 */
import fs from "node:fs";
import path from "node:path";
import { createHash } from "node:crypto";

function envNum(name: string, fallback: number): number {
  const raw = process.env[name];
  if (raw === undefined || raw === "") return fallback;
  const n = Number(raw);
  return Number.isFinite(n) ? n : fallback;
}

const modeEnv = process.env.TQ_MODE ?? "normal";
const attemptNo = envNum("TQ_ATTEMPT_NO", 1);
let hangOn: number[] = [];
try {
  hangOn = JSON.parse(process.env.TQ_HANG_ON_ATTEMPTS ?? "[]") as number[];
} catch {
  hangOn = [];
}
const mode = hangOn.includes(attemptNo) ? "hang" : modeEnv;
const durationMs = envNum("TQ_DURATION_MS", 300);
const attemptId = process.env.TQ_ATTEMPT_ID ?? "unknown";
const clipId = process.env.TQ_CLIP_ID ?? "clip";
const profile = process.env.TQ_PROFILE ?? "h264-720p";
const seat = envNum("TQ_SEAT", 0);
const workDir = process.env.TQ_WORK_DIR ?? path.join(process.cwd(), ".job");
// The work directory must exist before any output is written; a guard that
// forgot to hand us TQ_WORK_DIR must not crash on the missing fallback path.
fs.mkdirSync(workDir, { recursive: true });
const journal = process.env.TQ_FIXTURE_JOURNAL;

function journalWrite(event: string, extra: Record<string, unknown> = {}): void {
  if (!journal) return;
  let pgid: number | null = null;
  try {
    const stat = fs.readFileSync(`/proc/${process.pid}/stat`, "utf8");
    const rest = stat.slice(stat.lastIndexOf(")") + 2).trim().split(/\s+/);
    pgid = Number(rest[2]);
  } catch {
    pgid = null;
  }
  const line = JSON.stringify({
    at: Date.now(),
    event,
    mode,
    attemptId,
    attemptNo,
    pid: process.pid,
    ppid: process.ppid,
    pgid,
    seat,
    ...extra,
  });
  try {
    fs.appendFileSync(journal, line + "\n");
  } catch {
    /* journaling must never change behavior */
  }
}

function writeJson(file: string, body: unknown): void {
  fs.mkdirSync(path.dirname(file), { recursive: true });
  const tmp = `${file}.${process.pid}.tmp`;
  fs.writeFileSync(tmp, JSON.stringify(body, null, 2));
  fs.renameSync(tmp, file);
}

journalWrite("transcode.started");

// Safety net: if the guard dies without taking us down (e.g. it is SIGKILLed
// alone rather than as a group), a normal transcode must not linger as an
// orphan. A hanging transcode keeps its channel, which is exactly the failure
// mode the queue's lease reaper is built to clean up.
const guardPid = process.ppid;
setInterval(() => {
  if (process.ppid !== guardPid) {
    journalWrite("transcode.orphaned");
    process.exit(1);
  }
}, 500).unref();

if (mode === "hang") {
  // Refuse SIGTERM to model an encoder that is truly wedged. Only SIGKILL
  // (or killing the whole process group) can free the channel.
  process.on("SIGTERM", () => journalWrite("transcode.sigterm_ignored"));
  process.on("SIGINT", () => journalWrite("transcode.sigint_ignored"));
  journalWrite("transcode.hanging");
  // Keep the event loop alive with a timer no one clears.
  setInterval(() => journalWrite("transcode.still_hanging"), 1000);
} else if (mode === "fail") {
  journalWrite("transcode.failed", { reason: "simulated encoder failure" });
  writeJson(path.join(workDir, "result.json"), { error: "simulated encoder failure" });
  process.stderr.write("transcode fixture: simulated encoder failure\n");
  process.exit(1);
} else {
  const started = Date.now();
  const timer = setInterval(() => {
    journalWrite("transcode.heartbeat", { elapsedMs: Date.now() - started });
  }, Math.max(50, Math.min(250, Math.floor(durationMs / 4))));
  setTimeout(() => {
    clearInterval(timer);
    const elapsed = Date.now() - started;
    // Deterministic pseudo-output derived from stable inputs.
    const frames = Math.max(1, Math.round((elapsed / 1000) * 24));
    const bytes = frames * 1024 + profile.length * 7;
    const checksum = createHash("sha256")
      .update(`${attemptId}:${clipId}:${profile}:${frames}:${bytes}`)
      .digest("hex");
    const outputPath = path.join(workDir, `${clipId}.${profile}.mp4`);
    fs.writeFileSync(outputPath, `simulated output for ${clipId}\n`);
    const result = {
      outputPath,
      checksum,
      frames,
      bytes,
      clipId,
      profile,
      attemptNo,
      attemptId,
      workerId: process.env.TQ_WORKER_ID ?? "unknown",
      simulatedDurationMs: elapsed,
      completedAt: Date.now(),
    };
    writeJson(path.join(workDir, "result.json"), result);
    journalWrite("transcode.completed", { frames, bytes, elapsedMs: elapsed });
    process.exit(0);
  }, durationMs);
  journalWrite("transcode.encoding", { durationMs });
}
