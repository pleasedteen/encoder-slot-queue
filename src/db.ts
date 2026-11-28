import { DatabaseSync, type SQLOutputValue } from "node:sqlite";
import { createHash, randomBytes, randomUUID } from "node:crypto";
import fs from "node:fs";
import path from "node:path";
import type {
  AttemptRecord,
  AttemptStatus,
  QueueStats,
  SimulationSpec,
  TaskInput,
  TaskRecord,
  TaskState,
  TranscodeResult,
  AttemptStats,
} from "./types.js";

const SCHEMA_VERSION = 3;

const TASK_STATES: TaskState[] = ["queued", "running", "succeeded", "failed", "cancelled"];
const ATTEMPT_STATUSES: AttemptStatus[] = [
  "running",
  "reclaiming",
  "completed",
  "failed",
  "abandoned",
];

function asString(v: SQLOutputValue | undefined): string | null {
  return typeof v === "string" ? v : null;
}
function asNumber(v: SQLOutputValue | undefined): number | null {
  return typeof v === "number" ? v : typeof v === "bigint" ? Number(v) : null;
}
function parseJson<T>(raw: string | null): T | null {
  if (raw === null) return null;
  return JSON.parse(raw) as T;
}

function hashToken(token: string): string {
  return createHash("sha256").update(token).digest("hex");
}

export function newId(prefix: string): string {
  return `${prefix}_${randomUUID()}`;
}

export class StoreError extends Error {
  constructor(
    readonly code:
      | "not_found"
      | "lease_invalid"
      | "attempt_not_current"
      | "invalid_state"
      | "conflict"
      | "max_attempts",
    message: string,
    readonly httpStatus = 409,
  ) {
    super(message);
    this.name = "StoreError";
  }
}

export interface Claimed {
  task: TaskRecord;
  attempt: AttemptRecord;
  leaseToken: string;
}

export interface StoreOptions {
  taskLeaseTtlMs: number;
  maxTaskAttempts: number;
}

interface TaskRow {
  id: string;
  clipId: string;
  source: string;
  profile: string;
  simulation: string;
  state: TaskState;
  attempts: number;
  attemptSeq: number;
  maxAttempts: number;
  currentAttemptId: string | null;
  result: string | null;
  error: string | null;
  winnerAttemptId: string | null;
  clientRequestId: string | null;
  createdAt: number;
  updatedAt: number;
  finishedAt: number | null;
}

interface AttemptRow {
  id: string;
  taskId: string;
  attemptNo: number;
  workerId: string;
  leaseExpiresAt: number;
  status: AttemptStatus;
  seat: number | null;
  seatScope: string | null;
  pid: number | null;
  pgid: number | null;
  pidStart: string | null;
  seatPid: number | null;
  seatPidStart: string | null;
  fixturePid: number | null;
  fixturePidStart: string | null;
  reclaimKillAt: number | null;
  reclaimUpdatedAt: number | null;
  startedAt: number | null;
  endedAt: number | null;
  heartbeatAt: number | null;
  result: string | null;
  error: string | null;
  createdAt: number;
}

const TASK_COLUMNS = `
  id, clip_id AS clipId, source, profile, simulation, state, attempts,
  attempt_seq AS attemptSeq, max_attempts AS maxAttempts,
  current_attempt_id AS currentAttemptId, result, error,
  winner_attempt_id AS winnerAttemptId, client_request_id AS clientRequestId,
  created_at AS createdAt, updated_at AS updatedAt, finished_at AS finishedAt`;

const ATTEMPT_COLUMNS = `
  id, task_id AS taskId, attempt_no AS attemptNo, worker_id AS workerId,
  lease_expires_at AS leaseExpiresAt, status, seat, seat_scope AS seatScope,
  pid, pgid, pid_start AS pidStart, seat_pid AS seatPid,
  seat_pid_start AS seatPidStart, fixture_pid AS fixturePid,
  fixture_pid_start AS fixturePidStart, reclaim_kill_at AS reclaimKillAt,
  reclaim_updated_at AS reclaimUpdatedAt, started_at AS startedAt,
  ended_at AS endedAt, heartbeat_at AS heartbeatAt, result, error,
  created_at AS createdAt`;

function toTaskRecord(row: TaskRow): TaskRecord {
  return {
    id: row.id,
    clipId: row.clipId,
    source: row.source,
    profile: row.profile,
    simulation: parseJson<SimulationSpec>(row.simulation) ?? {},
    state: row.state,
    attempts: row.attempts,
    attemptSeq: row.attemptSeq,
    maxAttempts: row.maxAttempts,
    currentAttemptId: row.currentAttemptId,
    lastWorkerId: null,
    result: parseJson<TranscodeResult>(row.result),
    error: row.error,
    winnerAttemptId: row.winnerAttemptId,
    clientRequestId: row.clientRequestId,
    createdAt: row.createdAt,
    updatedAt: row.updatedAt,
    finishedAt: row.finishedAt,
  };
}

function toAttemptRecord(row: AttemptRow): AttemptRecord {
  return {
    id: row.id,
    taskId: row.taskId,
    attemptNo: row.attemptNo,
    workerId: row.workerId,
    status: row.status,
    leaseExpiresAt: row.leaseExpiresAt,
    seat: row.seat,
    pid: row.pid,
    pgid: row.pgid,
    pidStart: row.pidStart,
    seatPid: row.seatPid,
    seatPidStart: row.seatPidStart,
    fixturePid: row.fixturePid,
    fixturePidStart: row.fixturePidStart,
    reclaimKillAt: row.reclaimKillAt,
    reclaimUpdatedAt: row.reclaimUpdatedAt,
    startedAt: row.startedAt,
    endedAt: row.endedAt,
    heartbeatAt: row.heartbeatAt,
    result: parseJson<TranscodeResult>(row.result),
    error: row.error,
    createdAt: row.createdAt,
  };
}

export interface ReclaimTarget {
  attemptId: string;
  taskId: string;
  attemptNo: number;
  workerId: string;
  seat: number | null;
  pgid: number | null;
  pid: number | null;
  pidStart: string | null;
  fixturePid: number | null;
  fixturePidStart: string | null;
  reclaimKillAt: number | null;
  reclaimUpdatedAt: number | null;
  taskRequeued: boolean;
  taskFailed: boolean;
}

export class Store {
  readonly db: DatabaseSync;
  private readonly options: StoreOptions;

  constructor(dbPath: string, options: StoreOptions) {
    fs.mkdirSync(path.dirname(dbPath), { recursive: true });
    this.options = options;
    this.db = new DatabaseSync(dbPath, { timeout: 5000 });
    this.db.exec(`
      PRAGMA journal_mode = WAL;
      PRAGMA synchronous = FULL;
      PRAGMA busy_timeout = 5000;
      PRAGMA foreign_keys = ON;
      PRAGMA wal_autocheckpoint = 256;
    `);
    this.migrate();
  }

  close(): void {
    this.db.close();
  }

  private migrate(): void {
    const version = asNumber(
      this.db.prepare("PRAGMA user_version").get()?.user_version as SQLOutputValue,
    ) ?? 0;
    if (version >= SCHEMA_VERSION) return;

    if (version === 1) {
      // v2 added `attempt_seq` and `current_attempt_id`. Rebuild attempt history
      // pointers from existing rows so queued/running work remains claimable.
      const cols = (this.db.prepare("PRAGMA table_info(tasks)").all() as unknown as {
        name: string;
      }[]).map((c) => c.name);
      this.tx(() => {
        if (!cols.includes("attempt_seq")) {
          this.db.exec("ALTER TABLE tasks ADD COLUMN attempt_seq INTEGER NOT NULL DEFAULT 0");
        }
        if (!cols.includes("current_attempt_id")) {
          this.db.exec("ALTER TABLE tasks ADD COLUMN current_attempt_id TEXT");
        }
        this.db.exec(`
          UPDATE tasks SET attempt_seq = COALESCE(
            (SELECT MAX(attempt_no) FROM attempts WHERE attempts.task_id = tasks.id), 0);
          UPDATE tasks SET current_attempt_id = (
            SELECT id FROM attempts
            WHERE attempts.task_id = tasks.id AND attempts.status = 'running'
            ORDER BY attempt_no DESC LIMIT 1)
          WHERE state = 'running';
        `);
        this.db.exec("PRAGMA user_version = 2");
      });
      if (SCHEMA_VERSION < 3) return;
    }

    if (version === 1 || version === 2) {
      // v3 adds the two-phase reclaim bookkeeping: the durable identity of the
      // fixture process (so a guard killed alone can still be reaped) and the
      // reclaim-phase timestamps that make the grace window survive restarts.
      const cols = (this.db.prepare("PRAGMA table_info(attempts)").all() as unknown as {
        name: string;
      }[]).map((c) => c.name);
      this.tx(() => {
        if (!cols.includes("fixture_pid")) {
          this.db.exec("ALTER TABLE attempts ADD COLUMN fixture_pid INTEGER");
        }
        if (!cols.includes("fixture_pid_start")) {
          this.db.exec("ALTER TABLE attempts ADD COLUMN fixture_pid_start TEXT");
        }
        if (!cols.includes("reclaim_kill_at")) {
          this.db.exec("ALTER TABLE attempts ADD COLUMN reclaim_kill_at INTEGER");
        }
        if (!cols.includes("reclaim_updated_at")) {
          this.db.exec("ALTER TABLE attempts ADD COLUMN reclaim_updated_at INTEGER");
        }
        this.db.exec("PRAGMA user_version = 3");
      });
      // An older database has its tables already; the fresh CREATE TABLE below
      // is only for version 0.
      return;
    }

    this.db.exec(`
      CREATE TABLE IF NOT EXISTS tasks (
        id TEXT PRIMARY KEY,
        clip_id TEXT NOT NULL,
        source TEXT NOT NULL,
        profile TEXT NOT NULL,
        simulation TEXT NOT NULL,
        state TEXT NOT NULL CHECK (state IN (${TASK_STATES.map((s) => `'${s}'`).join(",")})),
        attempts INTEGER NOT NULL DEFAULT 0,
        attempt_seq INTEGER NOT NULL DEFAULT 0,
        max_attempts INTEGER NOT NULL,
        current_attempt_id TEXT,
        result TEXT,
        error TEXT,
        winner_attempt_id TEXT,
        client_request_id TEXT UNIQUE,
        created_at INTEGER NOT NULL,
        updated_at INTEGER NOT NULL,
        finished_at INTEGER
      );

      CREATE INDEX IF NOT EXISTS idx_tasks_state_created ON tasks(state, created_at);

      CREATE TABLE IF NOT EXISTS attempts (
        id TEXT PRIMARY KEY,
        task_id TEXT NOT NULL REFERENCES tasks(id) ON DELETE CASCADE,
        attempt_no INTEGER NOT NULL,
        worker_id TEXT NOT NULL,
        lease_token_hash TEXT NOT NULL,
        lease_expires_at INTEGER NOT NULL,
        status TEXT NOT NULL CHECK (status IN (${ATTEMPT_STATUSES.map((s) => `'${s}'`).join(",")})),
        seat INTEGER,
        seat_scope TEXT,
        pid INTEGER,
        pgid INTEGER,
        pid_start TEXT,
        seat_pid INTEGER,
        seat_pid_start TEXT,
        fixture_pid INTEGER,
        fixture_pid_start TEXT,
        reclaim_kill_at INTEGER,
        reclaim_updated_at INTEGER,
        started_at INTEGER,
        ended_at INTEGER,
        heartbeat_at INTEGER,
        result TEXT,
        error TEXT,
        created_at INTEGER NOT NULL,
        UNIQUE (task_id, attempt_no)
      );

      CREATE INDEX IF NOT EXISTS idx_attempts_status ON attempts(status);
      CREATE INDEX IF NOT EXISTS idx_attempts_task ON attempts(task_id);
      CREATE INDEX IF NOT EXISTS idx_attempts_lease ON attempts(status, lease_expires_at);

      CREATE TABLE IF NOT EXISTS events (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        at INTEGER NOT NULL,
        kind TEXT NOT NULL,
        task_id TEXT,
        attempt_id TEXT,
        worker_id TEXT,
        detail TEXT
      );
      CREATE INDEX IF NOT EXISTS idx_events_task ON events(task_id, id);

      CREATE TABLE IF NOT EXISTS meta (
        key TEXT PRIMARY KEY,
        value TEXT NOT NULL
      );

      PRAGMA user_version = ${SCHEMA_VERSION};
    `);
    this.db.exec("SELECT 1");
  }

  private tx<T>(fn: () => T): T {
    this.db.exec("BEGIN IMMEDIATE");
    try {
      const result = fn();
      this.db.exec("COMMIT");
      return result;
    } catch (err) {
      try {
        this.db.exec("ROLLBACK");
      } catch {
        /* ignore rollback failure; original error wins */
      }
      throw err;
    }
  }

  private event(
    kind: string,
    taskId: string | null,
    attemptId: string | null,
    workerId: string | null,
    detail?: unknown,
    at = Date.now(),
  ): void {
    this.db
      .prepare(`INSERT INTO events (at, kind, task_id, attempt_id, worker_id, detail)
                VALUES (?, ?, ?, ?, ?, ?)`)
      .run(at, kind, taskId, attemptId, workerId, detail === undefined ? null : JSON.stringify(detail));
  }

  createTask(input: TaskInput, now = Date.now()): { task: TaskRecord; created: boolean } {
    const maxAttempts = Math.max(1, Math.min(10, input.maxAttempts ?? this.options.maxTaskAttempts));
    const simulation: SimulationSpec = input.simulation ?? {};
    const id = newId("task");
    const clipId = input.clipId ?? id;
    const profile = input.profile ?? "h264-720p";
    if (input.clientRequestId) {
      const existing = this.db
        .prepare(`SELECT ${TASK_COLUMNS} FROM tasks WHERE client_request_id = ?`)
        .get(input.clientRequestId) as unknown as TaskRow | undefined;
      if (existing) return { task: toTaskRecord(existing), created: false };
    }
    try {
      this.tx(() => {
        this.db
          .prepare(
            `INSERT INTO tasks (id, clip_id, source, profile, simulation, state, attempts,
               max_attempts, client_request_id, created_at, updated_at)
             VALUES (?, ?, ?, ?, ?, 'queued', 0, ?, ?, ?, ?)`,
          )
          .run(
            id,
            clipId,
            input.source,
            profile,
            JSON.stringify(simulation),
            maxAttempts,
            input.clientRequestId ?? null,
            now,
            now,
          );
        this.event("task_submitted", id, null, null, { source: input.source, profile }, now);
      });
    } catch (err) {
      if (input.clientRequestId && /UNIQUE/i.test(String((err as Error).message))) {
        const existing = this.db
          .prepare(`SELECT ${TASK_COLUMNS} FROM tasks WHERE client_request_id = ?`)
          .get(input.clientRequestId) as unknown as TaskRow;
        return { task: toTaskRecord(existing), created: false };
      }
      throw err;
    }
    return { task: this.getTask(id)!, created: true };
  }

  getTask(id: string): TaskRecord | undefined {
    const row = this.db.prepare(`SELECT ${TASK_COLUMNS} FROM tasks WHERE id = ?`).get(id) as unknown as
      | TaskRow
      | undefined;
    if (!row) return undefined;
    const record = toTaskRecord(row);
    const last = this.db
      .prepare(
        `SELECT worker_id AS workerId FROM attempts WHERE task_id = ? ORDER BY attempt_no DESC LIMIT 1`,
      )
      .get(id) as unknown as { workerId: string } | undefined;
    record.lastWorkerId = last?.workerId ?? null;
    return record;
  }

  listTasks(limit: number, state?: TaskState): TaskRecord[] {
    const rows = (
      state
        ? this.db
            .prepare(
              `SELECT ${TASK_COLUMNS} FROM tasks WHERE state = ? ORDER BY created_at DESC LIMIT ?`,
            )
            .all(state, limit)
        : this.db
            .prepare(`SELECT ${TASK_COLUMNS} FROM tasks ORDER BY created_at DESC LIMIT ?`)
            .all(limit)
    ) as unknown as TaskRow[];
    return rows.map(toTaskRecord);
  }

  listAttempts(taskId: string): AttemptRecord[] {
    const rows = this.db
      .prepare(`SELECT ${ATTEMPT_COLUMNS} FROM attempts WHERE task_id = ? ORDER BY attempt_no ASC`)
      .all(taskId) as unknown as AttemptRow[];
    return rows.map(toAttemptRecord);
  }

  getAttempt(id: string): AttemptRecord | undefined {
    const row = this.db
      .prepare(`SELECT ${ATTEMPT_COLUMNS} FROM attempts WHERE id = ?`)
      .get(id) as unknown as AttemptRow | undefined;
    return row ? toAttemptRecord(row) : undefined;
  }

  /**
   * Atomically move the oldest queued task to running and mint a lease.
   * The caller must already have decided that a channel is available; this method
   * is synchronous, so with a single service process it cannot interleave.
   */
  claim(workerId: string, now = Date.now()): Claimed | null {
    return this.tx(() => {
      const row = this.db
        .prepare(
          `SELECT ${TASK_COLUMNS} FROM tasks WHERE state = 'queued'
           ORDER BY created_at ASC, rowid ASC LIMIT 1`,
        )
        .get() as unknown as TaskRow | undefined;
      if (!row) return null;
      if (row.attempts >= row.maxAttempts) {
        this.db
          .prepare(
            `UPDATE tasks SET state = 'failed', error = ?, finished_at = ?, updated_at = ?
             WHERE id = ? AND state = 'queued'`,
          )
          .run("attempt budget exhausted", now, now, row.id);
        this.event("task_failed", row.id, null, null, { reason: "attempt budget exhausted" }, now);
        return null;
      }
      // Attempt numbers are never reused, even when an attempt is released
      // before consuming budget: the (task_id, attempt_no) key stays unique.
      const attemptNo = row.attemptSeq + 1;
      const attemptId = newId("att");
      const leaseToken = randomBytes(32).toString("hex");
      const leaseExpiresAt = now + this.options.taskLeaseTtlMs;
      this.db
        .prepare(
          `INSERT INTO attempts (id, task_id, attempt_no, worker_id, lease_token_hash,
             lease_expires_at, status, started_at, heartbeat_at, created_at)
           VALUES (?, ?, ?, ?, ?, ?, 'running', ?, ?, ?)`,
        )
        .run(attemptId, row.id, attemptNo, workerId, hashToken(leaseToken), leaseExpiresAt, now, now, now);
      this.db
        .prepare(
          `UPDATE tasks SET state = 'running', attempts = attempts + 1, attempt_seq = ?,
             current_attempt_id = ?, updated_at = ?, error = NULL,
             winner_attempt_id = NULL WHERE id = ?`,
        )
        .run(attemptNo, attemptId, now, row.id);
      this.event("attempt_claimed", row.id, attemptId, workerId, { attemptNo }, now);
      const task = this.getTask(row.id)!;
      const attempt = this.getAttempt(attemptId)!;
      return { task, attempt, leaseToken };
    });
  }

  private validateLease(attemptId: string, leaseToken: string, now: number): AttemptRow {
    const row = this.db
      .prepare(`SELECT ${ATTEMPT_COLUMNS} FROM attempts WHERE id = ?`)
      .get(attemptId) as unknown as AttemptRow | undefined;
    if (!row) throw new StoreError("not_found", `attempt ${attemptId} not found`, 404);
    const tokenRow = this.db
      .prepare(`SELECT lease_token_hash AS h FROM attempts WHERE id = ?`)
      .get(attemptId) as unknown as { h: string };
    if (tokenRow.h !== hashToken(leaseToken)) {
      throw new StoreError("lease_invalid", "lease token does not match this attempt", 409);
    }
    if (row.status !== "running") {
      throw new StoreError("lease_invalid", `attempt is ${row.status}, lease is no longer active`, 409);
    }
    if (row.leaseExpiresAt <= now) {
      throw new StoreError("lease_invalid", "lease has expired", 409);
    }
    return row;
  }

  leaseStatus(attemptId: string, leaseToken: string, now = Date.now()): {
    valid: boolean;
    status: AttemptStatus | null;
    leaseExpiresAt: number | null;
    taskState: TaskState | null;
  } {
    const row = this.db
      .prepare(`SELECT lease_token_hash AS h, status, lease_expires_at AS exp, task_id AS tid
                FROM attempts WHERE id = ?`)
      .get(attemptId) as unknown as
      | { h: string; status: AttemptStatus; exp: number; tid: string }
      | undefined;
    if (!row) return { valid: false, status: null, leaseExpiresAt: null, taskState: null };
    const task = this.db
      .prepare(`SELECT state FROM tasks WHERE id = ?`)
      .get(row.tid) as unknown as { state: TaskState } | undefined;
    const valid =
      row.h === hashToken(leaseToken) && row.status === "running" && row.exp > now;
    return {
      valid,
      status: row.status,
      leaseExpiresAt: row.exp,
      taskState: task?.state ?? null,
    };
  }

  heartbeat(attemptId: string, leaseToken: string, now = Date.now()): number {
    return this.tx(() => {
      this.validateLease(attemptId, leaseToken, now);
      const expires = now + this.options.taskLeaseTtlMs;
      this.db
        .prepare(`UPDATE attempts SET lease_expires_at = ?, heartbeat_at = ? WHERE id = ?`)
        .run(expires, now, attemptId);
      return expires;
    });
  }

  /** Register the supervising process group before it can hold a channel. */
  registerProc(
    attemptId: string,
    leaseToken: string,
    info: { pid: number; pgid: number; pidStart: string },
    now = Date.now(),
  ): void {
    this.tx(() => {
      this.validateLease(attemptId, leaseToken, now);
      this.db
        .prepare(`UPDATE attempts SET pid = ?, pgid = ?, pid_start = ? WHERE id = ?`)
        .run(info.pid, info.pgid, info.pidStart, attemptId);
      this.event("proc_registered", null, attemptId, null, info, now);
    });
  }

  /** Record the actual channel seat held by the transcode process. */
  registerSeat(
    attemptId: string,
    leaseToken: string,
    info: { seat: number; scope: string; pid: number; pidStart: string },
    now = Date.now(),
  ): void {
    this.tx(() => {
      const row = this.validateLease(attemptId, leaseToken, now);
      this.db
        .prepare(
          `UPDATE attempts SET seat = ?, seat_scope = ?, seat_pid = ?, seat_pid_start = ?,
             status = 'running', started_at = COALESCE(started_at, ?) WHERE id = ?`,
        )
        .run(info.seat, info.scope, info.pid, info.pidStart, now, attemptId);
      this.event("seat_acquired", row.taskId, attemptId, row.workerId, {
        seat: info.seat,
        pid: info.pid,
      }, now);
    });
  }

  /**
   * Durably record the fixture process spawned by the guard. This survives a
   * guard-only SIGKILL (the guard cannot deregister anything): the reaper can
   * then verify and kill the orphaned fixture by its own kernel start time.
   */
  registerFixture(
    attemptId: string,
    leaseToken: string,
    info: { pid: number; pidStart: string },
    now = Date.now(),
  ): void {
    this.tx(() => {
      const row = this.validateLease(attemptId, leaseToken, now);
      this.db
        .prepare(`UPDATE attempts SET fixture_pid = ?, fixture_pid_start = ? WHERE id = ?`)
        .run(info.pid, info.pidStart, attemptId);
      this.event("fixture_registered", row.taskId, attemptId, row.workerId, {
        fixturePid: info.pid,
      }, now);
    });
  }

  /** Finalize an attempt: only a live lease on the current attempt of a running task may win. */
  complete(
    attemptId: string,
    leaseToken: string,
    result: Omit<TranscodeResult, "attemptId" | "attemptNo" | "workerId" | "completedAt">,
    now = Date.now(),
  ): TaskRecord {
    return this.tx(() => {
      const row = this.validateLease(attemptId, leaseToken, now);
      const task = this.db
        .prepare(
          `SELECT id, state, current_attempt_id AS currentAttemptId FROM tasks WHERE id = ?`,
        )
        .get(row.taskId) as unknown as {
        id: string;
        state: TaskState;
        currentAttemptId: string | null;
      };
      if (task.state !== "running") {
        throw new StoreError("invalid_state", `task is ${task.state}; cannot complete`, 409);
      }
      if (task.currentAttemptId !== attemptId) {
        throw new StoreError(
          "attempt_not_current",
          `attempt ${attemptId} is not the current attempt (current: ${task.currentAttemptId})`,
          409,
        );
      }
      const full: TranscodeResult = {
        ...result,
        attemptId,
        attemptNo: row.attemptNo,
        workerId: row.workerId,
        completedAt: now,
      };
      this.db
        .prepare(
          `UPDATE attempts SET status = 'completed', result = ?, ended_at = ?,
             lease_expires_at = ? WHERE id = ?`,
        )
        .run(JSON.stringify(full), now, now, attemptId);
      this.db
        .prepare(
          `UPDATE tasks SET state = 'succeeded', result = ?, error = NULL,
             current_attempt_id = NULL, winner_attempt_id = ?, finished_at = ?,
             updated_at = ? WHERE id = ?`,
        )
        .run(JSON.stringify(full), attemptId, now, now, row.taskId);
      this.event("task_succeeded", row.taskId, attemptId, row.workerId, {
        attemptNo: row.attemptNo,
      }, now);
      return this.getTask(row.taskId)!;
    });
  }

  failAttempt(
    attemptId: string,
    leaseToken: string,
    error: string,
    now = Date.now(),
  ): TaskRecord {
    return this.tx(() => {
      const row = this.validateLease(attemptId, leaseToken, now);
      const task = this.db
        .prepare(`SELECT state, current_attempt_id AS currentAttemptId FROM tasks WHERE id = ?`)
        .get(row.taskId) as unknown as { state: TaskState; currentAttemptId: string | null };
      if (task.state !== "running" || task.currentAttemptId !== attemptId) {
        throw new StoreError("attempt_not_current", "attempt is no longer current", 409);
      }
      this.db
        .prepare(
          `UPDATE attempts SET status = 'failed', error = ?, ended_at = ?,
             lease_expires_at = ? WHERE id = ?`,
        )
        .run(error, now, now, attemptId);
      this.db
        .prepare(
          `UPDATE tasks SET state = 'failed', error = ?, current_attempt_id = NULL,
             finished_at = ?, updated_at = ? WHERE id = ?`,
        )
        .run(error, now, now, row.taskId);
      this.event("task_failed", row.taskId, attemptId, row.workerId, { error }, now);
      return this.getTask(row.taskId)!;
    });
  }

  /** Give the task back without consuming an attempt (e.g. no channel ever acquired). */
  release(
    attemptId: string,
    leaseToken: string,
    reason: string,
    now = Date.now(),
  ): TaskRecord {
    return this.tx(() => {
      const row = this.validateLease(attemptId, leaseToken, now);
      const task = this.db
        .prepare(`SELECT state, current_attempt_id AS currentAttemptId FROM tasks WHERE id = ?`)
        .get(row.taskId) as unknown as { state: TaskState; currentAttemptId: string | null };
      if (task.state !== "running" || task.currentAttemptId !== attemptId) {
        throw new StoreError("attempt_not_current", "attempt is no longer current", 409);
      }
      this.db
        .prepare(
          `UPDATE attempts SET status = 'abandoned', error = ?, ended_at = ?,
             lease_expires_at = ? WHERE id = ?`,
        )
        .run(reason, now, now, attemptId);
      // Releasing before a channel was taken returns budget and the task.
      this.db
        .prepare(
          `UPDATE tasks SET state = 'queued', attempts = MAX(0, attempts - 1),
             current_attempt_id = NULL, updated_at = ? WHERE id = ?`,
        )
        .run(now, row.taskId);
      this.event("attempt_released", row.taskId, attemptId, row.workerId, { reason }, now);
      return this.getTask(row.taskId)!;
    });
  }

  /** Cancel a task that has not started. Running tasks are left to their lease. */
  cancel(taskId: string, now = Date.now()): TaskRecord | null {
    return this.tx(() => {
      const row = this.db
        .prepare(`SELECT state FROM tasks WHERE id = ?`)
        .get(taskId) as unknown as { state: TaskState } | undefined;
      if (!row) return null;
      if (row.state === "queued") {
        this.db
          .prepare(
            `UPDATE tasks SET state = 'cancelled', current_attempt_id = NULL,
               finished_at = ?, updated_at = ? WHERE id = ? AND state = 'queued'`,
          )
          .run(now, now, taskId);
        this.event("task_cancelled", taskId, null, null, undefined, now);
      }
      return this.getTask(taskId)!;
    });
  }

  /**
   * Phase 1 of reclaim. Every attempt whose lease has lapsed is moved from
   * `running` to the durable `reclaiming` state. From that instant the old
   * attempt can no longer heartbeat or complete (its lease is over), but the
   * task is NOT re-queued yet: its channel stays accounted as busy until every
   * process of the old attempt has been verified dead (see
   * finalizeReclaimed). A service crash at any point resumes here on restart
   * because the transition is committed before any signal is sent.
   */
  markReclaiming(now: number): ReclaimTarget[] {
    const expired = this.db
      .prepare(
        `SELECT id FROM attempts WHERE status = 'running' AND lease_expires_at <= ?`,
      )
      .all(now) as unknown as { id: string }[];
    const targets: ReclaimTarget[] = [];
    for (const row of expired) {
      const moved = this.tx(() => {
        const fresh = this.db
          .prepare(
            `SELECT status, lease_expires_at AS exp FROM attempts WHERE id = ?`,
          )
          .get(row.id) as unknown as { status: AttemptStatus; exp: number } | undefined;
        if (!fresh || fresh.status !== "running" || fresh.exp > now) return false;
        this.db
          .prepare(
            `UPDATE attempts SET status = 'reclaiming', reclaim_updated_at = ?,
               reclaim_kill_at = NULL WHERE id = ?`,
          )
          .run(now, row.id);
        const a = this.db
          .prepare(
            `SELECT task_id AS taskId, attempt_no AS attemptNo, worker_id AS workerId
             FROM attempts WHERE id = ?`,
          )
          .get(row.id) as unknown as { taskId: string; attemptNo: number; workerId: string };
        this.event("attempt_reclaiming", a.taskId, row.id, a.workerId, {
          attemptNo: a.attemptNo,
        }, now);
        return true;
      });
      if (moved) {
        const target = this.getReclaimTarget(row.id);
        if (target) targets.push(target);
      }
    }
    return targets;
  }

  /** All attempts still being reaped, including those found after a restart. */
  listReclaiming(): ReclaimTarget[] {
    const rows = this.db
      .prepare(`SELECT id FROM attempts WHERE status = 'reclaiming'`)
      .all() as unknown as { id: string }[];
    const targets: ReclaimTarget[] = [];
    for (const row of rows) {
      const target = this.getReclaimTarget(row.id);
      if (target) targets.push(target);
    }
    return targets;
  }

  getReclaimTarget(attemptId: string): ReclaimTarget | null {
    const row = this.db
      .prepare(
        `SELECT ${ATTEMPT_COLUMNS} FROM attempts WHERE id = ? AND status = 'reclaiming'`,
      )
      .get(attemptId) as unknown as AttemptRow | undefined;
    if (!row) return null;
    return {
      attemptId: row.id,
      taskId: row.taskId,
      attemptNo: row.attemptNo,
      workerId: row.workerId,
      seat: row.seat,
      pgid: row.pgid,
      pid: row.pid,
      pidStart: row.pidStart,
      fixturePid: row.fixturePid,
      fixturePidStart: row.fixturePidStart,
      reclaimKillAt: row.reclaimKillAt,
      reclaimUpdatedAt: row.reclaimUpdatedAt,
      // Only the attempt that still owns the task can requeue/fail it; the
      // decision itself is made atomically in finalizeReclaimed.
      taskRequeued: false,
      taskFailed: false,
    };
  }

  /** Persist that a kill signal has been sent (once per reclaim grace window). */
  markReclaimKill(attemptId: string, now: number): void {
    this.tx(() => {
      this.db
        .prepare(
          `UPDATE attempts SET reclaim_kill_at = COALESCE(reclaim_kill_at, ?),
             reclaim_updated_at = ? WHERE id = ? AND status = 'reclaiming'`,
        )
        .run(now, now, attemptId);
    });
  }

  /**
   * Phase 2 of reclaim. Called only after the caller has verified that the
   * attempt's process group and fixture process are both gone. The attempt is
   * closed as abandoned and, if it still owns the task, the task is requeued
   * (budget permitting) or failed — which is the first moment a new attempt for
   * the same channel may start.
   */
  finalizeReclaimed(attemptId: string, now: number): ReclaimTarget | null {
    return this.tx(() => {
      const row = this.db
        .prepare(`SELECT ${ATTEMPT_COLUMNS} FROM attempts WHERE id = ?`)
        .get(attemptId) as unknown as AttemptRow | undefined;
      if (!row || row.status !== "reclaiming") return null;
      this.db
        .prepare(
          `UPDATE attempts SET status = 'abandoned', ended_at = ?, lease_expires_at = ?,
             reclaim_updated_at = ?, error = ? WHERE id = ?`,
        )
        .run(now, now, now, "lease expired; reclaimed by queue after process exit", attemptId);
      const task = this.db
        .prepare(
          `SELECT state, attempts, max_attempts AS maxAttempts,
                  current_attempt_id AS currentAttemptId FROM tasks WHERE id = ?`,
        )
        .get(row.taskId) as unknown as {
        state: TaskState;
        attempts: number;
        maxAttempts: number;
        currentAttemptId: string | null;
      };
      let taskRequeued = false;
      let taskFailed = false;
      if (task.state === "running" && task.currentAttemptId === attemptId) {
        if (task.attempts >= task.maxAttempts) {
          this.db
            .prepare(
              `UPDATE tasks SET state = 'failed', error = ?, current_attempt_id = NULL,
                 finished_at = ?, updated_at = ? WHERE id = ?`,
            )
            .run("lease expired on final attempt", now, now, row.taskId);
          taskFailed = true;
        } else {
          this.db
            .prepare(
              `UPDATE tasks SET state = 'queued', current_attempt_id = NULL,
                 updated_at = ? WHERE id = ?`,
            )
            .run(now, row.taskId);
          taskRequeued = true;
        }
      }
      this.event("attempt_reclaimed", row.taskId, attemptId, row.workerId, {
        attemptNo: row.attemptNo,
        taskRequeued,
        taskFailed,
      }, now);
      return {
        attemptId,
        taskId: row.taskId,
        attemptNo: row.attemptNo,
        workerId: row.workerId,
        seat: row.seat,
        pgid: row.pgid,
        pid: row.pid,
        pidStart: row.pidStart,
        fixturePid: row.fixturePid,
        fixturePidStart: row.fixturePidStart,
        reclaimKillAt: row.reclaimKillAt,
        reclaimUpdatedAt: now,
        taskRequeued,
        taskFailed,
      } satisfies ReclaimTarget;
    });
  }

  /**
   * Reclaiming attempts that actually held a seat: their channel must stay
   * reserved until finalize, even though the kernel seat may already have been
   * released (e.g. the guard was killed alone while its fixture lingered).
   */
  reclaimingSeatedCount(): number {
    const row = this.db
      .prepare(
        `SELECT COUNT(*) AS n FROM attempts
         WHERE status = 'reclaiming' AND seat IS NOT NULL`,
      )
      .get() as unknown as { n: number };
    return Number(row.n);
  }

  queueStats(): QueueStats {
    const rows = this.db
      .prepare(`SELECT state, COUNT(*) AS n FROM tasks GROUP BY state`)
      .all() as unknown as { state: TaskState; n: number }[];
    const stats: QueueStats = { queued: 0, running: 0, succeeded: 0, failed: 0, cancelled: 0 };
    for (const row of rows) stats[row.state] = Number(row.n);
    return stats;
  }

  attemptStats(): AttemptStats {
    const rows = this.db
      .prepare(`SELECT status, COUNT(*) AS n FROM attempts GROUP BY status`)
      .all() as unknown as { status: AttemptStatus; n: number }[];
    const stats: AttemptStats = { inFlight: 0, completed: 0, abandoned: 0, failed: 0 };
    for (const row of rows) {
      const n = Number(row.n);
      if (row.status === "running" || row.status === "reclaiming") stats.inFlight += n;
      else if (row.status === "completed") stats.completed += n;
      else if (row.status === "abandoned") stats.abandoned += n;
      else if (row.status === "failed") stats.failed += n;
    }
    return stats;
  }

  /** Attempts that are committed to run but have not yet bound a channel slot. */
  attemptsWaitingForSeat(): number {
    const row = this.db
      .prepare(
        `SELECT COUNT(*) AS n FROM attempts
         WHERE status = 'running' AND seat IS NULL AND lease_expires_at > ?`,
      )
      .get(Date.now()) as unknown as { n: number };
    return Number(row.n);
  }

  countEvents(kind: string): number {
    const row = this.db
      .prepare(`SELECT COUNT(*) AS n FROM events WHERE kind = ?`)
      .get(kind) as unknown as { n: number };
    return Number(row.n);
  }

  eventsForTask(taskId: string, limit = 100): { at: number; kind: string; attemptId: string | null; workerId: string | null; detail: unknown }[] {
    const rows = this.db
      .prepare(
        `SELECT at, kind, attempt_id AS attemptId, worker_id AS workerId, detail
         FROM events WHERE task_id = ? ORDER BY id ASC LIMIT ?`,
      )
      .all(taskId, limit) as unknown as {
      at: number;
      kind: string;
      attemptId: string | null;
      workerId: string | null;
      detail: string | null;
    }[];
    return rows.map((r) => ({
      at: r.at,
      kind: r.kind,
      attemptId: r.attemptId,
      workerId: r.workerId,
      detail: parseJson<unknown>(r.detail),
    }));
  }

  totalAttempts(): number {
    const row = this.db.prepare(`SELECT COUNT(*) AS n FROM attempts`).get() as unknown as { n: number };
    return Number(row.n);
  }

  metaGet(key: string): string | null {
    const row = this.db.prepare(`SELECT value FROM meta WHERE key = ?`).get(key) as unknown as
      | { value: string }
      | undefined;
    return row?.value ?? null;
  }

  metaSet(key: string, value: string): void {
    this.db
      .prepare(
        `INSERT INTO meta (key, value) VALUES (?, ?)
         ON CONFLICT(key) DO UPDATE SET value = excluded.value`,
      )
      .run(key, value);
  }

  metaIncrement(key: string, by = 1): number {
    return this.tx(() => {
      const current = Number(this.metaGet(key) ?? "0");
      const next = current + by;
      this.metaSet(key, String(next));
      return next;
    });
  }
}
