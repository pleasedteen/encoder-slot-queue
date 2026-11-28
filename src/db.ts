import { DatabaseSync, type SQLOutputValue } from "node:sqlite";
import { createHash, createHmac, randomBytes, randomUUID } from "node:crypto";
import fs from "node:fs";
import path from "node:path";
import type {
  AttemptRecord,
  AttemptStatus,
  HandoffRecord,
  HandoffStatus,
  WorkerPresenceRecord,
  QueueStats,
  SimulationSpec,
  TaskInput,
  TaskRecord,
  TaskState,
  TranscodeResult,
  AttemptStats,
  HandoffStats,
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
const HANDOFF_STATUSES: HandoffStatus[] = ["pending", "accepted", "cancelled", "expired"];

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
      | "max_attempts"
      | "no_successor",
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
  /** Stable credential for the channel guard; survives lease handoffs. */
  guardToken: string;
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
  leaseOwner: string | null;
  leaseExpiresAt: number;
  status: AttemptStatus;
  seat: number | null;
  seatScope: string | null;
  pid: number | null;
  pgid: number | null;
  pidStart: string | null;
  seatPid: number | null;
  seatPidStart: string | null;
  startedAt: number | null;
  endedAt: number | null;
  heartbeatAt: number | null;
  result: string | null;
  error: string | null;
  createdAt: number;
}

interface HandoffRow {
  attempt_id: string;
  task_id: string;
  from_worker_id: string;
  target_worker_id: string | null;
  accepted_by: string | null;
  claim_nonce: string | null;
  status: HandoffStatus;
  created_at: number;
  expires_at: number;
  accepted_at: number | null;
}

const TASK_COLUMNS = `
  id, clip_id AS clipId, source, profile, simulation, state, attempts,
  attempt_seq AS attemptSeq, max_attempts AS maxAttempts,
  current_attempt_id AS currentAttemptId, result, error,
  winner_attempt_id AS winnerAttemptId, client_request_id AS clientRequestId,
  created_at AS createdAt, updated_at AS updatedAt, finished_at AS finishedAt`;

const ATTEMPT_COLUMNS = `
  id, task_id AS taskId, attempt_no AS attemptNo, worker_id AS workerId,
  lease_owner AS leaseOwner, lease_expires_at AS leaseExpiresAt,
  status, seat, seat_scope AS seatScope,
  pid, pgid, pid_start AS pidStart, seat_pid AS seatPid,
  seat_pid_start AS seatPidStart, started_at AS startedAt, ended_at AS endedAt,
  heartbeat_at AS heartbeatAt, result, error, created_at AS createdAt`;

const HANDOFF_COLUMNS = `
  attempt_id, task_id, from_worker_id, target_worker_id, accepted_by, claim_nonce,
  status, created_at, expires_at, accepted_at`;

function toHandoffRecord(row: HandoffRow): HandoffRecord {
  return {
    attemptId: row.attempt_id,
    taskId: row.task_id,
    fromWorkerId: row.from_worker_id,
    targetWorkerId: row.target_worker_id,
    status: row.status,
    createdAt: row.created_at,
    expiresAt: row.expires_at,
    acceptedAt: row.accepted_at,
    acceptedBy: row.accepted_by,
  };
}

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
    leaseOwner: row.leaseOwner,
    status: row.status,
    leaseExpiresAt: row.leaseExpiresAt,
    seat: row.seat,
    pid: row.pid,
    pgid: row.pgid,
    pidStart: row.pidStart,
    seatPid: row.seatPid,
    seatPidStart: row.seatPidStart,
    startedAt: row.startedAt,
    endedAt: row.endedAt,
    heartbeatAt: row.heartbeatAt,
    result: parseJson<TranscodeResult>(row.result),
    error: row.error,
    createdAt: row.createdAt,
  };
}

export interface ReapedAttempt {
  attemptId: string;
  taskId: string;
  attemptNo: number;
  pgid: number | null;
  pidStart: string | null;
  taskRequeued: boolean;
  taskFailed: boolean;
}

export class Store {
  readonly db: DatabaseSync;
  private readonly options: StoreOptions;
  /**
   * Per-database secret used to derive deterministic handoff lease tokens.
   * Persisted in `meta` so a restarted service can replay the same token for an
   * idempotent accept, and destroyed only by deleting the database.
   */
  private readonly secret: string;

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
    let secret = this.metaGet("handoff_secret");
    if (!secret) {
      secret = randomBytes(32).toString("hex");
      this.metaSet("handoff_secret", secret);
    }
    this.secret = secret;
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
      this.migrateV2ToV3();
      return;
    }

    if (version === 2) {
      this.migrateV2ToV3();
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
        guard_token_hash TEXT NOT NULL,
        lease_owner TEXT NOT NULL,
        lease_expires_at INTEGER NOT NULL,
        status TEXT NOT NULL CHECK (status IN (${ATTEMPT_STATUSES.map((s) => `'${s}'`).join(",")})),
        seat INTEGER,
        seat_scope TEXT,
        pid INTEGER,
        pgid INTEGER,
        pid_start TEXT,
        seat_pid INTEGER,
        seat_pid_start TEXT,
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

      CREATE TABLE IF NOT EXISTS handoffs (
        attempt_id TEXT PRIMARY KEY REFERENCES attempts(id) ON DELETE CASCADE,
        task_id TEXT NOT NULL,
        from_worker_id TEXT NOT NULL,
        target_worker_id TEXT,
        accepted_by TEXT,
        claim_nonce TEXT,
        status TEXT NOT NULL CHECK (status IN (${HANDOFF_STATUSES.map((s) => `'${s}'`).join(",")})),
        created_at INTEGER NOT NULL,
        expires_at INTEGER NOT NULL,
        accepted_at INTEGER
      );
      CREATE INDEX IF NOT EXISTS idx_handoffs_status ON handoffs(status, created_at);

      CREATE TABLE IF NOT EXISTS workers (
        worker_id TEXT PRIMARY KEY,
        capacity INTEGER NOT NULL,
        in_flight INTEGER NOT NULL,
        draining INTEGER NOT NULL,
        last_seen_at INTEGER NOT NULL
      );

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

  /** v3 adds a stable guard credential plus handoff/worker-presence tables. */
  private migrateV2ToV3(): void {
    const attemptCols = (this.db.prepare("PRAGMA table_info(attempts)").all() as unknown as {
      name: string;
    }[]).map((c) => c.name);
    this.tx(() => {
      if (!attemptCols.includes("guard_token_hash")) {
        // Adopt the existing lease hash as the guard credential so guards that
        // survived the upgrade keep working until their attempt ends.
        this.db.exec("ALTER TABLE attempts ADD COLUMN guard_token_hash TEXT");
        this.db.exec("UPDATE attempts SET guard_token_hash = lease_token_hash");
      }
      if (!attemptCols.includes("lease_owner")) {
        this.db.exec("ALTER TABLE attempts ADD COLUMN lease_owner TEXT");
        this.db.exec("UPDATE attempts SET lease_owner = worker_id");
      }
      this.db.exec(`
        CREATE TABLE IF NOT EXISTS handoffs (
          attempt_id TEXT PRIMARY KEY REFERENCES attempts(id) ON DELETE CASCADE,
          task_id TEXT NOT NULL,
          from_worker_id TEXT NOT NULL,
          target_worker_id TEXT,
          accepted_by TEXT,
          claim_nonce TEXT,
          status TEXT NOT NULL CHECK (status IN (${HANDOFF_STATUSES.map((s) => `'${s}'`).join(",")})),
          created_at INTEGER NOT NULL,
          expires_at INTEGER NOT NULL,
          accepted_at INTEGER
        );
        CREATE INDEX IF NOT EXISTS idx_handoffs_status ON handoffs(status, created_at);

        CREATE TABLE IF NOT EXISTS workers (
          worker_id TEXT PRIMARY KEY,
          capacity INTEGER NOT NULL,
          in_flight INTEGER NOT NULL,
          draining INTEGER NOT NULL,
          last_seen_at INTEGER NOT NULL
        );
      `);
      this.db.exec("PRAGMA user_version = 3");
    });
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
      // The guard credential is minted once and never rotates: a lease handoff
      // changes who may renew/report, but the process already holding the channel
      // keeps its seat and needs a credential that survives the transfer.
      const guardToken = randomBytes(32).toString("hex");
      const leaseExpiresAt = now + this.options.taskLeaseTtlMs;
      this.db
        .prepare(
          `INSERT INTO attempts (id, task_id, attempt_no, worker_id, lease_token_hash,
             guard_token_hash, lease_owner, lease_expires_at, status,
             started_at, heartbeat_at, created_at)
           VALUES (?, ?, ?, ?, ?, ?, ?, ?, 'running', ?, ?, ?)`,
        )
        .run(
          attemptId,
          row.id,
          attemptNo,
          workerId,
          hashToken(leaseToken),
          hashToken(guardToken),
          workerId,
          leaseExpiresAt,
          now,
          now,
          now,
        );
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
      return { task, attempt, leaseToken, guardToken };
    });
  }

  /**
   * Validate a worker lease credential. A guard credential is deliberately NOT
   * accepted here: after a handoff the old worker's lease stops working, and
   * only the successor (holding the current lease token) may renew or report.
   */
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

  /**
   * Validate the guard credential. The guard keeps renewing its seat registration
   * through a handoff, so this only checks identity + attempt liveness, never
   * which worker holds the lease. A service restart that preserved the row keeps
   * the same credential.
   */
  private validateGuard(attemptId: string, guardToken: string, now: number): AttemptRow {
    const row = this.db
      .prepare(`SELECT ${ATTEMPT_COLUMNS} FROM attempts WHERE id = ?`)
      .get(attemptId) as unknown as AttemptRow | undefined;
    if (!row) throw new StoreError("not_found", `attempt ${attemptId} not found`, 404);
    const tokenRow = this.db
      .prepare(`SELECT guard_token_hash AS h FROM attempts WHERE id = ?`)
      .get(attemptId) as unknown as { h: string | null };
    if (tokenRow.h === null || tokenRow.h !== hashToken(guardToken)) {
      throw new StoreError("lease_invalid", "guard token does not match this attempt", 409);
    }
    if (row.status !== "running") {
      throw new StoreError("lease_invalid", `attempt is ${row.status}, guard is no longer active`, 409);
    }
    // The guard does not own the lease, so lease freshness is not its concern:
    // during a handoff the source worker keeps renewing until the successor
    // takes over. As long as the attempt is still `running`, the guard may keep
    // its seat registration current. If the lease genuinely lapses, the reaper
    // marks the attempt abandoned and this check starts rejecting.
    return row;
  }

  leaseStatus(attemptId: string, leaseToken: string, now = Date.now()): {
    valid: boolean;
    status: AttemptStatus | null;
    leaseExpiresAt: number | null;
    taskState: TaskState | null;
    handoff: HandoffRecord | null;
  } {
    const row = this.db
      .prepare(`SELECT lease_token_hash AS h, status, lease_expires_at AS exp, task_id AS tid
                FROM attempts WHERE id = ?`)
      .get(attemptId) as unknown as
      | { h: string; status: AttemptStatus; exp: number; tid: string }
      | undefined;
    if (!row) {
      return { valid: false, status: null, leaseExpiresAt: null, taskState: null, handoff: null };
    }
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
      handoff: this.getHandoff(attemptId),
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

  /**
   * Register the supervising process group before it can hold a channel.
   * Guard calls use the guard credential, which survives a lease handoff.
   */
  registerProc(
    attemptId: string,
    guardToken: string,
    info: { pid: number; pgid: number; pidStart: string },
    now = Date.now(),
  ): void {
    this.tx(() => {
      this.validateGuard(attemptId, guardToken, now);
      this.db
        .prepare(`UPDATE attempts SET pid = ?, pgid = ?, pid_start = ? WHERE id = ?`)
        .run(info.pid, info.pgid, info.pidStart, attemptId);
      this.event("proc_registered", null, attemptId, null, info, now);
    });
  }

  /** Record the actual channel seat held by the transcode process. */
  registerSeat(
    attemptId: string,
    guardToken: string,
    info: { seat: number; scope: string; pid: number; pidStart: string },
    now = Date.now(),
  ): void {
    this.tx(() => {
      const row = this.validateGuard(attemptId, guardToken, now);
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
   * Mark an attempt as handing off to a successor. The attempt stays `running`
   * (still current, still consuming its one attempt slot, still holding its seat
   * and guard); only a pending handoff row is recorded. If a handoff already
   * exists for this attempt we keep it (idempotent request), refreshing nothing
   * the successor depends on.
   */
  beginHandoff(
    attemptId: string,
    leaseToken: string,
    fromWorkerId: string,
    now = Date.now(),
  ): HandoffRecord {
    return this.tx(() => {
      const row = this.validateLease(attemptId, leaseToken, now);
      if (row.leaseOwner && row.leaseOwner !== fromWorkerId) {
        throw new StoreError(
          "lease_invalid",
          `attempt lease is held by ${row.leaseOwner}, not ${fromWorkerId}`,
          409,
        );
      }
      const existing = this.db
        .prepare(`SELECT ${HANDOFF_COLUMNS} FROM handoffs WHERE attempt_id = ?`)
        .get(attemptId) as unknown as HandoffRow | undefined;
      if (existing && existing.status === "pending") {
        return toHandoffRecord(existing);
      }
      if (existing && existing.status === "accepted") {
        // Already transferred; the old worker must stop reporting.
        return toHandoffRecord(existing);
      }
      const expiresAt = now + Math.max(this.options.taskLeaseTtlMs * 4, 5_000);
      const claimNonce = randomBytes(24).toString("hex");
      this.db
        .prepare(
          `INSERT INTO handoffs (attempt_id, task_id, from_worker_id, target_worker_id,
             accepted_by, claim_nonce, status, created_at, expires_at, accepted_at)
           VALUES (?, ?, ?, NULL, NULL, ?, 'pending', ?, ?, NULL)
           ON CONFLICT(attempt_id) DO UPDATE SET
             task_id = excluded.task_id,
             from_worker_id = excluded.from_worker_id,
             target_worker_id = NULL,
             accepted_by = NULL,
             claim_nonce = excluded.claim_nonce,
             status = 'pending',
             created_at = excluded.created_at,
             expires_at = excluded.expires_at,
             accepted_at = NULL`,
        )
        .run(attemptId, row.taskId, fromWorkerId, claimNonce, now, expiresAt);
      this.event("handoff_pending", row.taskId, attemptId, fromWorkerId, { expiresAt }, now);
      const fresh = this.db
        .prepare(`SELECT ${HANDOFF_COLUMNS} FROM handoffs WHERE attempt_id = ?`)
        .get(attemptId) as unknown as HandoffRow;
      return toHandoffRecord(fresh);
    });
  }

  /** A draining worker may withdraw a handoff it started before it was accepted. */
  cancelHandoff(
    attemptId: string,
    leaseToken: string,
    fromWorkerId: string,
    now = Date.now(),
  ): HandoffRecord {
    return this.tx(() => {
      this.validateLease(attemptId, leaseToken, now);
      const existing = this.db
        .prepare(`SELECT ${HANDOFF_COLUMNS} FROM handoffs WHERE attempt_id = ?`)
        .get(attemptId) as unknown as HandoffRow | undefined;
      if (!existing) throw new StoreError("not_found", `no handoff for attempt ${attemptId}`, 404);
      if (existing.status !== "pending") {
        return toHandoffRecord(existing);
      }
      if (existing.from_worker_id !== fromWorkerId) {
        throw new StoreError("conflict", "handoff belongs to another worker", 409);
      }
      this.db
        .prepare(`UPDATE handoffs SET status = 'cancelled' WHERE attempt_id = ? AND status = 'pending'`)
        .run(attemptId);
      this.event("handoff_cancelled", existing.task_id, attemptId, fromWorkerId, undefined, now);
      return { ...toHandoffRecord(existing), status: "cancelled" };
    });
  }

  /**
   * List pending handoffs a successor may adopt. Expired rows are filtered out;
   * the reaper closes them separately so the source worker learns it must stop.
   */
  listPendingHandoffs(now = Date.now()): (HandoffRecord & { task: TaskRecord; attempt: AttemptRecord })[] {
    const rows = this.db
      .prepare(
        `SELECT ${HANDOFF_COLUMNS} FROM handoffs
         WHERE status = 'pending' AND expires_at > ?
         ORDER BY created_at ASC, rowid ASC`,
      )
      .all(now) as unknown as HandoffRow[];
    const out: (HandoffRecord & { task: TaskRecord; attempt: AttemptRecord })[] = [];
    for (const row of rows) {
      const task = this.getTask(row.task_id);
      const attempt = this.getAttempt(row.attempt_id);
      if (!task || !attempt || attempt.status !== "running") continue;
      out.push({ ...toHandoffRecord(row), task, attempt });
    }
    return out;
  }

  /**
   * Atomic acceptance of a pending handoff by a successor. On success the
   * attempt keeps its identity, seat, guard process and attempt number/budget;
   * only `lease_owner` and the lease token change. The previous owner's token
   * stops working immediately, so it can neither renew nor report. Accepting is
   * idempotent for the same successor (a retried request returns the same token
   * because it is derived from the nonce), which is what makes "continue the
   * handoff after a service restart" safe.
   */
  acceptHandoff(
    attemptId: string,
    workerId: string,
    now = Date.now(),
  ): {
    handoff: HandoffRecord;
    task: TaskRecord;
    attempt: AttemptRecord;
    leaseToken: string;
  } {
    return this.tx(() => {
      const row = this.db
        .prepare(`SELECT ${ATTEMPT_COLUMNS} FROM attempts WHERE id = ?`)
        .get(attemptId) as unknown as AttemptRow | undefined;
      if (!row) throw new StoreError("not_found", `attempt ${attemptId} not found`, 404);
      const h = this.db
        .prepare(`SELECT ${HANDOFF_COLUMNS} FROM handoffs WHERE attempt_id = ?`)
        .get(attemptId) as unknown as HandoffRow | undefined;
      if (!h) throw new StoreError("not_found", `no handoff for attempt ${attemptId}`, 404);
      if (h.status === "accepted") {
        if (h.accepted_by !== workerId) {
          throw new StoreError("conflict", "handoff was accepted by another worker", 409);
        }
        // Idempotent replay: re-mint the same deterministic token.
        const token = this.handoffLeaseToken(h.claim_nonce ?? "");
        const task = this.getTask(row.taskId)!;
        const attempt = this.getAttempt(attemptId)!;
        return { handoff: toHandoffRecord(h), task, attempt, leaseToken: token };
      }
      if (h.status !== "pending") {
        throw new StoreError("invalid_state", `handoff is ${h.status}`, 409);
      }
      if (h.expires_at <= now) {
        throw new StoreError("lease_invalid", "handoff has expired", 409);
      }
      if (row.status !== "running") {
        throw new StoreError("lease_invalid", `attempt is ${row.status}`, 409);
      }
      if (row.leaseExpiresAt <= now) {
        throw new StoreError("lease_invalid", "lease has expired", 409);
      }
      const nonce = h.claim_nonce ?? randomBytes(24).toString("hex");
      const leaseToken = this.handoffLeaseToken(nonce);
      // The guard credential is minted at claim time and never changes: the guard
      // process already owns the seat and must keep renewing its registration
      // across the transfer. Only the lease token / owner move to the successor.
      const expires = now + this.options.taskLeaseTtlMs;
      this.db
        .prepare(
          `UPDATE attempts SET lease_token_hash = ?, lease_owner = ?,
             lease_expires_at = ?, heartbeat_at = ? WHERE id = ?`,
        )
        .run(hashToken(leaseToken), workerId, expires, now, attemptId);
      this.db
        .prepare(
          `UPDATE handoffs SET status = 'accepted', accepted_by = ?, accepted_at = ?,
             target_worker_id = ?, claim_nonce = ? WHERE attempt_id = ? AND status = 'pending'`,
        )
        .run(workerId, now, workerId, nonce, attemptId);
      this.event("handoff_accepted", row.taskId, attemptId, workerId, {
        fromWorkerId: h.from_worker_id,
        attemptNo: row.attemptNo,
      }, now);
      const accepted = this.db
        .prepare(`SELECT ${HANDOFF_COLUMNS} FROM handoffs WHERE attempt_id = ?`)
        .get(attemptId) as unknown as HandoffRow;
      return {
        handoff: toHandoffRecord(accepted),
        task: this.getTask(row.taskId)!,
        attempt: this.getAttempt(attemptId)!,
        leaseToken,
      };
    });
  }

  /** Deterministic lease token for a successfully accepted handoff. */
  private handoffLeaseToken(nonce: string): string {
    if (!nonce) throw new StoreError("invalid_state", "handoff has no nonce", 409);
    return createHmac("sha256", this.secret).update(`lease:${nonce}`).digest("hex");
  }

  /**
   * Close handoffs whose window lapsed without acceptance. The source worker is
   * expected to notice (its next poll reports a non-pending status) and either
   * keep running or release normally; nothing about the attempt is changed here,
   * so a still-live original lease keeps working exactly as before.
   */
  expireHandoffs(now = Date.now()): HandoffRecord[] {
    return this.tx(() => {
      const rows = this.db
        .prepare(
          `SELECT ${HANDOFF_COLUMNS} FROM handoffs WHERE status = 'pending' AND expires_at <= ?`,
        )
        .all(now) as unknown as HandoffRow[];
      for (const row of rows) {
        this.db
          .prepare(`UPDATE handoffs SET status = 'expired' WHERE attempt_id = ? AND status = 'pending'`)
          .run(row.attempt_id);
        this.event("handoff_expired", row.task_id, row.attempt_id, row.from_worker_id, undefined, now);
      }
      return rows.map((r) => ({ ...toHandoffRecord(r), status: "expired" as const }));
    });
  }

  getHandoff(attemptId: string): HandoffRecord | null {
    const row = this.db
      .prepare(`SELECT ${HANDOFF_COLUMNS} FROM handoffs WHERE attempt_id = ?`)
      .get(attemptId) as unknown as HandoffRow | undefined;
    return row ? toHandoffRecord(row) : null;
  }

  /**
   * Liveness probe for the channel guard. Unlike the worker lease, the guard's
   * credential is unchanged by a handoff, so it must not be treated as revoked
   * while the attempt is still running. `active` is false only once the attempt
   * is no longer running (reclaimed, completed, failed or released).
   */
  guardStatus(attemptId: string, guardToken: string): {
    active: boolean;
    status: AttemptStatus | null;
    seat: number | null;
    leaseExpiresAt: number | null;
    handoff: HandoffRecord | null;
  } {
    const row = this.db
      .prepare(`SELECT ${ATTEMPT_COLUMNS} FROM attempts WHERE id = ?`)
      .get(attemptId) as unknown as AttemptRow | undefined;
    if (!row) return { active: false, status: null, seat: null, leaseExpiresAt: null, handoff: null };
    const tokenRow = this.db
      .prepare(`SELECT guard_token_hash AS h FROM attempts WHERE id = ?`)
      .get(attemptId) as unknown as { h: string | null };
    if (tokenRow.h === null || tokenRow.h !== hashToken(guardToken)) {
      throw new StoreError("lease_invalid", "guard token does not match this attempt", 409);
    }
    return {
      active: row.status === "running",
      status: row.status,
      seat: row.seat,
      leaseExpiresAt: row.leaseExpiresAt,
      handoff: this.getHandoff(attemptId),
    };
  }

  /** Close a pending handoff once the attempt reaches a terminal state. */
  private closeHandoff(attemptId: string, status: "cancelled" | "expired", now: number): void {
    const row = this.db
      .prepare(`SELECT ${HANDOFF_COLUMNS} FROM handoffs WHERE attempt_id = ? AND status = 'pending'`)
      .get(attemptId) as unknown as HandoffRow | undefined;
    if (!row) return;
    this.db
      .prepare(`UPDATE handoffs SET status = ? WHERE attempt_id = ? AND status = 'pending'`)
      .run(status, attemptId);
    this.event(`handoff_${status}`, row.task_id, attemptId, row.from_worker_id, undefined, now);
  }

  handoffStats(): HandoffStats {
    const rows = this.db
      .prepare(`SELECT status, COUNT(*) AS n FROM handoffs GROUP BY status`)
      .all() as unknown as { status: HandoffStatus; n: number }[];
    const stats: HandoffStats = { pending: 0, accepted: 0, cancelled: 0, expired: 0 };
    for (const row of rows) stats[row.status] = Number(row.n);
    return stats;
  }

  // ---- Worker presence: lets the service pick a successor that has capacity. ----

  workerHeartbeat(
    workerId: string,
    info: { capacity: number; inFlight: number; draining: boolean },
    now = Date.now(),
  ): void {
    this.db
      .prepare(
        `INSERT INTO workers (worker_id, capacity, in_flight, draining, last_seen_at)
         VALUES (?, ?, ?, ?, ?)
         ON CONFLICT(worker_id) DO UPDATE SET
           capacity = excluded.capacity,
           in_flight = excluded.in_flight,
           draining = excluded.draining,
           last_seen_at = excluded.last_seen_at`,
      )
      .run(workerId, info.capacity, info.inFlight, info.draining ? 1 : 0, now);
  }

  workerLeave(workerId: string, now = Date.now()): void {
    this.db
      .prepare(`UPDATE workers SET draining = 1, in_flight = 0, last_seen_at = ? WHERE worker_id = ?`)
      .run(now, workerId);
  }

  /** Workers seen recently and still accepting work, most recently seen first. */
  liveWorkers(withinMs: number, now = Date.now()): WorkerPresenceRecord[] {
    const rows = this.db
      .prepare(
        `SELECT worker_id AS workerId, capacity, in_flight AS inFlight,
                draining, last_seen_at AS lastSeenAt
         FROM workers WHERE last_seen_at > ? AND draining = 0
         ORDER BY last_seen_at DESC`,
      )
      .all(now - withinMs) as unknown as {
      workerId: string;
      capacity: number;
      inFlight: number;
      draining: number;
      lastSeenAt: number;
    }[];
    return rows.map((r) => ({
      workerId: r.workerId,
      capacity: r.capacity,
      inFlight: r.inFlight,
      draining: r.draining === 1,
      lastSeenAt: r.lastSeenAt,
    }));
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
      this.closeHandoff(attemptId, "cancelled", now);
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
      this.closeHandoff(attemptId, "cancelled", now);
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
      this.closeHandoff(attemptId, "cancelled", now);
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
   * Reap every attempt whose lease lapsed. Kills are executed after the state
   * transition commits; the killer is supplied by the caller so process control
   * stays out of the persistence layer.
   */
  reapExpired(now: number, kill: (pgid: number, pidStart: string | null) => void): ReapedAttempt[] {
    const expired = this.db
      .prepare(
        `SELECT id, task_id AS taskId, attempt_no AS attemptNo, pgid, pid_start AS pidStart,
                worker_id AS workerId
         FROM attempts WHERE status = 'running' AND lease_expires_at <= ?`,
      )
      .all(now) as unknown as {
      id: string;
      taskId: string;
      attemptNo: number;
      pgid: number | null;
      pidStart: string | null;
      workerId: string;
    }[];
    const reaped: ReapedAttempt[] = [];
    for (const row of expired) {
      const outcome = this.tx(() => {
        const fresh = this.db
          .prepare(
            `SELECT status, lease_expires_at AS exp FROM attempts WHERE id = ?`,
          )
          .get(row.id) as unknown as { status: AttemptStatus; exp: number } | undefined;
        if (!fresh || fresh.status !== "running" || fresh.exp > now) return null;
        this.db
          .prepare(
            `UPDATE attempts SET status = 'abandoned', ended_at = ?, lease_expires_at = ?, error = ?
             WHERE id = ?`,
          )
          .run(now, now, "lease expired; reclaimed by queue", row.id);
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
        if (task.state === "running" && task.currentAttemptId === row.id) {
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
        this.event("attempt_lease_expired", row.taskId, row.id, row.workerId, {
          attemptNo: row.attemptNo,
          taskRequeued,
          taskFailed,
        }, now);
        // A handoff that was mid-flight when the lease lapsed cannot be adopted:
        // the old rules apply and the attempt is reclaimed. Any successor holding
        // a pending nonce will find the handoff closed and fall back to a fresh
        // claim once the task is requeued.
        this.closeHandoff(row.id, "expired", now);
        return { taskRequeued, taskFailed };
      });
      if (!outcome) continue;
      if (row.pgid) kill(row.pgid, row.pidStart);
      reaped.push({
        attemptId: row.id,
        taskId: row.taskId,
        attemptNo: row.attemptNo,
        pgid: row.pgid,
        pidStart: row.pidStart,
        ...outcome,
      });
    }
    return reaped;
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
