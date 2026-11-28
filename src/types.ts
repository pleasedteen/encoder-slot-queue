export type TaskState = "queued" | "running" | "succeeded" | "failed" | "cancelled";
export type AttemptStatus = "running" | "reclaiming" | "completed" | "failed" | "abandoned";

export interface SimulationSpec {
  /** normal: finish after durationMs. hang: occupy the channel until killed. fail: exit with an error. */
  mode?: "normal" | "hang" | "fail";
  /** How long a normal transcode runs before reporting its result. */
  durationMs?: number;
  /** Attempt numbers (1-based) that should hang, even if the task mode is normal. */
  hangOnAttempts?: number[];
}

export interface TaskInput {
  clipId?: string;
  source: string;
  profile?: string;
  simulation?: SimulationSpec;
  maxAttempts?: number;
  clientRequestId?: string;
}

export interface TranscodeResult {
  outputPath: string;
  checksum: string;
  frames: number;
  bytes: number;
  clipId: string;
  profile: string;
  attemptNo: number;
  attemptId: string;
  workerId: string;
  simulatedDurationMs: number;
  completedAt: number;
}

export interface TaskRecord {
  id: string;
  clipId: string;
  source: string;
  profile: string;
  simulation: SimulationSpec;
  state: TaskState;
  /** How many attempts have consumed budget (released attempts do not count). */
  attempts: number;
  /** Monotonic counter of attempt rows ever created; attempt ids/token generations follow it. */
  attemptSeq: number;
  maxAttempts: number;
  /** The only attempt that may currently report terminal state. */
  currentAttemptId: string | null;
  lastWorkerId: string | null;
  result: TranscodeResult | null;
  error: string | null;
  winnerAttemptId: string | null;
  clientRequestId: string | null;
  createdAt: number;
  updatedAt: number;
  finishedAt: number | null;
}

export interface AttemptRecord {
  id: string;
  taskId: string;
  attemptNo: number;
  /** The worker that originally claimed the attempt. Kept across handoffs. */
  workerId: string;
  /** The worker currently allowed to renew and report (changes on handoff). */
  leaseOwner: string | null;
  status: AttemptStatus;
  leaseExpiresAt: number;
  seat: number | null;
  /** Supervisor process group that holds the channel while the transcode runs. */
  pid: number | null;
  pgid: number | null;
  pidStart: string | null;
  /** The actual transcode process that bound the channel slot. */
  seatPid: number | null;
  seatPidStart: string | null;
  startedAt: number | null;
  endedAt: number | null;
  heartbeatAt: number | null;
  result: TranscodeResult | null;
  error: string | null;
  createdAt: number;
}

/** The task payload handed to a worker on claim. The lease token is not embedded in the task. */
export interface ClaimedTask {
  task: TaskRecord;
  attempt: {
    id: string;
    attemptNo: number;
    leaseToken: string;
    leaseExpiresAt: number;
    heartbeatMs: number;
  };
  /** Stable credential for the channel guard; survives a lease handoff. */
  guardToken: string;
}

export type HandoffStatus = "pending" | "accepted" | "cancelled" | "expired";

export interface HandoffRecord {
  attemptId: string;
  taskId: string;
  fromWorkerId: string;
  targetWorkerId: string | null;
  status: HandoffStatus;
  createdAt: number;
  expiresAt: number;
  acceptedAt: number | null;
  acceptedBy: string | null;
}

/**
 * What a successor worker receives when it adopts a pending handoff. The
 * attempt identity (id, number, seat) and the original guard/fixture process
 * are unchanged; only the lease credential moves to the successor.
 */
export interface HandoffClaim {
  task: TaskRecord;
  attempt: {
    id: string;
    attemptNo: number;
    leaseToken: string;
    leaseExpiresAt: number;
    heartbeatMs: number;
    seat: number | null;
  };
  previousWorkerId: string;
  /** The guard process group that still owns the channel seat. */
  guard: { pid: number | null; pgid: number | null; pidStart: string | null };
  /** File the successor watches for the original execution's outcome. */
  outcomePath: string;
  handoffExpiresAt: number;
}

export interface WorkerPresenceRecord {
  workerId: string;
  capacity: number;
  inFlight: number;
  draining: boolean;
  lastSeenAt: number;
}

export interface HandoffStats {
  pending: number;
  accepted: number;
  cancelled: number;
  expired: number;
}

export interface ChannelStats {
  capacity: number;
  occupied: number;
  available: number;
  scope: string;
}

export interface QueueStats {
  queued: number;
  running: number;
  succeeded: number;
  failed: number;
  cancelled: number;
}

export interface AttemptStats {
  inFlight: number;
  completed: number;
  abandoned: number;
  failed: number;
}

export interface StatsResponse {
  channels: ChannelStats;
  queue: QueueStats;
  attempts: AttemptStats;
  handoffs: HandoffStats;
  workers: WorkerPresenceRecord[];
  peakConcurrencyTracked: number;
  takeoverCount: number;
  uptimeMs: number;
  startedAt: number;
}

export interface ApiErrorBody {
  error: { code: string; message: string; details?: unknown };
}

export interface ServiceConfigResponse {
  channels: number;
  channelScope: string;
  leaseTtlMs: number;
  heartbeatMs: number;
  fixtureJournalPath: string;
  jobDir: string;
}
