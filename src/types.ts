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
  workerId: string;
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
  /** Fixture process spawned by the guard, durably registered so it can be reclaimed even if the guard dies alone. */
  fixturePid: number | null;
  fixturePidStart: string | null;
  /** First time the reaper sent a kill signal during the reclaiming phase. */
  reclaimKillAt: number | null;
  /** Last reclaim-state transition time; drives the configured pre-kill grace across restarts. */
  reclaimUpdatedAt: number | null;
  startedAt: number | null;
  endedAt: number | null;
  heartbeatAt: number | null;
  result: TranscodeResult | null;
  error: string | null;
  createdAt: number;
}

/** The task payload handed to a worker on claim. Never includes the lease token. */
export interface ClaimedTask {
  task: TaskRecord;
  attempt: {
    id: string;
    attemptNo: number;
    leaseToken: string;
    leaseExpiresAt: number;
    heartbeatMs: number;
  };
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
