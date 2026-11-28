import http from "node:http";
import https from "node:https";

export class ApiError extends Error {
  constructor(
    readonly status: number,
    readonly code: string,
    message: string,
  ) {
    super(message);
    this.name = "ApiError";
  }
}

export class NetworkError extends Error {
  constructor(message: string, readonly cause?: unknown) {
    super(message);
    this.name = "NetworkError";
  }
}

export interface LeaseStatus {
  valid: boolean;
  status: string | null;
  leaseExpiresAt: number | null;
  taskState: string | null;
}

export interface ProcInfo {
  pid: number;
  pgid: number;
  pidStart: string;
}

export interface SeatInfo {
  seat: number;
  scope: string;
  pid: number;
  pidStart: string;
}

function parseError(status: number, text: string): ApiError {
  try {
    const body = JSON.parse(text) as { error?: { code?: string; message?: string } };
    return new ApiError(status, body.error?.code ?? "http_error", body.error?.message ?? text);
  } catch {
    return new ApiError(status, "http_error", text.slice(0, 500) || `HTTP ${status}`);
  }
}

export class ApiClient {
  private readonly base: string;

  constructor(base: string, private readonly timeoutMs = 5000) {
    this.base = base.replace(/\/$/, "");
  }

  private request<T>(method: string, pathname: string, body?: unknown): Promise<T> {
    const payload = body === undefined ? undefined : Buffer.from(JSON.stringify(body));
    const url = new URL(this.base + pathname);
    const transport = url.protocol === "https:" ? https : http;
    return new Promise<T>((resolve, reject) => {
      const req = transport.request(
        url,
        {
          method,
          headers: {
            ...(payload ? { "content-type": "application/json", "content-length": String(payload.byteLength) } : {}),
            connection: "keep-alive",
          },
          timeout: this.timeoutMs,
        },
        (res) => {
          const chunks: Buffer[] = [];
          res.on("data", (c: Buffer) => chunks.push(c));
          res.on("end", () => {
            const text = Buffer.concat(chunks).toString("utf8");
            const status = res.statusCode ?? 0;
            if (status >= 200 && status < 300) {
              try {
                resolve(text === "" ? (undefined as T) : (JSON.parse(text) as T));
              } catch {
                reject(new NetworkError(`invalid JSON from ${pathname}`));
              }
              return;
            }
            reject(parseError(status, text));
          });
            res.on("error", (err) => reject(new NetworkError(err.message, err)));
        },
      );
      req.on("timeout", () => req.destroy(new NetworkError(`timeout after ${this.timeoutMs}ms`)));
      req.on("error", (err) => reject(new NetworkError(err.message, err)));
      if (payload) req.write(payload);
      req.end();
    });
  }

  // Submitter-facing surface.
  submitTask(input: unknown): Promise<{ id: string } & Record<string, unknown>> {
    return this.request("POST", "/tasks", input);
  }
  getTask(id: string): Promise<Record<string, unknown>> {
    return this.request("GET", `/tasks/${encodeURIComponent(id)}`);
  }
  listTasks(query = ""): Promise<{ tasks: Record<string, unknown>[] }> {
    return this.request("GET", `/tasks${query}`);
  }
  getAttempts(id: string): Promise<{ attempts: Record<string, unknown>[] }> {
    return this.request("GET", `/tasks/${encodeURIComponent(id)}/attempts`);
  }
  stats(): Promise<Record<string, unknown>> {
    return this.request("GET", "/stats");
  }
  config(): Promise<Record<string, unknown>> {
    return this.request("GET", "/config");
  }

  // Worker-facing surface.
  claim(workerId: string): Promise<{ claim: unknown | null; reason: string | null }> {
    return this.request("POST", "/claims", { workerId });
  }
  started(
    attemptId: string,
    guardToken: string,
    proc: ProcInfo,
    seat?: SeatInfo,
  ): Promise<{ ok: boolean }> {
    return this.request("POST", `/attempts/${encodeURIComponent(attemptId)}/started`, {
      guardToken,
      proc,
      ...(seat ? { seat } : {}),
    });
  }
  heartbeat(attemptId: string, leaseToken: string): Promise<{ ok: boolean; leaseExpiresAt: number }> {
    return this.request("POST", `/attempts/${encodeURIComponent(attemptId)}/heartbeat`, { leaseToken });
  }
  lease(attemptId: string, leaseToken: string): Promise<LeaseStatus> {
    return this.request("POST", `/attempts/${encodeURIComponent(attemptId)}/lease`, { leaseToken });
  }
  guardLease(attemptId: string, guardToken: string): Promise<LeaseStatus & {
    handoff?: { status: string } | null;
  }> {
    return this.request("POST", `/attempts/${encodeURIComponent(attemptId)}/guard-lease`, { guardToken });
  }
  complete(attemptId: string, leaseToken: string, result: unknown): Promise<Record<string, unknown>> {
    return this.request("POST", `/attempts/${encodeURIComponent(attemptId)}/complete`, {
      leaseToken,
      result,
    });
  }
  fail(attemptId: string, leaseToken: string, error: string): Promise<Record<string, unknown>> {
    return this.request("POST", `/attempts/${encodeURIComponent(attemptId)}/fail`, { leaseToken, error });
  }
  release(attemptId: string, leaseToken: string, reason: string): Promise<Record<string, unknown>> {
    return this.request("POST", `/attempts/${encodeURIComponent(attemptId)}/release`, {
      leaseToken,
      reason,
    });
  }

  // Rolling-deploy surface.
  drain(
    workerId: string,
    info: { capacity: number; inFlight: number; draining: boolean; handoffs: string[] },
  ): Promise<{ ok: boolean }> {
    return this.request("POST", "/workers/drain", { workerId, ...info });
  }
  leave(workerId: string): Promise<{ ok: boolean }> {
    return this.request("POST", "/workers/leave", { workerId });
  }
  beginHandoff(
    attemptId: string,
    leaseToken: string,
    workerId: string,
  ): Promise<{ handoff: { attemptId: string; status: string; expiresAt: number } | null }> {
    return this.request("POST", `/attempts/${encodeURIComponent(attemptId)}/handoff`, {
      leaseToken,
      workerId,
    });
  }
  cancelHandoff(attemptId: string, leaseToken: string, workerId: string): Promise<{ ok: boolean }> {
    return this.request("POST", `/attempts/${encodeURIComponent(attemptId)}/handoff/cancel`, {
      leaseToken,
      workerId,
    });
  }
  pendingHandoffs(
    workerId: string,
  ): Promise<{ handoffs: { attemptId: string; taskId: string; status: string; expiresAt: number }[] }> {
    return this.request("GET", `/handoffs?workerId=${encodeURIComponent(workerId)}`);
  }
  acceptHandoff(
    attemptId: string,
    workerId: string,
  ): Promise<{
    previousWorkerId: string;
    task: Record<string, unknown>;
    attempt: {
      id: string;
      attemptNo: number;
      leaseToken: string;
      leaseExpiresAt: number;
      heartbeatMs: number;
      seat: number | null;
    };
    guard: { pid: number | null; pgid: number | null; pidStart: string | null };
    outcomePath: string;
    handoffExpiresAt: number;
  }> {
    return this.request("POST", `/handoffs/${encodeURIComponent(attemptId)}/accept`, { workerId });
  }
  handoffStatus(
    attemptId: string,
  ): Promise<{ handoff: { attemptId: string; status: string; acceptedBy: string | null } | null }> {
    return this.request("GET", `/handoffs/${encodeURIComponent(attemptId)}`);
  }
}
