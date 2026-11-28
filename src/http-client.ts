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
  private readonly bearer: string | null;

  constructor(base: string, private readonly timeoutMs = 5000, bearerToken?: string) {
    this.base = base.replace(/\/$/, "");
    this.bearer = bearerToken && bearerToken !== "" ? bearerToken : null;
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
            ...(this.bearer ? { authorization: `Bearer ${this.bearer}` } : {}),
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
    leaseToken: string,
    proc: ProcInfo,
    seat?: SeatInfo,
  ): Promise<{ ok: boolean }> {
    return this.request("POST", `/attempts/${encodeURIComponent(attemptId)}/started`, {
      leaseToken,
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
}
