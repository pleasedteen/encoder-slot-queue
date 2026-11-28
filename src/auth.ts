import { timingSafeEqual } from "node:crypto";
import type { Role } from "./config.js";

export class AuthError extends Error {
  constructor(
    readonly status: 401 | 403,
    readonly code: "unauthorized" | "forbidden",
    message: string,
  ) {
    super(message);
    this.name = "AuthError";
  }
}

function constantTimeTokenMatch(provided: string, accepted: string): boolean {
  const a = Buffer.from(provided);
  const b = Buffer.from(accepted);
  if (a.length !== b.length) {
    // Still burn roughly the comparison time so token length is not leaked.
    timingSafeEqual(Buffer.alloc(b.length || 1), Buffer.alloc(b.length || 1));
    return false;
  }
  return timingSafeEqual(a, b);
}

export function matchesAnyToken(provided: string, accepted: string[]): boolean {
  let matched = false;
  for (const token of accepted) {
    if (constantTimeTokenMatch(provided, token)) matched = true;
  }
  return matched;
}

/**
 * Endpoint groups.
 * - submitter: task lifecycle and read-only observation, over plain HTTP
 * - worker:   claim and every attempt-control verb, trusted processes only
 *
 * Read endpoints used by both roles accept either role's token.
 */
export type EndpointClass = "submitter" | "worker" | "shared-read" | "open";

export function classifyEndpoint(method: string, segments: string[]): EndpointClass {
  if (segments.length === 0 || (segments.length === 1 && segments[0] === "health")) {
    return "open";
  }
  if (segments[0] === "config" || segments[0] === "stats") return "shared-read";
  if (segments[0] === "claims") return "worker";
  if (segments[0] === "attempts") return "worker";
  if (segments[0] === "tasks") {
    if (method === "GET") return "shared-read";
    // POST /tasks (submit), DELETE /tasks/:id (cancel) are submitter actions.
    return "submitter";
  }
  return "shared-read";
}

/**
 * Authenticate the bearer token and authorize it for the endpoint class.
 * Missing/malformed credentials are 401; a valid token of the wrong role is 403.
 */
export function authorize(
  headers: { authorization?: string | undefined },
  endpoint: EndpointClass,
  tokens: { submitter: string[]; worker: string[] },
): Role | null {
  if (endpoint === "open") return null;
  const header = headers.authorization;
  if (!header || !header.startsWith("Bearer ")) {
    throw new AuthError(401, "unauthorized", "missing bearer token");
  }
  const presented = header.slice("Bearer ".length).trim();
  if (presented === "") {
    throw new AuthError(401, "unauthorized", "empty bearer token");
  }
  const isSubmitter = matchesAnyToken(presented, tokens.submitter);
  const isWorker = matchesAnyToken(presented, tokens.worker);
  if (!isSubmitter && !isWorker) {
    throw new AuthError(401, "unauthorized", "unrecognized bearer token");
  }
  const role: Role = isWorker ? "worker" : "submitter";
  if (endpoint === "shared-read") return role;
  if (endpoint === "worker" && !isWorker) {
    throw new AuthError(403, "forbidden", "submitter credentials cannot use the worker API");
  }
  if (endpoint === "submitter" && !isSubmitter) {
    throw new AuthError(403, "forbidden", "worker credentials cannot use the submitter API");
  }
  return role;
}
