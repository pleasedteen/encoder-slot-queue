import type { TranscodeResult } from "./types.js";

export type GuardOutcome =
  | { status: "completed"; result: TranscodeResult; seat: number; guardPid: number }
  | { status: "failed"; error: string; exitCode?: number | null; signal?: string | null; seat?: number }
  | { status: "terminated"; error: string; exitCode?: number | null; signal?: string | null; seat?: number }
  | { status: "aborted"; reason: string };

export function isGuardOutcome(value: unknown): value is GuardOutcome {
  if (typeof value !== "object" || value === null) return false;
  const status = (value as { status?: unknown }).status;
  return status === "completed" || status === "failed" || status === "terminated" || status === "aborted";
}
