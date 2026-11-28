import net from "node:net";
import fs from "node:fs";

/**
 * Channel slots are represented by bound Linux abstract-namespace UNIX sockets.
 * A process that owns a slot holds a listening socket on `\0tq.<scope>.<n>`.
 * The kernel releases the name when the owning process dies, so the ledger can
 * never leak a slot, and binding is atomic: two processes can never hold the
 * same slot, which is what makes the channel cap a hard invariant rather than
 * a best-effort database count.
 *
 * Linux-only by design. The abstract namespace is per network namespace, so all
 * queue services, workers and transcode processes on the box must share one.
 */

const MAX_ADDRESS_BYTES = 107;

export function sanitizeScope(scope: string): string {
  const cleaned = scope.replace(/[^A-Za-z0-9_.-]/g, "_").slice(0, 64);
  if (cleaned.length === 0) throw new Error("channel scope must not be empty");
  return cleaned;
}

export function seatAddress(scope: string, seat: number): string {
  const address = `\0tq.${sanitizeScope(scope)}.${seat}`;
  if (Buffer.byteLength(address) > MAX_ADDRESS_BYTES) {
    throw new Error(`channel scope is too long for an abstract socket address: ${scope}`);
  }
  return address;
}

export type BindResult =
  | { ok: true; server: net.Server }
  | { ok: false; code: string | undefined; message: string };

function bind(address: string): Promise<BindResult> {
  return new Promise((resolve) => {
    const server = net.createServer();
    const onError = (err: NodeJS.ErrnoException) => {
      server.removeListener("listening", onListening);
      resolve({ ok: false, code: err.code, message: err.message });
    };
    const onListening = () => {
      server.removeListener("error", onError);
      resolve({ ok: true, server });
    };
    server.once("error", onError);
    server.once("listening", onListening);
    server.listen({ path: address, exclusive: true });
  });
}

/** Atomically try to take one specific slot. */
export async function tryAcquireSeat(scope: string, seat: number): Promise<net.Server | null> {
  const result = await bind(seatAddress(scope, seat));
  if (result.ok) return result.server;
  if (result.code === "EADDRINUSE") return null;
  throw new Error(`cannot bind channel slot ${seat} (${result.code}): ${result.message}`);
}

/**
 * Acquire the lowest free slot, waiting for one if all are busy.
 * `shouldAbort` is polled between attempts so a guard whose worker vanished can
 * give up without ever taking a channel.
 */
export async function acquireAnySeat(
  scope: string,
  capacity: number,
  options: { pollMs?: number; shouldAbort?: () => boolean } = {},
): Promise<{ seat: number; server: net.Server } | null> {
  const pollMs = options.pollMs ?? 40;
  for (;;) {
    for (let seat = 0; seat < capacity; seat++) {
      if (options.shouldAbort?.()) return null;
      const server = await tryAcquireSeat(scope, seat);
      if (server) return { seat, server };
    }
    if (options.shouldAbort?.()) return null;
    await new Promise((r) => setTimeout(r, pollMs));
  }
}

/** Best-effort count of slots that are currently taken. Used for reporting/admission only. */
export async function countOccupiedSeats(scope: string, capacity: number): Promise<number> {
  return readOccupiedSeats(scope, capacity).length;
}

/**
 * Read the kernel's abstract-socket table. Unlike probing by binding, this is
 * purely observational: it cannot steal or deny a real worker a slot.
 * Returns the slot numbers that currently have a listening socket.
 */
export function readOccupiedSeats(scope: string, capacity: number): number[] {
  const prefix = `@tq.${sanitizeScope(scope)}.`;
  const occupied: number[] = [];
  let raw: string;
  try {
    raw = fs.readFileSync("/proc/net/unix", "utf8");
  } catch {
    return occupied;
  }
  const seen = new Set<number>();
  for (const line of raw.split("\n")) {
    const at = line.lastIndexOf(" ");
    if (at < 0) continue;
    const name = line.slice(at + 1);
    if (!name.startsWith(prefix)) continue;
    const suffix = name.slice(prefix.length);
    if (!/^\d+$/.test(suffix)) continue;
    const seat = Number(suffix);
    if (seat >= 0 && seat < capacity) seen.add(seat);
  }
  occupied.push(...[...seen].sort((a, b) => a - b));
  return occupied;
}

