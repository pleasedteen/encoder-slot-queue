import fs from "node:fs";
import path from "node:path";
import net from "node:net";
import { loadConfig } from "./config.js";
import { startService } from "./service.js";

const config = loadConfig();
fs.mkdirSync(config.dataDir, { recursive: true });

const log = (msg: string, extra?: unknown) => {
  if (config.logLevel === "silent") return;
  const line = { at: new Date().toISOString(), role: "service", msg, ...(extra === undefined ? {} : { extra }) };
  process.stdout.write(JSON.stringify(line) + "\n");
};

// Single-instance guard: two queue services sharing one SQLite file would both
// run claim transactions and leak channels. Bind an abstract socket derived
// from the DB path; the kernel releases it the instant this process dies, so a
// crash never leaves a stale lock behind.
const lockServer = net.createServer((socket) => socket.destroy());
lockServer.on("error", (err: NodeJS.ErrnoException) => {
  if (err.code === "EADDRINUSE") {
    process.stderr.write(
      JSON.stringify({ role: "service", msg: "already_running", db: config.dbPath }) + "\n",
    );
    process.exit(2);
  }
  throw err;
});
await new Promise<void>((resolve) => lockServer.listen({ path: `\0tq-lock.${config.dbPath}` }, resolve));

const handle = await startService(config, (msg, extra) => {
  if (config.logLevel === "debug" || (config.logLevel !== "silent" && !msg.startsWith("http."))) {
    log(msg, extra);
  }
});
log("listening", { url: handle.url, db: config.dbPath, channels: config.channels, scope: config.channelScope });

let closing = false;
const shutdown = async (signal: string) => {
  if (closing) return;
  closing = true;
  log("shutting_down", { signal });
  // Committed state (including confirmed results) is already durable. Stop
  // accepting work and check a WAL point; guards and workers keep their own
  // processes and will be reconciled on the next start.
  await handle.close();
  lockServer.close();
  process.exit(0);
};
process.on("SIGTERM", () => void shutdown("SIGTERM"));
process.on("SIGINT", () => void shutdown("SIGINT"));
