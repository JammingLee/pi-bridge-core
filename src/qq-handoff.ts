import { randomUUID } from "node:crypto";
import { existsSync, mkdirSync, readFileSync, readdirSync, renameSync, unlinkSync, writeFileSync } from "node:fs";
import { dirname, join, resolve } from "node:path";
import { getAgentDir } from "./lease.js";
import { acquireSessionLease } from "./lease.js";

interface QqState {
  sessions?: Record<string, string>;
}

interface QqGateway {
  owner?: { status?: string; heartbeatAt?: string };
}

export interface HandoffResult {
  requested: boolean;
  released: boolean;
}

export interface HandoffLease { owner: string; pid: number }

function qqDirectory(): string {
  return join(getAgentDir(), "qq");
}

function handoffDirectory(): string {
  return join(qqDirectory(), "handoff");
}

function readJson<T>(path: string): T | undefined {
  try {
    return JSON.parse(readFileSync(path, "utf8")) as T;
  } catch {
    return undefined;
  }
}

export function qqSessionPaths(): string[] {
  const state = readJson<QqState>(join(qqDirectory(), "state.json"));
  return Object.values(state?.sessions || {}).map((path) => resolve(path));
}

export function isQqSessionPath(sessionPath: string): boolean {
  return qqSessionPaths().includes(resolve(sessionPath));
}

export function isQqDaemonRunning(): boolean {
  const gateway = readJson<QqGateway>(join(qqDirectory(), "gateway.json"));
  if (!gateway?.owner?.heartbeatAt) return false;
  const heartbeat = Date.parse(gateway.owner.heartbeatAt);
  return Number.isFinite(heartbeat) && Date.now() - heartbeat < 60_000;
}

function atomicWrite(path: string, value: unknown): void {
  mkdirSync(dirname(path), { recursive: true, mode: 0o700 });
  const temp = `${path}.${process.pid}.${randomUUID()}.tmp`;
  writeFileSync(temp, `${JSON.stringify(value, null, 2)}\n`, { mode: 0o600 });
  renameSync(temp, path);
}

export async function requestSessionHandoff(sessionPath: string, timeoutMs = 35_000, lease?: HandoffLease): Promise<HandoffResult> {
  if (!isQqSessionPath(sessionPath)) return { requested: false, released: false };
  if (!isQqDaemonRunning()) return { requested: false, released: false };
  const directory = handoffDirectory();
  mkdirSync(directory, { recursive: true, mode: 0o700 });
  const id = randomUUID();
  const requestPath = join(directory, `${id}.request.json`);
  const resultPath = join(directory, `${id}.result.json`);
  atomicWrite(requestPath, { sessionPath: resolve(sessionPath), requestedAt: Date.now(), ...(lease ? { lease } : {}) });
  const deadline = Date.now() + timeoutMs;
  try {
    while (Date.now() < deadline) {
      const result = readJson<{ ok: boolean; error?: string }>(resultPath);
      if (result) {
        if (!result.ok) throw new Error(result.error || "QQ session handoff failed");
        return { requested: true, released: true };
      }
      await new Promise((resolvePromise) => setTimeout(resolvePromise, 100));
    }
    throw new Error("QQ session handoff timed out");
  } finally {
    try { unlinkSync(requestPath); } catch {}
    try { unlinkSync(resultPath); } catch {}
  }
}

export function startHandoffWatcher(handler: (sessionPath: string) => Promise<void> | void, intervalMs = 250): () => void {
  const directory = handoffDirectory();
  mkdirSync(directory, { recursive: true, mode: 0o700 });
  let busy = false;
  const timer = setInterval(() => {
    if (busy) return;
    busy = true;
    void (async () => {
      try {
        for (const name of readdirSync(directory)) {
          if (!name.endsWith(".request.json")) continue;
          const id = name.slice(0, -".request.json".length);
          const requestPath = join(directory, name);
          const resultPath = join(directory, `${id}.result.json`);
          try {
            const request = readJson<{ sessionPath?: string; lease?: HandoffLease }>(requestPath);
            if (!request?.sessionPath) throw new Error("Invalid handoff request");
            await handler(resolve(request.sessionPath));
            if (request.lease && !acquireSessionLease(resolve(request.sessionPath), request.lease.owner, request.lease.pid)) {
              throw new Error("Could not acquire the requested session lease after handoff");
            }
            atomicWrite(resultPath, { ok: true });
          } catch (error) {
            atomicWrite(resultPath, { ok: false, error: error instanceof Error ? error.message : String(error) });
          } finally {
            try { unlinkSync(requestPath); } catch {}
          }
        }
      } finally {
        busy = false;
      }
    })();
  }, intervalMs);
  timer.unref?.();
  return () => clearInterval(timer);
}
