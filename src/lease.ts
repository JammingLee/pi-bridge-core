import { createHash } from "node:crypto";
import { closeSync, existsSync, mkdirSync, openSync, readFileSync, readdirSync, unlinkSync, writeFileSync } from "node:fs";
import { homedir } from "node:os";
import { dirname, join, resolve } from "node:path";

export interface SessionLease {
  sessionPath: string;
  owner: string;
  pid: number;
  updatedAt: number;
}

export function getAgentDir(env: NodeJS.ProcessEnv = process.env): string {
  return resolve(env.PI_CODING_AGENT_DIR || join(homedir(), ".pi", "agent"));
}

function leaseDirectory(): string {
  return join(getAgentDir(), "session-leases");
}

function leasePath(sessionPath: string): string {
  const key = createHash("sha256").update(resolve(sessionPath)).digest("hex");
  return join(leaseDirectory(), `${key}.json`);
}

export function readSessionLease(sessionPath: string): SessionLease | undefined {
  try {
    return JSON.parse(readFileSync(leasePath(sessionPath), "utf8")) as SessionLease;
  } catch {
    return undefined;
  }
}

export function isLeaseOwnerAlive(lease: SessionLease): boolean {
  if (!Number.isInteger(lease.pid) || lease.pid <= 0) return false;
  try {
    process.kill(lease.pid, 0);
    return true;
  } catch {
    return false;
  }
}

export function acquireSessionLease(sessionPath: string, owner: string, pid = process.pid): boolean {
  const path = leasePath(sessionPath);
  mkdirSync(dirname(path), { recursive: true, mode: 0o700 });
  for (let attempt = 0; attempt < 50; attempt++) {
    const current = readSessionLease(sessionPath);
    if (current && current.owner !== owner && isLeaseOwnerAlive(current)) return false;
    if (current && existsSync(path)) unlinkSync(path);
    let fd: number | undefined;
    try {
      fd = openSync(path, "wx", 0o600);
      const lease: SessionLease = { sessionPath: resolve(sessionPath), owner, pid, updatedAt: Date.now() };
      writeFileSync(fd, `${JSON.stringify(lease, null, 2)}\n`);
      closeSync(fd);
      return true;
    } catch (error) {
      if (fd !== undefined) {
        try { closeSync(fd); } catch {}
        try { unlinkSync(path); } catch {}
      }
      if ((error as NodeJS.ErrnoException).code !== "EEXIST") throw error;
      Atomics.wait(new Int32Array(new SharedArrayBuffer(4)), 0, 0, 10);
    }
  }
  return false;
}

export function releaseSessionLease(sessionPath: string, owner: string): void {
  const current = readSessionLease(sessionPath);
  if (!current || current.owner !== owner) return;
  try { unlinkSync(leasePath(sessionPath)); } catch {}
}

export function releaseLeasesForPid(pid: number): void {
  const directory = leaseDirectory();
  if (!existsSync(directory)) return;
  for (const name of readdirSync(directory)) {
    if (!name.endsWith(".json")) continue;
    try {
      const lease = JSON.parse(readFileSync(join(directory, name), "utf8")) as SessionLease;
      if (lease.pid === pid) unlinkSync(join(directory, name));
    } catch {}
  }
}

export function assertSessionLease(sessionPath: string, owner: string, pid = process.pid): void {
  if (!acquireSessionLease(sessionPath, owner, pid)) {
    const current = readSessionLease(sessionPath);
    throw new Error(`Session is leased by ${current?.owner || "another process"}: ${sessionPath}`);
  }
}
