import { createHash, randomUUID } from "node:crypto";
import { existsSync, mkdirSync, readFileSync, readdirSync, renameSync, rmdirSync, statSync, unlinkSync, writeFileSync } from "node:fs";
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

const LEASE_HEARTBEAT_TIMEOUT_MS = 60_000;

export function isLeaseOwnerAlive(lease: SessionLease): boolean {
  if (!Number.isInteger(lease.pid) || lease.pid <= 0) return false;
  try {
    process.kill(lease.pid, 0);
    return true;
  } catch (error) {
    return (error as NodeJS.ErrnoException).code === "EPERM";
  }
}

export function isLeaseExpired(lease: SessionLease): boolean {
  if (!Number.isInteger(lease.updatedAt) || lease.updatedAt <= 0) return true;
  return Date.now() - lease.updatedAt > LEASE_HEARTBEAT_TIMEOUT_MS;
}

// All mutations share this guard; stale cleanup uses unique markers so it
// cannot remove a new owner's marker after another process recovers the guard.
function withLeaseGuard<T>(sessionPath: string, action: () => T): T {
  const path = leasePath(sessionPath);
  mkdirSync(dirname(path), { recursive: true, mode: 0o700 });
  const guard = path + ".lock";
  for (let attempt = 0; attempt < 100; attempt++) {
    let marker: string | undefined;
    try {
      mkdirSync(guard, { mode: 0o700 });
      const inode = statSync(guard).ino;
      marker = join(guard, process.pid + "-" + randomUUID());
      writeFileSync(marker, String(process.pid), { mode: 0o600, flag: "wx" });
      if (statSync(guard).ino !== inode) throw new Error("Lease guard changed during acquisition");
    } catch (error) {
      if (marker) { try { unlinkSync(marker); } catch {} }
      const code = (error as NodeJS.ErrnoException).code;
      if (code !== "EEXIST" && code !== "ENOENT") throw error;
      try {
        const names = readdirSync(guard);
        for (const name of names) {
          const pid = Number(name.split("-")[0]);
          if (Number.isInteger(pid) && pid > 0 && !isLeaseOwnerAlive({ pid } as SessionLease)) {
            try { unlinkSync(join(guard, name)); } catch {}
          }
        }
        // An empty guard can be between mkdir and marker creation. Give that
        // process time to write before treating an empty guard as abandoned.
        if (names.length || Date.now() - statSync(guard).mtimeMs > 30_000) {
          try { rmdirSync(guard); } catch {}
        }
      } catch {}
      Atomics.wait(new Int32Array(new SharedArrayBuffer(4)), 0, 0, 10);
      continue;
    }
    try { return action(); }
    finally {
      try { unlinkSync(marker!); } catch {}
      try { rmdirSync(guard); } catch {}
    }
  }
  throw new Error("Timed out acquiring session lease guard");
}

function writeLease(sessionPath: string, owner: string, pid: number): void {
  const path = leasePath(sessionPath);
  const temp = path + "." + process.pid + "." + randomUUID() + ".tmp";
  const lease: SessionLease = { sessionPath: resolve(sessionPath), owner, pid, updatedAt: Date.now() };
  try {
    writeFileSync(temp, JSON.stringify(lease) + "\n", { mode: 0o600, flag: "wx" });
    renameSync(temp, path);
  } finally { try { unlinkSync(temp); } catch {} }
}

export function heartbeatSessionLease(sessionPath: string, owner: string, pid = process.pid): void {
  withLeaseGuard(sessionPath, () => {
    const current = readSessionLease(sessionPath);
    if (!current || current.owner !== owner || current.pid !== pid) return;
    writeLease(sessionPath, owner, pid);
  });
}

export function acquireSessionLease(sessionPath: string, owner: string, pid = process.pid): boolean {
  return withLeaseGuard(sessionPath, () => {
    const current = readSessionLease(sessionPath);
    if (current && isLeaseOwnerAlive(current) && !isLeaseExpired(current)) {
      return current.owner === owner && current.pid === pid;
    }
    if (!current && existsSync(leasePath(sessionPath))) throw new Error("Invalid session lease file");
    writeLease(sessionPath, owner, pid);
    return true;
  });
}

export function releaseSessionLease(sessionPath: string, owner: string): void {
  withLeaseGuard(sessionPath, () => {
    if (readSessionLease(sessionPath)?.owner !== owner) return;
    try { unlinkSync(leasePath(sessionPath)); } catch (error) {
      if ((error as NodeJS.ErrnoException).code !== "ENOENT") throw error;
    }
  });
}

export function transferSessionLease(sessionPath: string, currentOwner: string, nextOwner: string, nextPid = process.pid): boolean {
  return withLeaseGuard(sessionPath, () => {
    const current = readSessionLease(sessionPath);
    if (!current) return false;
    if (current.owner === nextOwner && current.pid === nextPid) return true;
    if (current.owner !== currentOwner) return false;
    writeLease(sessionPath, nextOwner, nextPid);
    return true;
  });
}

export function releaseLeasesForPid(pid: number, ownerPrefix?: string): void {
  const directory = leaseDirectory();
  if (!existsSync(directory)) return;
  for (const name of readdirSync(directory)) {
    if (!name.endsWith(".json")) continue;
    let lease: SessionLease;
    try { lease = JSON.parse(readFileSync(join(directory, name), "utf8")) as SessionLease; }
    catch { continue; }
    if (lease.pid === pid && (!ownerPrefix || lease.owner.startsWith(ownerPrefix))) {
      releaseSessionLease(lease.sessionPath, lease.owner);
    }
  }
}

export function assertSessionLease(sessionPath: string, owner: string, pid = process.pid): void {
  if (!acquireSessionLease(sessionPath, owner, pid)) {
    const current = readSessionLease(sessionPath);
    throw new Error(`Session is leased by ${current?.owner || "another process"}: ${sessionPath}`);
  }
}
