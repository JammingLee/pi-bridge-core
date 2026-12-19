import assert from "node:assert/strict";
import { Worker } from "node:worker_threads";
import { mkdirSync, mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterEach, describe, it } from "node:test";
import { acquireSessionLease, isQqDaemonRunning, isQqSessionPath, readSessionLease, releaseSessionLease, releaseLeasesForPid, requestSessionHandoff, startHandoffWatcher, transferSessionLease } from "../src/index.js";

const dirs: string[] = [];
const oldAgentDir = process.env.PI_CODING_AGENT_DIR;
afterEach(() => {
  for (const dir of dirs.splice(0)) rmSync(dir, { recursive: true, force: true });
  if (oldAgentDir === undefined) delete process.env.PI_CODING_AGENT_DIR;
  else process.env.PI_CODING_AGENT_DIR = oldAgentDir;
});

function tempAgentDir(): string {
  const dir = mkdtempSync(join(tmpdir(), "pi-bridge-core-"));
  dirs.push(dir);
  process.env.PI_CODING_AGENT_DIR = dir;
  return dir;
}

describe("session lease", () => {
  it("keeps concurrent lease acquire/transfer/release operations exclusive", async () => {
    tempAgentDir();
    const moduleUrl = new URL("../src/index.js", import.meta.url).href;
    const shared = new SharedArrayBuffer(8);
    const source = [
      'const { parentPort, workerData } = require("node:worker_threads");',
      '(async () => {',
      'const core = await import(workerData.moduleUrl);',
      'const state = new Int32Array(workerData.shared);',
      'for (let i = 0; i < 25; i++) {',
      'const owner = "worker:" + workerData.id;',
      'while (!core.acquireSessionLease("/tmp/concurrent.jsonl", owner)) Atomics.wait(state, 1, 0, 1);',
      'if (Atomics.add(state, 0, 1) !== 0) throw new Error("Concurrent writers");',
      'if (!core.transferSessionLease("/tmp/concurrent.jsonl", owner, owner + ":next")) throw new Error("Transfer failed");',
      'core.releaseSessionLease("/tmp/concurrent.jsonl", owner);',
      'if (core.readSessionLease("/tmp/concurrent.jsonl").owner !== owner + ":next") throw new Error("Wrong release removed lease");',
      'Atomics.sub(state, 0, 1);',
      'core.releaseSessionLease("/tmp/concurrent.jsonl", owner + ":next");',
      'Atomics.add(state, 1, 1);',
      '}',
      'parentPort.postMessage("done");',
      '})().catch(error => { throw error; });',
    ].join("\n");
    await Promise.all(Array.from({ length: 4 }, (_, id) => new Promise<void>((resolve, reject) => {
      const worker = new Worker(source, { eval: true, workerData: { moduleUrl, shared, id } });
      worker.once("error", reject);
      worker.once("exit", (code) => code === 0 ? resolve() : reject(new Error("Worker failed: " + code)));
    })));
    assert.equal(new Int32Array(shared)[1], 100);
  });

  it("QQ cleanup preserves TUI leases in the same process", () => {
    tempAgentDir();
    acquireSessionLease("/tmp/qq-cleanup.jsonl", "qq:test");
    acquireSessionLease("/tmp/tui-cleanup.jsonl", "tui:test");
    releaseLeasesForPid(process.pid, "qq:");
    assert.equal(readSessionLease("/tmp/qq-cleanup.jsonl"), undefined);
    assert.equal(readSessionLease("/tmp/tui-cleanup.jsonl")?.owner, "tui:test");
  });

  it("serializes owners and releases by owner", () => {
    tempAgentDir();
    const sessionPath = "/tmp/session.jsonl";
    assert.equal(acquireSessionLease(sessionPath, "qq:1", process.pid), true);
    assert.equal(acquireSessionLease(sessionPath, "wechat:2", process.pid), false);
    releaseSessionLease(sessionPath, "qq:1");
    assert.equal(acquireSessionLease(sessionPath, "wechat:2", process.pid), true);
  });

  it("reclaims a dead owner lease", () => {
    tempAgentDir();
    const sessionPath = "/tmp/session.jsonl";
    assert.equal(acquireSessionLease(sessionPath, "qq:dead", 99999999), true);
    assert.equal(acquireSessionLease(sessionPath, "wechat:live", process.pid), true);
  });

  it("transfers a live lease atomically to the TUI owner", () => {
    tempAgentDir();
    const sessionPath = "/tmp/session-transfer.jsonl";
    assert.equal(acquireSessionLease(sessionPath, "wechat:1", process.pid), true);
    assert.equal(transferSessionLease(sessionPath, "wechat:1", "tui:2", process.pid), true);
    assert.equal(readSessionLease(sessionPath)?.owner, "tui:2");
    assert.equal(transferSessionLease(sessionPath, "wechat:1", "tui:3", process.pid), false);
  });
});

describe("QQ handoff", () => {
  it("completes 100 consecutive QQ to TUI handoffs without sharing ownership", async () => {
    const agentDir = tempAgentDir();
    const qqDir = join(agentDir, "qq");
    mkdirSync(qqDir, { recursive: true });
    const sessionPath = join(agentDir, "stress.jsonl");
    writeFileSync(join(qqDir, "state.json"), JSON.stringify({ sessions: { qq: sessionPath } }));
    writeFileSync(join(qqDir, "gateway.json"), JSON.stringify({ owner: { heartbeatAt: new Date().toISOString() } }));
    const stop = startHandoffWatcher((path) => releaseSessionLease(path, "qq:test"), 1);
    try {
      for (let i = 0; i < 100; i++) {
        assert.equal(acquireSessionLease(sessionPath, "qq:test"), true);
        const result = await requestSessionHandoff(sessionPath, 3_000, { owner: "tui:test", pid: process.pid });
        assert.equal(result.released, true);
        assert.equal(readSessionLease(sessionPath)?.owner, "tui:test");
        assert.equal(acquireSessionLease(sessionPath, "qq:test"), false);
        releaseSessionLease(sessionPath, "qq:test");
        assert.equal(readSessionLease(sessionPath)?.owner, "tui:test");
        releaseSessionLease(sessionPath, "tui:test");
      }
    } finally { stop(); }
  });

  it("detects QQ sessions and completes a handoff request", async () => {
    const agentDir = tempAgentDir();
    const qqDir = join(agentDir, "qq");
    mkdirSync(qqDir, { recursive: true });
    const sessionPath = join(agentDir, "sessions", "qq.jsonl");
    writeFileSync(join(qqDir, "state.json"), JSON.stringify({ sessions: { qq: sessionPath } }));
    writeFileSync(join(qqDir, "gateway.json"), JSON.stringify({ owner: { status: "connected", heartbeatAt: new Date().toISOString() } }));
    assert.equal(isQqSessionPath(sessionPath), true);
    assert.equal(isQqDaemonRunning(), true);
    let released = "";
    const stop = startHandoffWatcher((path) => { released = path; }, 20);
    try {
      const result = await requestSessionHandoff(sessionPath, 3_000);
      assert.deepEqual(result, { requested: true, released: true });
      assert.equal(released, sessionPath);
    } finally {
      stop();
    }
  });
});
