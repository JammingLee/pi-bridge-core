import assert from "node:assert/strict";
import { mkdirSync, mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterEach, describe, it } from "node:test";
import { acquireSessionLease, isQqDaemonRunning, isQqSessionPath, releaseSessionLease, requestSessionHandoff, startHandoffWatcher } from "../src/index.js";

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
});

describe("QQ handoff", () => {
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
