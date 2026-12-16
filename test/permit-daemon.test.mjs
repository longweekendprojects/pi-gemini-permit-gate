import "./clean-permit-environment.mjs";
import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import fs from "node:fs/promises";
import http from "node:http";
import net from "node:net";
import os from "node:os";
import path from "node:path";
import test from "node:test";
import { fileURLToPath } from "node:url";
import { acquirePermitResponse, releaseGrantedPermit } from "../index.ts";

const root = path.dirname(path.dirname(fileURLToPath(import.meta.url)));
const daemonPath = path.join(root, "permit-daemon.mjs");

const delay = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

async function unusedPort() {
  const server = net.createServer();
  await new Promise((resolve, reject) => {
    server.once("error", reject);
    server.listen(0, "127.0.0.1", resolve);
  });
  const address = server.address();
  assert(address && typeof address === "object");
  const port = address.port;
  await new Promise((resolve) => server.close(resolve));
  assert.ok(port < 8790 || port > 8799, "tests must not use a live daemon port");
  return port;
}

function request(port, method, pathname, payload, extraHeaders = {}) {
  return new Promise((resolve, reject) => {
    const body = payload === undefined ? undefined : JSON.stringify(payload);
    const req = http.request({
      host: "127.0.0.1",
      port,
      method,
      path: pathname,
      timeout: 5000,
      headers: {
        ...(body ? { "content-type": "application/json", "content-length": Buffer.byteLength(body) } : {}),
        ...extraHeaders,
      },
    }, (res) => {
      let text = "";
      res.setEncoding("utf8");
      res.on("data", (chunk) => { text += chunk; });
      res.on("end", () => {
        let json;
        try { json = text ? JSON.parse(text) : {}; }
        catch (error) { reject(error); return; }
        resolve({ status: res.statusCode, body: json });
      });
    });
    req.once("timeout", () => req.destroy(new Error(`request timed out: ${method} ${pathname}`)));
    req.once("error", reject);
    if (body) req.end(body);
    else req.end();
  });
}

const getHealth = (port) => request(port, "GET", "/health").then((response) => response.body);
const acquire = (port, group, session = group, model, resumePermitId) => request(port, "POST", "/acquire", { group, session, model, resumePermitId });
const park = (port, permitId) => request(port, "POST", "/park", { permitId });
const renew = (port, permitId) => request(port, "POST", "/renew", { permitId });
const release = (port, permitId) => request(port, "POST", "/release", { permitId });
const readDaemonLog = (home) => fs.readFile(path.join(home, "agent", "gemini-permit-gate", "permit-daemon.log"), "utf8");

async function waitFor(check, message, timeoutMs = 3000) {
  const deadline = Date.now() + timeoutMs;
  let lastError;
  while (Date.now() < deadline) {
    try {
      const value = await check();
      if (value) return value;
    } catch (error) {
      lastError = error;
    }
    await delay(25);
  }
  throw new Error(`${message}${lastError ? `: ${lastError.message}` : ""}`);
}

function exited(child) {
  if (child.exitCode !== null || child.signalCode !== null) {
    return Promise.resolve({ code: child.exitCode, signal: child.signalCode });
  }
  return new Promise((resolve) => child.once("exit", (code, signal) => resolve({ code, signal })));
}

async function startDaemon(overrides = {}, listenPort = Number(overrides.GEMINI_PERMIT_GATE_PORT)) {
  const port = listenPort || await unusedPort();
  assert.ok(port < 8790 || port > 8799, "tests must not use a live daemon port");
  const home = await fs.mkdtemp(path.join(os.tmpdir(), "pi-gemini-permit-gate-test-"));
  const child = spawn(process.execPath, [daemonPath], {
    env: {
      ...process.env,
      HOME: home,
      PI_CODING_AGENT_DIR: path.join(home, "agent"),
      GEMINI_PERMIT_GATE_PORT: String(port),
      ...overrides,
    },
    stdio: ["ignore", "ignore", "pipe"],
  });
  let stderr = "";
  child.stderr.on("data", (chunk) => { stderr += chunk; });
  await waitFor(async () => (await getHealth(port)).ok, `daemon did not start${stderr ? ` (${stderr})` : ""}`);
  return {
    port,
    home,
    child,
    async stop() {
      if (child.exitCode === null && child.signalCode === null) child.kill("SIGTERM");
      await exited(child);
      await fs.rm(home, { recursive: true, force: true });
    },
  };
}

async function waitForQueued(port, count) {
  return waitFor(async () => {
    const health = await getHealth(port);
    return health.queued === count ? health : undefined;
  }, `queue did not reach ${count}`);
}

// Most scheduling assertions need a single deterministic slot. Throughput
// behavior is asserted separately, against the shipped defaults.
const SERIALIZED = {
  GEMINI_PERMIT_GATE_MIN: "1",
  GEMINI_PERMIT_GATE_MAX: "1",
  GEMINI_PERMIT_GATE_START: "1",
};

test("local admission rejects unsafe headers even without the exact switch file", async (t) => {
  const daemon = await startDaemon();
  t.after(() => daemon.stop());
  const dir = path.join(daemon.home, "agent", "gemini-permit-gate");
  await fs.mkdir(dir, { recursive: true, mode: 0o700 });
  await fs.writeFile(path.join(dir, "require-local-token.typo"), "", { mode: 0o600 });
  const held = await acquire(daemon.port, "holder");
  assert.equal(held.status, 200);
  const payload = { permitId: held.body.permitId, reason: "fixture" };
  for (const [name, headers, body, status] of [
    ["foreign Host", { host: "other.example" }, payload, 400],
    ["wrong Host port", { host: "127.0.0.1:1" }, payload, 400],
    ["Origin", { origin: "https://site.example" }, payload, 403],
    ["empty Origin", { origin: "" }, payload, 403],
    ["non-JSON content type", { "content-type": "text/plain" }, payload, 415],
    ["missing content type", {}, undefined, 415],
  ]) {
    await t.test(name, async () => {
      const rejected = await request(daemon.port, "POST", "/throttle", body, headers);
      const { active, queued, throttles, cooldownMsRemaining } = await getHealth(daemon.port);
      assert.deepEqual({ status: rejected.status, active, queued, throttles, cooldownMsRemaining },
        { status, active: 1, queued: 0, throttles: 0, cooldownMsRemaining: 0 });
    });
  }
  await t.test("health still checks Host and Origin", async () => {
    assert.equal((await request(daemon.port, "GET", "/health", undefined, { host: "other.example" })).status, 400);
    assert.equal((await request(daemon.port, "GET", "/health", undefined, { origin: "null" })).status, 403);
  });
  await t.test("health counts every admission rejection by status", async () => {
    assert.deepEqual((await getHealth(daemon.port)).localRejectionsByStatus, { 400: 3, 403: 3, 415: 2 });
  });
  await t.test("a burst logs one rejection per status", async () => {
    const logged = await waitFor(async () => {
      const lines = (await readDaemonLog(daemon.home)).match(/local request rejected \(\d+\):/g) ?? [];
      return lines.length >= 3 && lines.sort();
    }, "daemon did not log a rejection for each status", 1_000);
    assert.deepEqual(logged, [400, 403, 415].map((status) => `local request rejected (${status}):`));
  });
});

test("local token enforcement stages old clients, admits updated clients, and rolls back live", async (t) => {
  const daemon = await startDaemon({ PI_CODING_AGENT_DIR: "~/agent" });
  t.after(() => daemon.stop());
  const agent = path.join(daemon.home, "agent");
  const dir = path.join(agent, "gemini-permit-gate");
  await t.test("the listening log names the resolved token directory", async () => {
    const line = await waitFor(async () => (await readDaemonLog(daemon.home)).split("\n").find((entry) => entry.includes("permit daemon listening on")), "listening log did not appear", 1_000);
    assert.ok(line.includes(`token directory ${JSON.stringify(dir)}`), "listening log omitted the configured token directory");
  });
  const switchFile = path.join(dir, "require-local-token.on");
  const tokenFile = path.join(dir, "local-token");
  const token = await fs.readFile(tokenFile, "utf8");
  const auth = { authorization: `Bearer ${token}` };
  const wrongAuth = { authorization: `Bearer ${token[0] === "0" ? "1" : "0"}${token.slice(1)}` };
  const initial = await getHealth(daemon.port);
  const old = await acquire(daemon.port, "old-client");
  assert.equal(old.status, 200);
  const renewal = { permitId: old.body.permitId };
  assert.equal((await request(daemon.port, "POST", "/renew", renewal, auth)).body.ok, true);
  assert.equal((await request(daemon.port, "POST", "/renew", renewal, wrongAuth)).body.ok, true);
  assert.equal((await release(daemon.port, old.body.permitId)).body.ok, true);
  const staged = await getHealth(daemon.port);
  await t.test("health counts missing and wrong tokens with enforcement off", () => {
    assert.deepEqual([initial.localControlPostsWithoutValidToken, staged.localControlPostsWithoutValidToken], [0, 3]);
    assert.deepEqual(staged.localRejectionsByStatus, {});
  });
  await fs.writeFile(switchFile, "", { mode: 0o600 });
  const denied = await acquire(daemon.port, "old-client");
  assert.equal(denied.status, 401);
  assert.equal((await request(daemon.port, "POST", "/acquire", { session: "wrong-token" }, wrongAuth)).status, 401);
  const state = await getHealth(daemon.port);
  assert.deepEqual([state.ok, state.active, state.queued, state.granted], [true, 0, 0, 1]);
  await t.test("health counts rejections and invalid tokens with enforcement on", () => {
    assert.deepEqual(state.localRejectionsByStatus, { 401: 2 });
    assert.equal(state.localControlPostsWithoutValidToken, 5);
  });
  assert.equal((await fs.stat(tokenFile)).mode & 0o777, 0o600);

  const previous = process.env.PI_CODING_AGENT_DIR;
  process.env.PI_CODING_AGENT_DIR = agent;
  try {
    const updated = await acquirePermitResponse({ session: "updated-client" }, root, {
      port: daemon.port,
      ensure: async () => {}, // Use only the scratch daemon started by this test.
      wait: async () => assert.fail("updated client did not acquire with the token"),
      signal: AbortSignal.timeout(2_000),
    });
    assert.ok(updated.permitId);
    await releaseGrantedPermit({ port: daemon.port, permitId: updated.permitId }, false, "test");
    assert.equal((await getHealth(daemon.port)).active, 0);
    await fs.unlink(switchFile);
    assert.equal((await acquire(daemon.port, "old-client")).status, 200);
  } finally {
    if (previous === undefined) delete process.env.PI_CODING_AGENT_DIR;
    else process.env.PI_CODING_AGENT_DIR = previous;
  }
});

test("a local token creation failure reaches the daemon log", async (t) => {
  const scratch = await fs.mkdtemp(path.join(os.tmpdir(), "permit-token-failure-"));
  t.after(() => fs.rm(scratch, { recursive: true, force: true }));
  const preload = path.join(scratch, "fail-token-create.cjs");
  // Deny only token publication, so the daemon can still write to the same directory.
  await fs.writeFile(preload, `require("node:fs").linkSync = () => { throw Object.assign(new Error("token publication denied"), { code: "EACCES" }); };`);
  const daemon = await startDaemon({ NODE_OPTIONS: `--require=${JSON.stringify(preload)}` });
  t.after(() => daemon.stop());
  await waitFor(async () => (await readDaemonLog(daemon.home)).includes("Could not create the local permit token"), "token creation failure did not reach the daemon log", 1_000);
});

test("shipped defaults keep several requests in flight and report version 4 health", async (t) => {
  const daemon = await startDaemon();
  t.after(() => daemon.stop());

  const { startedAt, ...health } = await getHealth(daemon.port);
  assert.equal(new Date(startedAt).toISOString(), startedAt);
  assert.deepEqual(health, {
    ok: true, version: 4, active: 0, parked: 0, min: 2, absoluteMin: 1, current: 6, max: 12,
    incident: false, recentThrottles: 0, cooldownMsRemaining: 0, queued: 0, oldestWaitMs: 0, groups: {},
    modelRpm: 54, modelRpmWindowMs: 60000, models: {},
    granted: 0, resumed: 0, released: 0, cancelled: 0, expired: 0, throttles: 0, peakActive: 0, peakQueued: 0,
    peakOldestWaitMs: 0, localRejectionsByStatus: {}, localControlPostsWithoutValidToken: 0,
  });

  // Six concurrent holders must all be granted without any queueing.
  const holders = await Promise.all([
    acquire(daemon.port, "root-a"),
    acquire(daemon.port, "root-b"),
    acquire(daemon.port, "root-c"),
    acquire(daemon.port, "root-d"),
    acquire(daemon.port, "root-e"),
    acquire(daemon.port, "root-f"),
  ]);
  for (const holder of holders) assert.equal(holder.status, 200);
  const busy = await getHealth(daemon.port);
  assert.equal(busy.active, 6);
  assert.equal(busy.queued, 0);
  assert.equal(busy.peakActive, 6);

  for (const holder of holders) await release(daemon.port, holder.body.permitId);
});

test("port 8799 takes the tighter Antigravity concurrency, RPM, and lease defaults", async (t) => {
  const scratch = await fs.mkdtemp(path.join(os.tmpdir(), "permit-antigravity-defaults-"));
  t.after(() => fs.rm(scratch, { recursive: true, force: true }));
  const port = await unusedPort();
  const preload = path.join(scratch, "scratch-listener.cjs");
  // Select the production envelope without ever binding the live port.
  await fs.writeFile(preload, `
    const { Server } = require("node:http");
    const listen = Server.prototype.listen;
    Server.prototype.listen = function(port, ...args) {
      if (port !== 8799) throw new Error("expected the Antigravity pool");
      return listen.call(this, ${port}, ...args);
    };
  `);
  const daemon = await startDaemon({ GEMINI_PERMIT_GATE_PORT: "8799", NODE_OPTIONS: `--require=${JSON.stringify(preload)}` }, port);
  t.after(() => daemon.stop());

  const { current, max, modelRpm } = await getHealth(port);
  assert.deepEqual({ current, max, modelRpm }, { current: 3, max: 6, modelRpm: 24 });
  const held = await acquire(port, "antigravity");
  assert.equal(held.body.permitTtlMs, 90000);
});

test("an isolated failure respects the throughput floor; a sustained outage backs off past it", async (t) => {
  const daemon = await startDaemon({ GEMINI_PERMIT_GATE_START: "3" });
  t.after(() => daemon.stop());

  const throttle = () => request(daemon.port, "POST", "/throttle", { reason: "overloaded", cooldownMs: 8000 });

  // Below the incident threshold this is an unlucky request, not a degraded
  // provider, so the throughput floor must hold.
  await throttle();
  await throttle();
  const transient = await getHealth(daemon.port);
  assert.equal(transient.incident, false);
  assert.equal(transient.current, 2, "an isolated failure must not breach the throughput floor");
  assert(transient.cooldownMsRemaining <= 15000, "a transient must not pause lanes for minutes");

  // Sustained failure is an outage. Pushing the floor at a failing provider
  // yields neither completed work nor recovery, so the floor must give way.
  await throttle();
  await throttle();
  const outage = await getHealth(daemon.port);
  assert.equal(outage.incident, true);
  assert.equal(outage.absoluteMin, 1);
  assert.equal(outage.current, 1, "a sustained outage must back off below the normal floor");
  assert(outage.cooldownMsRemaining > 15000, "an outage must escalate the pause beyond the transient cap");
});

test("incident mode clears after a quiet window and a throttle never raises concurrency", async (t) => {
  const daemon = await startDaemon({ GEMINI_PERMIT_GATE_START: "3", GEMINI_PERMIT_GATE_INCIDENT_WINDOW_MS: "1000" });
  t.after(() => daemon.stop());

  for (let i = 0; i < 3; i++) {
    await request(daemon.port, "POST", "/throttle", { reason: "overloaded", cooldownMs: 1000 });
  }
  const during = await getHealth(daemon.port);
  assert.equal(during.incident, true);
  assert.equal(during.current, 1);

  await delay(1200);
  const after = await getHealth(daemon.port);
  assert.equal(after.incident, false, "incident must clear once failures age out of the window");

  // The normal floor is 2 and concurrency sits at 1, so a naive Math.max would
  // turn this failure report into an increase.
  await request(daemon.port, "POST", "/throttle", { reason: "overloaded", cooldownMs: 1000 });
  const reasserted = await getHealth(daemon.port);
  assert.equal(reasserted.current, 1, "a throttle must never increase concurrency");
});

test("daemon enforces one permit and schedules orchestration roots round-robin", async (t) => {
  const daemon = await startDaemon(SERIALIZED);
  t.after(() => daemon.stop());

  const holder = await acquire(daemon.port, "holder", "holder-session");
  assert.equal(holder.status, 200);

  const pending = new Map();
  const enqueue = async (label, group, session, expectedCount) => {
    pending.set(label, acquire(daemon.port, group, session).then((response) => ({ label, group, response })));
    await waitForQueued(daemon.port, expectedCount);
  };

  await enqueue("A1", "A", "A-leaf-1", 1);
  await enqueue("B1", "B", "B-leaf-1", 2);
  await enqueue("C1", "C", "C-leaf-1", 3);
  await enqueue("D1", "D", "D-leaf-1", 4);
  await enqueue("A2", "A", "A-leaf-2", 5);
  await enqueue("B2", "B", "B-leaf-2", 6);
  await enqueue("C2", "C", "C-leaf-2", 7);
  await enqueue("D2", "D", "D-leaf-2", 8);
  for (let i = 3; i <= 8; i++) await enqueue(`A${i}`, "A", `A-leaf-${i}`, i + 6);

  const queuedHealth = await getHealth(daemon.port);
  assert.equal(queuedHealth.active, 1);
  assert.equal(queuedHealth.current, 1);
  assert.equal(queuedHealth.max, 1);
  assert.equal(queuedHealth.peakActive, 1);
  assert.equal(queuedHealth.groups.A.queued, 8);
  assert.equal(new Set(queuedHealth.groups.A.sessions).size, 8);
  assert.deepEqual(Object.keys(queuedHealth.groups).sort(), ["A", "B", "C", "D", "holder"]);

  await release(daemon.port, holder.body.permitId);
  const order = [];
  while (pending.size) {
    const winner = await Promise.race(pending.values());
    pending.delete(winner.label);
    assert.equal(winner.response.status, 200);
    order.push(winner.group);
    await release(daemon.port, winner.response.body.permitId);
  }

  assert.deepEqual(order.slice(0, 8), ["A", "B", "C", "D", "A", "B", "C", "D"]);
  const finalHealth = await getHealth(daemon.port);
  assert.equal(finalHealth.active, 0);
  assert.equal(finalHealth.queued, 0);
  assert.equal(finalHealth.groups.A.granted, 8);
  assert.equal(finalHealth.groups.B.granted, 2);
  assert.equal(finalHealth.groups.C.granted, 2);
  assert.equal(finalHealth.groups.D.granted, 2);
});

test("parking at current=1 lets a child run and resumes the parent with another RPM grant", async (t) => {
  const daemon = await startDaemon(SERIALIZED);
  t.after(() => daemon.stop());
  const { port } = daemon;
  const model = "gemini-4-neon";
  const parent = (await acquire(port, "root", "parent", model)).body.permitId;
  const child = acquire(port, "root", "child", model);
  await waitForQueued(port, 1);

  assert.equal((await park(port, parent)).body.ok, true);
  const childPermit = (await child).body.permitId;
  assert.equal((await getHealth(port)).parked, 1);

  const peer = acquire(port, "root", "peer", model);
  await waitForQueued(port, 1);
  const continuation = acquire(port, "root", "parent", model, parent);
  await waitForQueued(port, 2);
  await release(port, childPermit);

  const next = await Promise.race([continuation, peer]);
  assert.equal(next.body.permitId, parent, "the resuming parent must lead its group's queue");
  const { active, parked, queued, granted, resumed, models, peakActive } = await getHealth(port);
  assert.deepEqual({ active, parked, queued, granted, resumed, peakActive }, {
    active: 1, parked: 0, queued: 1, granted: 2, resumed: 1, peakActive: 1,
  });
  assert.equal(models[model].used, 3, "parent, child, and continuation each use an RPM slot");
  await release(port, parent);
  await release(port, (await peer).body.permitId);
});

test("releases a grant when its queued client disconnects before the response flushes", async (t) => {
  const home = await fs.mkdtemp(path.join(os.tmpdir(), "pi-gemini-permit-gate-test-"));
  const preload = path.join(home, "delay-grant-response.cjs");
  await fs.writeFile(preload, `const http = require("node:http"); const end = http.ServerResponse.prototype.end; http.ServerResponse.prototype.end = function(chunk, ...args) { if (String(chunk).includes("\\\"permitId\\\"")) { setTimeout(() => end.call(this, chunk, ...args), 100); return this; } return end.call(this, chunk, ...args); };`);
  const port = await unusedPort();
  const child = await startDaemon({ ...SERIALIZED, GEMINI_PERMIT_GATE_PORT: String(port), HOME: home, NODE_OPTIONS: `--require=${preload}` });
  t.after(async () => { await child.stop(); await fs.rm(home, { recursive: true, force: true }); });

  const holder = await acquire(port, "holder");
  const disconnected = new Promise((resolve) => {
    const payload = JSON.stringify({ group: "waiting", session: "waiting" });
    const req = http.request({ host: "127.0.0.1", port, method: "POST", path: "/acquire", headers: { "content-type": "application/json", "content-length": Buffer.byteLength(payload) } });
    req.once("error", resolve);
    req.end(payload);
    child.disconnect = () => req.destroy();
  });
  await waitForQueued(port, 1);
  await release(port, holder.body.permitId);
  await waitFor(async () => (await getHealth(port)).active === 1, "queued request was not granted");
  child.disconnect();
  await disconnected;
  await waitFor(async () => (await getHealth(port)).active === 0, "disconnected grant remained active");
  assert.equal((await getHealth(port)).released, 2);
});

test("throttle paces the next grant and unknown releases are idempotent", async (t) => {
  const daemon = await startDaemon(SERIALIZED);
  t.after(() => daemon.stop());

  const first = await acquire(daemon.port, "first");
  const secondPromise = acquire(daemon.port, "second");
  await waitForQueued(daemon.port, 1);

  const unknown = await release(daemon.port, "not-a-permit");
  assert.equal(unknown.body.ok, false);
  assert.equal((await getHealth(daemon.port)).active, 1);

  const startedAt = Date.now();
  const throttled = await request(daemon.port, "POST", "/throttle", {
    permitId: first.body.permitId,
    reason: "test-overload",
    cooldownMs: 1000,
  });
  assert.equal(throttled.body.ok, true);
  assert(throttled.body.cooldownMsRemaining > 0);

  const second = await secondPromise;
  assert(Date.now() - startedAt >= 800, "queued grant ignored the cooldown");
  await release(daemon.port, second.body.permitId);

  const health = await getHealth(daemon.port);
  assert.equal(health.throttles, 1);
  assert.equal(health.active, 0);
  assert.equal(health.queued, 0);
});

test("eight retries across parking and resumption count as one failure but still pace the pool", async (t) => {
  const daemon = await startDaemon({ GEMINI_PERMIT_GATE_START: "3" });
  t.after(() => daemon.stop());
  const { port } = daemon;
  const model = "gemini-4-neon";
  const permitId = (await acquire(port, "root", "prompt", model)).body.permitId;
  const retry = (controls) => request(port, "POST", "/throttle", {
    permitId, release: false, reason: "acp-rate-limit", cooldownMs: 1000, ...controls,
  });

  await retry();
  assert.equal((await park(port, permitId)).body.ok, true, "the retry must not release the permit");
  for (let i = 0; i < 6; i++) await retry();
  assert.equal((await acquire(port, "root", "prompt", model, permitId)).body.permitId, permitId);
  const last = await retry({ cooldownMs: 12000, reportedRpm: 30 });
  assert.ok(last.body.cooldownMsRemaining > 10000, "coalesced retries must refresh cooldown");

  const { active, current, incident, recentThrottles, throttles, models } = await getHealth(port);
  assert.deepEqual({ active, current, incident, recentThrottles, throttles }, {
    active: 1, current: 2, incident: false, recentThrottles: 1, throttles: 8,
  });
  assert.equal(models[model].limit, 27, "coalesced retries still tighten the model cap");
});

test("renewed leases never expire by request age, while abandoned leases are reclaimed", async (t) => {
  const daemon = await startDaemon({ ...SERIALIZED, GEMINI_PERMIT_GATE_PERMIT_TTL_MS: "100" });
  t.after(() => daemon.stop());

  const first = await acquire(daemon.port, "live-client");
  assert.equal(first.body.permitTtlMs, 100);
  const waiting = acquire(daemon.port, "next-client");
  await waitForQueued(daemon.port, 1);

  // Keep the request alive for three times its TTL. Health calls trigger the
  // sweep, proving age alone cannot expire a lease that still renews.
  for (let i = 0; i < 5; i++) {
    await delay(60);
    assert.equal((await renew(daemon.port, first.body.permitId)).body.ok, true);
    const health = await getHealth(daemon.port);
    assert.equal(health.expired, 0);
    assert.equal(health.active, 1);
    assert.equal(health.queued, 1);
  }

  // Stop renewing to model a dead client. The next sweep reclaims its lease.
  await delay(130);
  const swept = await getHealth(daemon.port);
  assert.equal(swept.expired, 1);
  const next = await waiting;
  assert.equal(next.status, 200);
  const parkedId = next.body.permitId;
  assert.equal((await park(daemon.port, parkedId)).body.ok, true);
  assert.equal((await renew(daemon.port, parkedId)).body.ok, true);
  await delay(130);
  const afterParkedExpiry = await getHealth(daemon.port);
  assert.equal(afterParkedExpiry.parked, 0);
  assert.equal(afterParkedExpiry.expired, 2);
  const fresh = await acquire(daemon.port, "root", "next-client", undefined, parkedId);
  assert.ok(fresh.body.permitId && fresh.body.permitId !== parkedId);
});

test("authenticated shutdown drains queued clients with an explicit retry response", async (t) => {
  const daemon = await startDaemon(SERIALIZED);
  t.after(() => daemon.stop());
  const first = await acquire(daemon.port, "active");
  assert(first.body.permitId);
  const waiting = acquire(daemon.port, "queued");
  await waitForQueued(daemon.port, 1);

  const dir = path.join(daemon.home, "agent", "gemini-permit-gate");
  const token = await fs.readFile(path.join(dir, "local-token"), "utf8");
  await fs.writeFile(path.join(dir, "require-local-token.on"), "");
  assert.equal((await request(daemon.port, "POST", "/shutdown", {})).status, 401);
  assert.deepEqual((await request(daemon.port, "POST", "/shutdown", {}, { authorization: `Bearer ${token}` })).body, { ok: true });
  const response = await waiting;
  assert.equal(response.status, 503);
  assert.equal(response.body.retry, true);
  assert.equal((await exited(daemon.child)).code, 0);
});

test("a second daemon on the same port exits cleanly without replacing the first", async (t) => {
  const daemon = await startDaemon(SERIALIZED);
  t.after(() => daemon.stop());

  const second = spawn(process.execPath, [daemonPath], {
    env: {
      ...process.env,
      HOME: daemon.home,
      PI_CODING_AGENT_DIR: path.join(daemon.home, "agent"),
      GEMINI_PERMIT_GATE_PORT: String(daemon.port),
    },
    stdio: "ignore",
  });
  const result = await exited(second);
  assert.equal(result.code, 0);
  assert.equal((await getHealth(daemon.port)).ok, true);
});

test("per-model sliding-window RPM paces one model without blocking another model", async (t) => {
  const daemon = await startDaemon({
    GEMINI_PERMIT_GATE_MIN: "4",
    GEMINI_PERMIT_GATE_START: "4",
    GEMINI_PERMIT_GATE_MAX: "4",
    GEMINI_PERMIT_GATE_MODEL_RPM: "2",
    GEMINI_PERMIT_GATE_MODEL_RPM_WINDOW_MS: "350",
  });
  t.after(() => daemon.stop());

  const first = await acquire(daemon.port, "g1", "s1", "gemini-4-carbon");
  const second = await acquire(daemon.port, "g1", "s2", "gemini-4-carbon");
  await release(daemon.port, first.body.permitId);
  await release(daemon.port, second.body.permitId);

  // Third carbon request must wait for the 350ms sliding window even though concurrency slots are free.
  const startedWait = Date.now();
  const thirdCarbon = acquire(daemon.port, "g1", "s3", "gemini-4-carbon");
  await waitForQueued(daemon.port, 1);

  // A neon request in the same group must bypass the RPM-paced carbon request immediately.
  const neon = await acquire(daemon.port, "g1", "s4", "gemini-4-neon");
  assert.equal(neon.status, 200);
  assert.ok(neon.body.waitedMs < 150, `different model was blocked by carbon RPM (${neon.body.waitedMs}ms)`);
  await release(daemon.port, neon.body.permitId);

  const grantedCarbon = await thirdCarbon;
  assert.equal(grantedCarbon.status, 200);
  assert.ok(Date.now() - startedWait >= 250, "carbon grant did not wait for the sliding window");
  await release(daemon.port, grantedCarbon.body.permitId);

  const health = await getHealth(daemon.port);
  assert.equal(health.modelRpm, 2);
  assert.equal(health.models["gemini-4-carbon"].limit, 2);
  assert.equal(health.models["gemini-4-neon"].limit, 2);
});

test("throttle with reportedRpm tightens only the reported model cap", async (t) => {
  const daemon = await startDaemon({
    GEMINI_PERMIT_GATE_MIN: "2",
    GEMINI_PERMIT_GATE_START: "2",
    GEMINI_PERMIT_GATE_MAX: "2",
    GEMINI_PERMIT_GATE_MODEL_RPM: "54",
  });
  t.after(() => daemon.stop());

  const permit = await acquire(daemon.port, "g1", "s1", "gemini-4-hydrogen");
  await request(daemon.port, "POST", "/throttle", {
    permitId: permit.body.permitId,
    reason: "assistant-rate-limit",
    cooldownMs: 1000,
    reportedRpm: 30,
  });

  const health = await getHealth(daemon.port);
  assert.equal(health.models["gemini-4-hydrogen"].limit, 27);
  assert.equal(health.modelRpm, 54);
});
