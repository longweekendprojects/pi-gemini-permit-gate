import "./clean-permit-environment.mjs";
import assert from "node:assert/strict";
import fs from "node:fs";
import http from "node:http";
import os from "node:os";
import path from "node:path";
import { PassThrough, Readable } from "node:stream";
import test from "node:test";
import permitGate, {
  acquirePermitResponse,
  gateDecision,
  parseProviderPorts,
  parseReportedRpm,
  releaseGrantedPermit,
  renewPermit,
  resolveGroup,
} from "../index.ts";

function context(sessionId) {
  return { sessionManager: { getSessionId: () => sessionId } };
}

let configImport = 0;
async function loadConfiguredGate(providerPorts) {
  const previous = process.env.GEMINI_PERMIT_GATE_PROVIDER_PORTS;
  process.env.GEMINI_PERMIT_GATE_PROVIDER_PORTS = providerPorts;
  try {
    return await import(`../index.ts?provider-ports-test=${configImport++}`);
  } finally {
    if (previous === undefined) delete process.env.GEMINI_PERMIT_GATE_PROVIDER_PORTS;
    else process.env.GEMINI_PERMIT_GATE_PROVIDER_PORTS = previous;
  }
}

async function hookHandlers(gate) {
  const handlers = new Map();
  const events = new Map();
  await gate({
    on(name, handler) { handlers.set(name, handler); },
    events: {
      on(name, handler) { events.set(name, handler); return () => events.delete(name); },
      emit(name, data) { events.get(name)?.(data); },
    },
    registerCommand() {},
  });
  handlers.emitEvent = (name, data) => events.get(name)?.(data);
  return handlers;
}

function isolateAgentDirectory(t) {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), "gemini-policy-"));
  const previous = process.env.PI_CODING_AGENT_DIR;
  process.env.PI_CODING_AGENT_DIR = dir;
  t.after(() => {
    if (previous === undefined) delete process.env.PI_CODING_AGENT_DIR;
    else process.env.PI_CODING_AGENT_DIR = previous;
    fs.rmSync(dir, { recursive: true, force: true });
  });
}

test("only recognized subagent children inherit an orchestration group", () => {
  assert.equal(resolveGroup(context("child-leaf"), "parent-root", true), "parent-root");
  assert.equal(resolveGroup(context("top-level"), "stale-root", false), "top-level");
  assert.equal(resolveGroup(context("child-without-root"), "", true), "child-without-root");
});

test("unmapped parents export their group", async () => {
  const handlers = new Map();
  await permitGate({
    on(name, handler) { handlers.set(name, handler); },
    registerCommand() {},
  });
  const previousGroup = process.env.GEMINI_PERMIT_GATE_GROUP;
  try {
    process.env.GEMINI_PERMIT_GATE_GROUP = "stale-inherited-root";
    await handlers.get("session_start")({}, {
      ...context("local-root"),
      model: { provider: "local-model" },
      hasUI: false,
    });
    assert.equal(process.env.GEMINI_PERMIT_GATE_GROUP, "local-root");
  } finally {
    if (previousGroup === undefined) delete process.env.GEMINI_PERMIT_GATE_GROUP;
    else process.env.GEMINI_PERMIT_GATE_GROUP = previousGroup;
  }
});

test("provider-port configuration distinguishes defaults, valid omissions, and invalid blocks", () => {
  const defaults = parseProviderPorts(undefined);
  assert.equal(defaults.kind, "valid");
  assert.deepEqual([...defaults.ports], [
    ["google-ai-ultra", 8798],
    ["antigravity", 8799],
  ]);
  assert.deepEqual(gateDecision("google-ai-ultra", defaults), { kind: "gate", port: 8798 });
  assert.deepEqual(gateDecision("antigravity", defaults), { kind: "gate", port: 8799 });
  assert.deepEqual(gateDecision("custom-provider", defaults), { kind: "bypass" });
  assert.deepEqual(gateDecision(undefined, defaults), { kind: "bypass" });

  const explicit = parseProviderPorts("custom-provider:9001,custom.pool:65535");
  assert.equal(explicit.kind, "valid");
  assert.deepEqual([...explicit.ports], [
    ["custom-provider", 9001],
    ["custom.pool", 65535],
  ]);
  assert.deepEqual(gateDecision("google-ai-ultra", explicit), { kind: "bypass" });
  assert.deepEqual(gateDecision("antigravity", explicit), { kind: "bypass" });
  assert.deepEqual(gateDecision("alternate-provider", explicit), { kind: "bypass" });
  assert.deepEqual(gateDecision("custom-provider", explicit), { kind: "gate", port: 9001 });

  for (const value of ["google-ai-ultra:9000, invalid", "custom-provider:0,custom.pool:65535", "alternate-provider:65536"]) {
    const config = parseProviderPorts(value);
    assert.equal(config.kind, "invalid", `${value} must not retain a partial map`);
    assert.equal(gateDecision("google-ai-ultra", config).kind, "block", `${value} must block google-ai-ultra`);
    assert.equal(gateDecision("antigravity", config).kind, "block", `${value} must block antigravity`);
  }
  const customConfig = parseProviderPorts("bad-entry, custom.pool:9001");
  assert.equal(customConfig.kind, "invalid");
  assert.equal(gateDecision("custom.pool", customConfig).kind, "block");
  assert.equal(gateDecision("unrelated-provider", customConfig).kind, "bypass");
});

test("malformed provider-port config blocks the default and named providers until abort", async () => {
  const configuredGate = await loadConfiguredGate("custom-provider:9000, bad-entry");
  const handlers = await hookHandlers(configuredGate.default);
  const beforeProviderRequest = handlers.get("before_provider_request");
  const errors = [];

  for (const provider of ["google-ai-ultra", "antigravity", "custom-provider", "bad-entry"]) {
    const controller = new AbortController();
    const statuses = [];
    const pending = beforeProviderRequest({}, {
      model: { provider },
      signal: controller.signal,
      hasUI: true,
      ui: {
        setStatus: (key, status) => statuses.push({ key, status }),
        notify: (message, level) => errors.push({ message, level }),
      },
    });
    const outcome = await Promise.race([
      pending.then(() => "returned"),
      new Promise((resolve) => setTimeout(() => resolve("pending"), 20)),
    ]);
    assert.equal(outcome, "pending", `${provider} must stay blocked`);
    assert.deepEqual(statuses[0], {
      key: "gemini-permit-gate",
      status: `Gemini (${provider}) gate: blocked; invalid GEMINI_PERMIT_GATE_PROVIDER_PORTS`,
    });
    controller.abort();
    await pending;
    assert.deepEqual(statuses.at(-1), { key: "gemini-permit-gate", status: undefined });
  }

  assert.equal(errors.length, 1);
  assert.equal(errors[0].level, "error");
  assert.match(errors[0].message, /Fix GEMINI_PERMIT_GATE_PROVIDER_PORTS and restart Pi, or restart Pi with GEMINI_PERMIT_GATE_DISABLE=1 to bypass the gate\./);
});

test("empty and duplicate provider-port maps block dispatch and identify the bad entry", async (t) => {
  isolateAgentDirectory(t);
  const probe = t.mock.method(http, "get", (_url, _options, onResponse) => {
    onResponse(Readable.from(['{"ok":true}']));
    return new PassThrough();
  });
  const post = t.mock.method(http, "request", () => { throw new Error("unexpected local permit POST"); });
  for (const [value, badEntry] of [["", "empty entry"], ["custom-provider:9000,custom-provider:9001", "custom-provider:9001"]]) {
    await t.test(value || "empty map", { timeout: 2_000 }, async () => {
      const { default: configuredGate } = await loadConfiguredGate(value);
      const handlers = await hookHandlers(configuredGate);
      const controller = new AbortController();
      const notices = [];
      const dispatch = t.mock.fn();
      const ctx = { model: { provider: "google-ai-ultra" }, signal: controller.signal, hasUI: true, ui: { notify(message) { notices.push(message); } } };
      const hostRun = (async () => {
        try { await handlers.get("before_provider_request")({}, ctx); } catch {} // Pi logs and swallows hook exceptions.
        if (!controller.signal.aborted) dispatch();
      })();
      try {
        await new Promise((resolve) => setImmediate(resolve));
        assert.equal(dispatch.mock.callCount(), 0);
        assert.equal(probe.mock.callCount(), 0);
        assert.equal(post.mock.callCount(), 0);
        assert.ok(notices[0]?.includes(badEntry), `expected a diagnostic naming ${badEntry}`);
      } finally {
        controller.abort();
        await hostRun;
        probe.mock.resetCalls();
        post.mock.resetCalls();
      }
      assert.equal(dispatch.mock.callCount(), 0);
    });
  }
});

test("Google AI Ultra throttles transient failures without pacing plan failures", async (t) => {
  isolateAgentDirectory(t);
  t.mock.method(http, "get", (_url, _options, onResponse) => {
    onResponse(Readable.from(['{"ok":true,"version":4}']));
    return new PassThrough();
  });
  const posts = [];
  t.mock.method(http, "request", (url, _options, onResponse) => {
    const { pathname } = new URL(url);
    const request = new PassThrough();
    request.on("data", (chunk) => posts.push({ pathname, body: JSON.parse(chunk.toString()) }));
    request.on("finish", () => {
      const body = pathname === "/acquire" ? { permitId: "permit" } : { ok: true };
      onResponse(Readable.from([JSON.stringify(body)]));
    });
    return request;
  });
  const handlers = await hookHandlers(permitGate);
  for (const [name, errorMessage, pathname, reason, cooldownMs] of [
    ["per-minute 429", "429 RESOURCE_EXHAUSTED: Per-minute request limit exceeded", "/throttle", "assistant-rate-limit", 10000],
    ["Google gRPC 429 with e.g. check quota", "transport error (ResourceExhausted, HTTP 429): Resource has been exhausted (e.g. check quota).: RESOURCE_EXHAUSTED (code 429): Resource has been exhausted (e.g. check quota).", "/throttle", "assistant-rate-limit", 10000],
    ["monthly allowance 429", "429: You have reached your monthly Google AI Ultra allowance. Request ID: ab503cd.", "/release", "assistant-end"],
    ["model not on plan", "429: This model is not available on the Google AI Ultra plan", "/release", "assistant-end"],
    ["503 overload", "HTTP 503 from upstream", "/throttle", "assistant-overloaded", 8000],
  ]) {
    await t.test(name, async () => {
      posts.length = 0;
      const ctx = { model: { provider: "google-ai-ultra" }, hasUI: false, signal: AbortSignal.timeout(1000) };
      await handlers.get("before_provider_request")({}, ctx);
      await handlers.get("message_end")({ message: { role: "assistant", stopReason: "error", errorMessage } }, ctx);
      assert.deepEqual(posts.map((post) => post.pathname), ["/acquire", pathname]);
      assert.deepEqual(posts[1].body, { permitId: "permit", reason, ...(cooldownMs === undefined ? {} : { cooldownMs }) });
    });
  }

  await t.test("in-flight antigravity:throttle event reports /throttle without releasing active permit", async () => {
    posts.length = 0;
    const ctx = { model: { provider: "antigravity", id: "gemini-4-neon" }, hasUI: false, signal: AbortSignal.timeout(1000) };
    await handlers.get("before_provider_request")({}, ctx);
    handlers.emitEvent("antigravity:throttle", {
      provider: "antigravity",
      model: "gemini-4-neon",
      reason: "transport error (ResourceExhausted, HTTP 429): Resource has been exhausted (e.g. check quota).",
      delayMs: 12000,
    });
    await new Promise((resolve) => setImmediate(resolve));
    assert.deepEqual(posts.map((post) => post.pathname), ["/acquire", "/throttle"]);
    assert.deepEqual(posts[1].body, { permitId: "permit", release: false, reason: "acp-rate-limit", cooldownMs: 12000, model: "gemini-4-neon" });
    await handlers.get("agent_end")({}, ctx);
    assert.equal(posts[2].pathname, "/release");
  });
});

test("in-process factories keep separate permits through tool rounds and provider switches", async (t) => {
  isolateAgentDirectory(t);
  const previousGroup = process.env.GEMINI_PERMIT_GATE_GROUP;
  t.after(() => {
    if (previousGroup === undefined) delete process.env.GEMINI_PERMIT_GATE_GROUP;
    else process.env.GEMINI_PERMIT_GATE_GROUP = previousGroup;
  });
  const agyPort = "18799";
  const ultraPort = "18798";
  const { default: gate } = await loadConfiguredGate(`antigravity:${agyPort},google-ai-ultra:${ultraPort}`);
  t.mock.method(http, "get", (_url, _options, onResponse) => {
    onResponse(Readable.from(['{"ok":true,"version":4}']));
    return new PassThrough();
  });
  const posts = [];
  t.mock.method(http, "request", (url, _options, onResponse) => {
    const { port, pathname } = new URL(url);
    const request = new PassThrough();
    let json = "";
    request.on("data", (chunk) => { json += chunk; });
    request.on("finish", () => {
      const body = JSON.parse(json);
      posts.push({ port, pathname, body });
      const response = pathname === "/acquire"
        ? { permitId: body.resumePermitId ?? `${port}-${body.session}` }
        : { ok: true };
      onResponse(Readable.from([JSON.stringify(response)]));
    });
    return request;
  });
  const parent = await hookHandlers(gate);
  const child = await hookHandlers(gate);
  const agy = { provider: "antigravity", id: "gemini-4-neon" };
  const parentCtx = { ...context("parent"), model: agy, hasUI: true, ui: { setStatus() {} }, signal: AbortSignal.timeout(2000) };
  const childCtx = { ...context("child"), model: agy, hasUI: false, signal: AbortSignal.timeout(2000) };
  await parent.get("session_start")({}, parentCtx);
  await child.get("session_start")({}, childCtx);
  assert.equal(process.env.GEMINI_PERMIT_GATE_GROUP, "parent");

  await Promise.all([
    parent.get("before_provider_request")({}, parentCtx),
    child.get("before_provider_request")({}, childCtx),
  ]);
  assert.deepEqual(posts.splice(0).map(({ port, pathname, body }) => [port, pathname, body.group, body.session]).sort(), [
    [agyPort, "/acquire", "child", "child"],
    [agyPort, "/acquire", "parent", "parent"],
  ]);

  const toolUse = { message: { role: "assistant", stopReason: "toolUse", provider: "antigravity" } };
  await parent.get("message_end")(toolUse, parentCtx);
  await child.get("agent_end")({}, childCtx);
  await parent.get("before_provider_request")({}, parentCtx);
  assert.deepEqual(posts.splice(0).map(({ port, pathname, body }) => [port, pathname, body.permitId ?? body.resumePermitId]), [
    [agyPort, "/park", `${agyPort}-parent`],
    [agyPort, "/release", `${agyPort}-child`],
    [agyPort, "/acquire", `${agyPort}-parent`],
  ]);

  await parent.get("message_end")(toolUse, parentCtx);
  await parent.get("before_provider_request")({}, { ...parentCtx, model: { provider: "google-ai-ultra" } });
  await parent.get("before_provider_request")({}, { ...parentCtx, model: { provider: "anthropic" } });
  assert.deepEqual(posts.map(({ port, pathname, body }) => [port, pathname, body.permitId, body.reason]), [
    [agyPort, "/park", `${agyPort}-parent`, undefined],
    [agyPort, "/release", `${agyPort}-parent`, "pool-switch"],
    [ultraPort, "/acquire", undefined, undefined],
    [ultraPort, "/release", `${ultraPort}-parent`, "provider-switch"],
  ]);
  await parent.get("session_shutdown")({}, parentCtx);
});

test("granted permits keep their original port for renewal, release, throttling, and abort cleanup", async () => {
  const calls = [];
  const post = async (port, pathName, body, timeoutMs) => {
    calls.push({ port, pathName, body, timeoutMs });
    if (pathName === "/renew") return { ok: false };
  };
  const permit = { permitId: "granted-on-custom-port", port: 9001 };

  await renewPermit(permit, post);
  assert.equal(permit.lostLease, true, "a negative renewal marks the old lease lost");
  await releaseGrantedPermit(permit, false, "assistant-end", undefined, post);
  await releaseGrantedPermit(permit, true, "assistant-rate-limit", 1000, post);

  const controller = new AbortController();
  await assert.rejects(acquirePermitResponse({}, "/unused", {
    port: permit.port,
    signal: controller.signal,
    request: async () => { controller.abort(); return { permitId: "aborted-after-grant" }; },
    release: async (port, permitId) => { calls.push({ port, pathName: "/release", body: { permitId }, timeoutMs: 5000 }); },
  }), { name: "AbortError" });

  assert.deepEqual(calls, [
    { port: 9001, pathName: "/renew", body: { permitId: "granted-on-custom-port" }, timeoutMs: 5000 },
    { port: 9001, pathName: "/release", body: { permitId: "granted-on-custom-port", reason: "assistant-end", cooldownMs: undefined }, timeoutMs: 5000 },
    { port: 9001, pathName: "/throttle", body: { permitId: "granted-on-custom-port", reason: "assistant-rate-limit", cooldownMs: 1000 }, timeoutMs: 5000 },
    { port: 9001, pathName: "/release", body: { permitId: "aborted-after-grant" }, timeoutMs: 5000 },
  ]);
});

test("permit acquisition remains pending instead of returning control to the provider", async () => {
  let requests = 0;
  let warnings = 0;
  let transportCalls = 0;
  const never = new Promise(() => {});

  // Model Pi's runner: provider transport happens only after the hook resolves.
  const hostRun = (async () => {
    await acquirePermitResponse({ group: "root", session: "leaf" }, "/unused", {
      warningAfterAttempts: 3,
      retryMs: 1,
      request: async () => { requests++; return { retry: true }; },
      ensure: async () => {},
      wait: async () => requests >= 3 ? never : undefined,
      onUnavailable: () => { warnings++; },
    });
    transportCalls++;
  })();

  await new Promise((resolve) => setImmediate(resolve));
  assert.equal(requests, 3);
  assert.equal(warnings, 1);
  assert.equal(transportCalls, 0);
  const outcome = await Promise.race([
    hostRun.then(() => "returned"),
    new Promise((resolve) => setTimeout(() => resolve("still-pending"), 20)),
  ]);
  assert.equal(outcome, "still-pending");
  assert.equal(transportCalls, 0);
});

test("permit acquisition can recover after reporting prolonged unavailability", async () => {
  let requests = 0;
  let warnings = 0;
  const response = await acquirePermitResponse({ group: "root", session: "leaf" }, "/unused", {
    warningAfterAttempts: 3,
    retryMs: 1,
    request: async () => ++requests === 4 ? { permitId: "recovered" } : { retry: true },
    ensure: async () => {},
    wait: async () => {},
    onUnavailable: () => { warnings++; },
  });
  assert.equal(response.permitId, "recovered");
  assert.equal(requests, 4);
  assert.equal(warnings, 1);
});

test("a local acquire refusal reports its reason once and still waits for a permit", async () => {
  const notices = [];
  const noticesWhileWaiting = [];
  let attempts = 0;
  const response = await acquirePermitResponse({}, "/unused", {
    warningAfterAttempts: 2,
    ensure: async () => {},
    request: async () => ++attempts === 4 ? { permitId: "recovered" } : { ok: false, error: "Local permit token required" },
    onUnavailable: (message) => notices.push(message),
    wait: async () => { noticesWhileWaiting.push(notices.length); },
  });
  assert.equal(response.permitId, "recovered");
  assert.match(notices[0] ?? "", /Local permit token required/);
  assert.deepEqual(noticesWhileWaiting, [1, 1, 1]);
  assert.equal(notices.length, 1);
});

test("aborting an acquire stops the in-flight request and retry loop", async () => {
  const controller = new AbortController();
  let requests = 0;
  const pending = acquirePermitResponse({ group: "root", session: "leaf" }, "/unused", {
    signal: controller.signal,
    request: async (_path, _body, signal) => {
      requests++;
      return new Promise((_resolve, reject) => signal?.addEventListener("abort", () => reject(Object.assign(new Error("aborted"), { name: "AbortError" })), { once: true }));
    },
    ensure: async () => { throw new Error("must not retry after abort"); },
    wait: async () => { throw new Error("must not sleep after abort"); },
  });
  await new Promise((resolve) => setImmediate(resolve));
  controller.abort();
  await assert.rejects(pending, { name: "AbortError" });
  assert.equal(requests, 1);
});

test("parseReportedRpm extracts Google per-minute limits from 429 error messages", () => {
  assert.equal(
    parseReportedRpm({
      stopReason: "error",
      errorMessage: "429 Rate limit exceeded for model gemini-4-carbon (limit: 60 requests per minute). Please retry in 29s or upgrade your tier at https://ai.dev/rate-limit.",
    }),
    60,
  );
  assert.equal(parseReportedRpm({ stopReason: "error", errorMessage: "Monthly Google AI Ultra allowance reached" }), undefined);
  assert.equal(parseReportedRpm({ stopReason: "stop", errorMessage: "limit: 60 requests per minute" }), undefined);
});
