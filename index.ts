// Google AI Ultra permit gate.
//
// Before a request to google-ai-ultra goes out, the session acquires a permit
// from a local daemon that caps cross-session concurrency. When no permit is
// available, the request waits locally rather than adding provider load.
// Transient errors briefly throttle the gate, and a clean window raises
// concurrency again. The gate does not proxy HTTP, touch credentials, or
// modify provider payloads. Providers outside the configured map bypass it.
//
// Requests are scheduled round-robin across orchestration groups, so a session
// that fans out many Gemini subagents gets one share overall rather than one per
// child process. A subagent inherits its parent's group through
// GEMINI_PERMIT_GATE_GROUP; set that variable by hand only to deliberately join
// an existing group.
//
// Enabled by default. Opt out for a session:
//   GEMINI_PERMIT_GATE_DISABLE=1 pi
//
// Tune the concurrency envelope (read by the daemon on first spawn):
//   GEMINI_PERMIT_GATE_MAX=1 GEMINI_PERMIT_GATE_START=1 pi
// Kill the daemon (it restarts on demand) after changing these:
//   pkill -f gemini-permit-gate/permit-daemon.mjs
//
// Inspect the gate in-session:
//   /gemini-permit

import type { ExtensionAPI, ExtensionContext } from "@earendil-works/pi-coding-agent";
import { spawn } from "node:child_process";
import fs from "node:fs";
import http from "node:http";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { LOCAL_HOST, localAuthorization } from "./local-request-auth.mjs";

const DISABLED = process.env.GEMINI_PERMIT_GATE_DISABLE === "1";
const DEFAULT_PROVIDER_PORTS = new Map<string, number>([
  ["google-ai-ultra", 8798],
  ["antigravity", 8799],
]);
const BUILT_IN_GEMINI_PROVIDERS = new Set(DEFAULT_PROVIDER_PORTS.keys());

export type ProviderPortConfig =
  | { kind: "valid"; ports: Map<string, number> }
  | { kind: "invalid"; blockedProviders: Set<string>; reason: string };
export type GateDecision =
  | { kind: "gate"; port: number }
  | { kind: "bypass" }
  | { kind: "block"; reason: string };

// An explicit map replaces the defaults. A malformed map does not fall back to
// a partial configuration: google-ai-ultra and names in that value remain
// blocked until the configuration is fixed or the gate is disabled.
function providersNamedIn(value: string): Set<string> {
  const providers = new Set(BUILT_IN_GEMINI_PROVIDERS);
  for (const entry of value.split(",")) {
    const provider = entry.trim().match(/^([A-Za-z0-9][A-Za-z0-9._-]*)/)?.[1];
    if (provider) providers.add(provider);
  }
  return providers;
}

export function parseProviderPorts(value: string | undefined): ProviderPortConfig {
  if (value === undefined) return { kind: "valid", ports: new Map(DEFAULT_PROVIDER_PORTS) };
  const ports = new Map<string, number>();
  for (const entry of value.split(",")) {
    const trimmed = entry.trim();
    const match = trimmed.match(/^([A-Za-z0-9][A-Za-z0-9._-]*):(\d+)$/);
    const port = match ? Number(match[2]) : NaN;
    if (!match || !Number.isInteger(port) || port < 1 || port > 65535 || ports.has(match[1])) {
      return { kind: "invalid", blockedProviders: providersNamedIn(value), reason: `Invalid GEMINI_PERMIT_GATE_PROVIDER_PORTS entry: ${trimmed ? JSON.stringify(trimmed) : "(empty entry)"}` };
    }
    ports.set(match[1], port);
  }
  return { kind: "valid", ports };
}

const PROVIDER_PORT_CONFIG = parseProviderPorts(process.env.GEMINI_PERMIT_GATE_PROVIDER_PORTS);
const VERBOSE = process.env.GEMINI_PERMIT_GATE_VERBOSE === "1";
const GROUP_ENV = "GEMINI_PERMIT_GATE_GROUP";
const MIN_DAEMON_VERSION = 4;
function positiveEnvInt(name: string, fallback: number, minimum: number): number {
  const parsed = Number.parseInt(process.env[name] || "", 10);
  return Number.isFinite(parsed) ? Math.max(minimum, parsed) : fallback;
}
const ACQUIRE_WARNING_ATTEMPTS = positiveEnvInt("GEMINI_PERMIT_GATE_ACQUIRE_WARNING_ATTEMPTS", 600, 1);
const ACQUIRE_RETRY_MS = positiveEnvInt("GEMINI_PERMIT_GATE_ACQUIRE_RETRY_MS", 500, 10);

// Capture the inherited group once, at module load, before this process exports
// its own. Honor it only in a recognized subagent child: any other process may
// have picked the value up from an unrelated pi through the environment, and
// trusting that would silently merge two independent top-level sessions into
// one scheduling lane.
const INHERITED_GROUP = process.env[GROUP_ENV];
const IS_SUBAGENT_CHILD = process.env.PI_SUBAGENT_CHILD === "1";

const UI_ROOT_GROUP_KEY = Symbol.for("pi-gemini-permit-gate.ui-root-group");
const globalRootState = globalThis as typeof globalThis & { [UI_ROOT_GROUP_KEY]?: string };

// Scheduling identity is the session id, not the session pathname. Descendants
// live under the root session's directory only in the default layout;
// --session-dir, an explicit --session path, and --no-session all break that,
// and a branched session gets a fresh id. getSessionId() is always present.
//
// Policy for session replacement in a live process: a subagent child keeps its
// spawning root, so process lineage is preserved; a top-level session that runs
// /new, /resume, or /fork becomes its own root, so replacing a session cannot
// keep charging its work to a group the operator has moved on from.
export function resolveGroup(ctx: any, inheritedGroup = INHERITED_GROUP, isSubagentChild = IS_SUBAGENT_CHILD): string {
  const own = ctx.sessionManager.getSessionId();
  if (isSubagentChild && inheritedGroup) return inheritedGroup;
  return own;
}

export function gateDecision(provider: string | undefined, config = PROVIDER_PORT_CONFIG): GateDecision {
  if (!provider) return { kind: "bypass" };
  if (config.kind === "valid") {
    const port = config.ports.get(provider);
    return port ? { kind: "gate", port } : { kind: "bypass" };
  }
  return config.blockedProviders.has(provider) ? { kind: "block", reason: config.reason } : { kind: "bypass" };
}

function invalidConfigStatus(provider: string): string {
  return `${providerLabel(provider)} gate: blocked; invalid GEMINI_PERMIT_GATE_PROVIDER_PORTS`;
}

function invalidConfigRecovery(reason: string): string {
  return `${reason}. Fix GEMINI_PERMIT_GATE_PROVIDER_PORTS and restart Pi, or restart Pi with GEMINI_PERMIT_GATE_DISABLE=1 to bypass the gate.`;
}

function setGateStatus(ctx: any, provider: string | undefined, decision: GateDecision): void {
  if (!ctx.hasUI) return;
  // A ready gate stays silent; the footer shows the gate only while it waits, holds a permit, or is blocked.
  if (decision.kind === "block") ctx.ui.setStatus("gemini-permit-gate", invalidConfigStatus(provider!));
  else ctx.ui.setStatus("gemini-permit-gate", undefined);
}

function waitForAbort(signal?: AbortSignal): Promise<void> {
  return new Promise((resolve) => {
    if (isAborted(signal)) { resolve(); return; }
    signal?.addEventListener("abort", () => resolve(), { once: true });
  });
}

function providerLabel(provider: string): string {
  return `Gemini (${provider})`;
}

function getJson<T = any>(port: number, pathName = "/health", timeoutMs = 1000): Promise<T | undefined> {
  return new Promise((resolve) => {
    const req = http.get(`http://${LOCAL_HOST}:${port}${pathName}`, { timeout: timeoutMs }, (res) => {
      let buf = "";
      res.setEncoding("utf8");
      res.on("data", (c) => { buf += c; });
      res.on("end", () => { try { resolve(buf ? JSON.parse(buf) : undefined); } catch { resolve(undefined); } });
    });
    req.on("timeout", () => { req.destroy(); resolve(undefined); });
    req.on("error", () => resolve(undefined));
  });
}

export function postJson<T = any>(port: number, pathName: string, body: any, timeoutMs = 7200000, signal?: AbortSignal): Promise<T> {
  return new Promise((resolve, reject) => {
    if (signal?.aborted) { reject(abortError()); return; }
    const payload = JSON.stringify(body || {});
    const authorization = localAuthorization();
    const req = http.request(`http://${LOCAL_HOST}:${port}${pathName}`, {
      method: "POST",
      timeout: timeoutMs,
      headers: { "content-type": "application/json", "content-length": Buffer.byteLength(payload), ...(authorization ? { authorization } : {}) },
    }, (res) => {
      let buf = "";
      res.setEncoding("utf8");
      res.on("data", (c) => { buf += c; });
      res.on("end", () => {
        try { resolve(buf ? JSON.parse(buf) : {}); } catch (err) { reject(err); }
      });
    });
    // Attach the error listener first and reject before destroying, so a cancelled wait never
    // surfaces as an uncaught exception that exits the agent process.
    req.on("error", reject);
    const abort = () => { reject(abortError()); req.destroy(); };
    signal?.addEventListener("abort", abort, { once: true });
    req.on("timeout", () => req.destroy(new Error("permit acquire timed out")));
    req.on("close", () => signal?.removeEventListener("abort", abort));
    req.end(payload);
  });
}
function abortError() { return Object.assign(new Error("permit acquisition aborted"), { name: "AbortError" }); }
function isAborted(signal?: AbortSignal) { return signal?.aborted === true; }
function waitForRetry(ms: number, signal?: AbortSignal): Promise<void> {
  return new Promise((resolve, reject) => {
    if (isAborted(signal)) { reject(abortError()); return; }
    const timer = setTimeout(done, ms);
    const abort = () => { clearTimeout(timer); done(abortError()); };
    function done(error?: Error) { signal?.removeEventListener("abort", abort); error ? reject(error) : resolve(); }
    signal?.addEventListener("abort", abort, { once: true });
  });
}

// The daemon must run under Node. Inside a compiled host such as Pi-Bolt, process.execPath is the
// agent binary itself: spawning it with the daemon path starts a new agent session, which loads this
// gate and spawns again, without end. Use process.execPath only when it is Node, else Node from PATH.
export function resolveNodeBinary(execPath = process.execPath, searchPath = process.env.PATH ?? ""): string {
  const isNode = (file: string) => /^node(\.exe)?$/i.test(path.basename(file));
  if (isNode(execPath)) return execPath;
  for (const dir of searchPath.split(path.delimiter)) {
    if (!dir) continue;
    const candidate = path.join(dir, process.platform === "win32" ? "node.exe" : "node");
    try { fs.accessSync(candidate, fs.constants.X_OK); if (fs.statSync(candidate).isFile()) return candidate; } catch {}
  }
  throw new Error(`cannot start the permit daemon: ${execPath} is not Node and no node binary is on PATH`);
}

function isCurrentDaemon(health: any): boolean {
  return Number(health.version || 0) >= MIN_DAEMON_VERSION;
}

async function ensureDaemon(dir: string, port: number): Promise<void> {
  const health = await getJson(port);
  if (health?.ok) {
    if (isCurrentDaemon(health)) return;
    // A daemon that predates /shutdown must be stopped by the rollout. Don't
    // repeatedly spawn a replacement while that listener still owns the port.
    const shutdown = await postJson(port, "/shutdown", {}, 1000).catch(() => undefined);
    if (!shutdown?.ok) return;
  }
  const child = spawn(resolveNodeBinary(), [path.join(dir, "permit-daemon.mjs")], {
    detached: true,
    stdio: "ignore",
    env: { ...process.env, GEMINI_PERMIT_GATE_PORT: String(port) },
  });
  child.unref();
}

type Permit = {
  permitId: string;
  port: number;
  model?: string;
  parked?: boolean;
  lostLease?: boolean;
  renewTimer?: ReturnType<typeof setInterval>;
};
type PermitPost = (port: number, pathName: string, body: any, timeoutMs: number) => Promise<any>;
type AcquireOptions = {
  warningAfterAttempts?: number;
  retryMs?: number;
  request?: (pathName: string, body: any, signal?: AbortSignal) => Promise<any>;
  ensure?: (dir: string) => Promise<void>;
  wait?: (ms: number, signal?: AbortSignal) => Promise<unknown>;
  onUnavailable?: (message: string) => void;
  release?: (port: number, permitId: string) => Promise<unknown>;
  port?: number;
  signal?: AbortSignal;
};

// Exported for a focused fail-closed test. Production callers use the defaults.
export async function acquirePermitResponse(body: any, dir: string, options: AcquireOptions = {}): Promise<any> {
  const warningAfterAttempts = options.warningAfterAttempts ?? ACQUIRE_WARNING_ATTEMPTS;
  const retryMs = options.retryMs ?? ACQUIRE_RETRY_MS;
  const signal = options.signal;
  const port = options.port ?? 0;
  const request = options.request ?? (async (pathName, payload, requestSignal) => {
    const health = await getJson(port);
    if (!health?.ok) return undefined;
    if (isCurrentDaemon(health)) return postJson(port, pathName, payload, 7200000, requestSignal);
    // Older daemons cannot park and would release on in-flight throttles.
    return { error: `stop the older permit daemon on port ${port} to upgrade to v${MIN_DAEMON_VERSION}` };
  });
  const ensure = options.ensure ?? ((daemonDir) => ensureDaemon(daemonDir, port));
  const release = options.release ?? ((releasePort, permitId) => postJson(releasePort, "/release", { permitId }, 5000));
  const wait = options.wait ?? waitForRetry;
  let warning: "unavailable" | "refused" | undefined;

  // Pi's before_provider_request runner logs and swallows handler exceptions.
  // Therefore failure must remain pending, not throw: returning control without
  // a permit would let the native provider send the request ungated. Keep
  // retrying across daemon restarts and report prolonged unavailability once.
  for (let attempt = 1; ; attempt++) {
    if (isAborted(signal)) throw abortError();
    let res: any;
    try { res = await request("/acquire", body, signal); } catch (error) {
      if (isAborted(signal) || (error as Error)?.name === "AbortError") throw abortError();
    }
    if (res?.permitId) {
      if (isAborted(signal)) {
        await release(port, res.permitId).catch(() => {});
        throw abortError();
      }
      return res;
    }

    if (isAborted(signal)) throw abortError();
    if (warning !== "refused" && typeof res?.error === "string" && res.error) {
      warning = "refused";
      try { options.onUnavailable?.(`Gemini permit gate on port ${port} refused acquisition: ${res.error}. Provider request remains blocked.`); } catch {}
    }
    try { await ensure(dir); } catch {}
    if (!warning && attempt >= warningAfterAttempts) {
      warning = "unavailable";
      try {
        options.onUnavailable?.(`Gemini permit gate unavailable after ${attempt} attempts; provider request remains blocked`);
      } catch {}
    }
    await wait(retryMs, signal);
  }
}

export async function renewPermit(permit: Permit, post: PermitPost = postJson): Promise<void> {
  try {
    const response = await post(permit.port, "/renew", { permitId: permit.permitId }, 5000);
    if (response?.ok === false) permit.lostLease = true;
  } catch {
    // A transport failure alone doesn't confirm the daemon lost the lease.
  }
}

export async function releaseGrantedPermit(permit: Permit, throttle: boolean, reason: string, cooldownMs: number | undefined, post: PermitPost = postJson, reportedRpm?: number): Promise<void> {
  try {
    const payload = throttle
      ? { permitId: permit.permitId, reason, cooldownMs, ...(permit.model ? { model: permit.model } : {}), ...(reportedRpm ? { reportedRpm } : {}) }
      : { permitId: permit.permitId, reason, cooldownMs };
    await post(permit.port, throttle ? "/throttle" : "/release", payload, 5000);
  } catch {
    // The daemon may have restarted; do not block the session on release cleanup.
  }
}

type ProviderFailure = "rate-limit" | "overloaded";
export function parseReportedRpm(message: any): number | undefined {
  if (message?.stopReason !== "error" || !message?.errorMessage) return undefined;
  const match = String(message.errorMessage).match(/\blimit:\s*(\d+)\s+requests?\s+per\s+minute\b/i);
  if (!match) return undefined;
  const rpm = Number.parseInt(match[1], 10);
  return Number.isFinite(rpm) && rpm > 0 ? rpm : undefined;
}
function classifyProviderFailure(message: any): ProviderFailure | undefined {
  if (message?.stopReason !== "error" || !message?.errorMessage) return undefined;
  const text = String(message.errorMessage);
  // Plan and allowance failures are not transient, even alongside a status code.
  if (/reached (?:your monthly|today's) .*?(?:allowance|limit)|monthly google ai ultra allowance reached|is not available on the google ai ultra plan|(?:weekly|five[- ]hour|5[- ]hour) limit/i.test(text)) return undefined;
  if (/overloaded|service unavailable|bad gateway|internal error|high demand|capacity exhausted|500|502|503|504/i.test(text)) return "overloaded";
  // Strip Google's generic "(e.g. check quota)" parenthetical so transient
  // RESOURCE_EXHAUSTED (HTTP 429) responses still trigger rate-limit backoff,
  // while hard billing/quota errors stay excluded.
  const normalized = text.replace(/\(e\.g\.\s*check quota\)/gi, "");
  if (/rate.?limit|rate_limit|too many requests|resource.?exhausted|429/i.test(normalized) && !/quota|billing|balance|insufficient/i.test(normalized)) return "rate-limit";
  return undefined;
}
function cooldownForFailure(failure: ProviderFailure): number {
  // Short pacing after a provider throttle. A cooldown stops every session, so
  // it is charged to the whole machine: one transient must not cost minutes of
  // queue time across every lane. Concurrency backoff, not a long freeze, is the
  // real control, and Pi's own retry absorbs the occasional failure.
  if (failure === "overloaded") return Number(process.env.GEMINI_PERMIT_GATE_OVERLOADED_COOLDOWN_MS || 8 * 1000);
  return Number(process.env.GEMINI_PERMIT_GATE_RATE_LIMIT_COOLDOWN_MS || 10 * 1000);
}

// One pool's slice of /gemini-permit output, so the command body stays a plain
// read of every mapped account.
function formatPoolStatus(provider: string, port: number, health: any, group: string): string[] {
  const header = `${provider} (127.0.0.1:${port}):`;
  if (!health?.ok) return [`${header} daemon stopped (starts on the next ${provider} request).`];
  const groupLines = (Object.entries(health.groups || {}) as [string, any][])
    .sort((a, b) => Number(b[1].queued || 0) - Number(a[1].queued || 0))
    .map(([id, g]) => {
      const mark = id === group ? "*" : " ";
      const wait = Math.round(Number(g.oldestWaitMs || 0) / 1000);
      const sessions = Number(g.sessions?.length || 0);
      return `    ${mark} ${id}: active ${g.active}, queued ${g.queued}${sessions > 1 ? ` (${sessions} sessions)` : ""}, granted ${g.granted}, oldest wait ${wait}s`;
    });
  const modelLines = Object.entries(health.models || {})
    .sort(([a], [b]) => a.localeCompare(b))
    .map(([id, m]: [string, any]) => {
      const wait = Number(m?.waitMs || 0) > 0 ? `, next slot ${Math.ceil(Number(m.waitMs) / 1000)}s` : "";
      return `    ${id}: ${m?.used ?? 0}/${m?.limit ?? 0} rpm${wait}`;
    });
  return [
    header,
    `  concurrency ${health.current}/${health.max}, active ${health.active}, queued ${health.queued}`,
    `  cooldown remaining ${Math.round(Number(health.cooldownMsRemaining || 0) / 1000)}s`,
    `  granted ${health.granted}, released ${health.released}, throttles ${health.throttles}, expired ${health.expired}`,
    `  peak active ${health.peakActive}, peak queued ${health.peakQueued}, peak wait ${Math.round(Number(health.peakOldestWaitMs || 0) / 1000)}s`,
    ...(modelLines.length ? ["  Models (sliding 60s window):", ...modelLines] : []),
    groupLines.length ? "  Groups (one per top-level session; * = this session):" : "  Groups: none active",
    ...groupLines,
  ];
}

export default async function (pi: ExtensionAPI) {
  if (DISABLED) return;

  const dir = path.dirname(fileURLToPath(import.meta.url));
  let activePermit: Permit | undefined;
  let sessionId = "unknown";
  let group = "unknown";
  let invalidConfigReported = false;

  async function blockProviderRequest(ctx: ExtensionContext, provider: string, reason: string): Promise<void> {
    try { ctx.ui.setStatus("gemini-permit-gate", invalidConfigStatus(provider)); } catch {}
    if (!invalidConfigReported) {
      invalidConfigReported = true;
      const message = invalidConfigRecovery(reason);
      try { if (ctx.hasUI) ctx.ui.notify(message, "error"); else process.stderr.write(`${message}\n`); } catch {}
    }
    let signal: AbortSignal | undefined;
    try { signal = ctx.signal; } catch {}
    await waitForAbort(signal);
    try { ctx.ui?.setStatus?.("gemini-permit-gate", undefined); } catch {}
  }

  function startPermitRenewal(permit: Permit, permitTtlMs: number): ReturnType<typeof setInterval> | undefined {
    if (!Number.isFinite(permitTtlMs) || permitTtlMs <= 0) return undefined;
    const renewEveryMs = Math.max(10, Math.min(60000, Math.floor(permitTtlMs / 3)));
    const timer = setInterval(() => {
      if (activePermit === permit && !permit.lostLease) void renewPermit(permit);
    }, renewEveryMs);
    timer.unref?.();
    return timer;
  }

  async function acquirePermit(ctx: ExtensionContext, provider: string, port: number): Promise<void> {
    const previous = activePermit;
    if ((previous && !previous.parked && !previous.lostLease) || isAborted(ctx.signal)) return;
    const label = providerLabel(provider);
    const modelId = ctx.model?.id;
    const model = typeof modelId === "string" ? modelId.trim() || undefined : undefined;
    ctx.ui?.setStatus?.("gemini-permit-gate", `${label}: waiting for permit...`);
    try {
      const res = await acquirePermitResponse({
        group, session: sessionId, cwd: ctx.cwd,
        ...(model ? { model } : {}),
        ...(previous?.parked && !previous.lostLease ? { resumePermitId: previous.permitId } : {}),
      }, dir, {
        port,
        signal: ctx.signal,
        onUnavailable: (message) => {
          ctx.ui?.setStatus?.("gemini-permit-gate", `${label}: blocked; permit gate unavailable`);
          ctx.ui?.notify?.(message, "error");
        },
      });
      if (isAborted(ctx.signal)) {
        await postJson(port, "/release", { permitId: res.permitId }, 5000).catch(() => {});
        return;
      }
      if (previous?.renewTimer) clearInterval(previous.renewTimer);
      // Replace the lease so a late /renew reply cannot mark the new grant lost.
      activePermit = { permitId: String(res.permitId), port, model, parked: false, lostLease: false };
      activePermit.renewTimer = startPermitRenewal(activePermit, Number(res.permitTtlMs || 0));
      const waited = Number(res.waitedMs || 0);
      ctx.ui?.setStatus?.("gemini-permit-gate", waited > 1000 ? `${label}: permit after ${Math.round(waited / 1000)}s` : `${label}: permit active`);
      if (VERBOSE) ctx.ui?.notify?.(`${label} permit granted after ${waited}ms`, "info");
    } catch (error) {
      if (!isAborted(ctx.signal) && (error as Error)?.name !== "AbortError") throw error;
    } finally {
      if (isAborted(ctx.signal)) ctx.ui?.setStatus?.("gemini-permit-gate", undefined);
    }
  }

  async function releasePermit(throttle: boolean, reason: string, cooldownMs?: number, reportedRpm?: number): Promise<void> {
    const permit = activePermit;
    if (!permit) return;
    activePermit = undefined;
    if (permit.renewTimer) clearInterval(permit.renewTimer);
    await releaseGrantedPermit(permit, throttle, reason, cooldownMs, postJson, reportedRpm);
  }

  pi.on("session_start", async (_event, ctx) => {
    sessionId = ctx.sessionManager.getSessionId();
    group = resolveGroup(ctx);
    // Even an ungated parent exports a group, but a headless child inside the
    // same process must not overwrite the UI parent's group for later launches.
    if (!IS_SUBAGENT_CHILD && (ctx.hasUI || !globalRootState[UI_ROOT_GROUP_KEY])) {
      if (ctx.hasUI) globalRootState[UI_ROOT_GROUP_KEY] = group;
      process.env[GROUP_ENV] = group;
    }
    const provider = ctx.model?.provider;
    const decision = gateDecision(provider);
    if (decision.kind === "gate") await ensureDaemon(dir, decision.port);
    setGateStatus(ctx, provider, decision);
  });

  pi.on("model_select", async (event: any, ctx: any) => {
    if (!ctx.hasUI) return;
    const provider = event.model?.provider;
    setGateStatus(ctx, provider, gateDecision(provider));
  });

  pi.on("before_provider_request", async (_event, ctx) => {
    const provider = ctx.model?.provider;
    const decision = gateDecision(provider);
    if (!provider || decision.kind === "bypass") {
      if (activePermit) {
        await releasePermit(false, "provider-switch");
        setGateStatus(ctx, provider, decision);
      }
      return undefined;
    }
    if (decision.kind === "block") {
      await releasePermit(false, "provider-blocked");
      await blockProviderRequest(ctx, provider, decision.reason);
      return undefined;
    }
    if (activePermit && activePermit.port !== decision.port) await releasePermit(false, "pool-switch");
    await acquirePermit(ctx, provider, decision.port);
    return undefined;
  });

  pi.on("message_end", async (event, ctx) => {
    const permit = activePermit;
    if (!permit || event.message.role !== "assistant") return undefined;
    const provider = ctx.model?.provider;
    const msgProvider = event.message.provider ?? provider;
    if (msgProvider === "antigravity" && event.message.stopReason === "toolUse") {
      permit.parked = true;
      const parked = await postJson(permit.port, "/park", { permitId: permit.permitId }, 5000).catch(() => undefined);
      // If parking failed, stop holding/renewing the slot rather than making a
      // foreground child wait for a parent lease that never left the active set.
      if (!parked?.ok && activePermit === permit) await releasePermit(false, "park-failed");
    } else {
      const failure = classifyProviderFailure(event.message);
      const reportedRpm = failure === "rate-limit" ? parseReportedRpm(event.message) : undefined;
      await releasePermit(!!failure, failure ? `assistant-${failure}` : "assistant-end", failure ? cooldownForFailure(failure) : undefined, reportedRpm);
    }
    setGateStatus(ctx, provider, gateDecision(provider));
    return undefined;
  });

  pi.on("agent_end", async () => { await releasePermit(false, "agent-end"); });
  pi.on("session_shutdown", async () => {
    if (globalRootState[UI_ROOT_GROUP_KEY] === group) delete globalRootState[UI_ROOT_GROUP_KEY];
    await releasePermit(false, "session-shutdown");
  });

  // Report in-flight Antigravity ACP 429/5xx retries to the permit daemon without
  // releasing the active permit, so concurrent sessions back off immediately.
  if (typeof pi.events?.on === "function") {
    pi.events.on("antigravity:throttle", (raw: unknown) => {
      const payload = raw as { provider?: string; model?: string; reason?: string; delayMs?: number } | undefined;
      if (!payload?.reason) return;
      const provider = payload.provider || "antigravity";
      const decision = gateDecision(provider);
      if (decision.kind !== "gate") return;
      const synthetic = { stopReason: "error", errorMessage: payload.reason };
      const failure = classifyProviderFailure(synthetic);
      if (!failure) return;
      const reportedRpm = failure === "rate-limit" ? parseReportedRpm(synthetic) : undefined;
      const permit = activePermit?.port === decision.port ? activePermit : undefined;
      const model = payload.model || permit?.model;
      const cooldownMs = Math.max(
        cooldownForFailure(failure),
        typeof payload.delayMs === "number" && Number.isFinite(payload.delayMs)
          ? Math.min(Math.round(payload.delayMs), 60_000)
          : 0,
      );
      void postJson(
        decision.port,
        "/throttle",
        {
          reason: `acp-${failure}`,
          cooldownMs,
          ...(permit ? { permitId: permit.permitId, release: false } : {}),
          ...(model ? { model } : {}),
          ...(reportedRpm ? { reportedRpm } : {}),
        },
        5000,
      ).catch(() => {});
    });
  }

  pi.registerCommand("gemini-permit", {
    description: "Show the Gemini permit gate status: /gemini-permit",
    handler: async (_args, ctx) => {
      if (PROVIDER_PORT_CONFIG.kind === "invalid") {
        ctx.ui.notify(`Gemini permit gate configuration is invalid. ${invalidConfigRecovery(PROVIDER_PORT_CONFIG.reason)}`, "error");
        return;
      }
      const poolLines = (await Promise.all(
        [...PROVIDER_PORT_CONFIG.ports].map(async ([provider, port]) => formatPoolStatus(provider, port, await getJson(port, "/health"), group)),
      )).flat();
      ctx.ui.notify(["Gemini permit pools:", ...poolLines].join("\n"), "info");
    },
  });
}
