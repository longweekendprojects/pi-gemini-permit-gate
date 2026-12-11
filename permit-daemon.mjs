#!/usr/bin/env node
// Google AI Ultra permit daemon.
//
// Coordinates cross-session Gemini concurrency without proxying HTTP traffic.
// Clients wait here for a permit before calling the provider directly. No
// provider HTTP request is open while they wait, so no proxy timeout can occur.

import http from "node:http";
import fs from "node:fs";
import path from "node:path";
import crypto from "node:crypto";
import { LOCAL_HOST, localAuthDirectory, localRequestGuard } from "./local-request-auth.mjs";

const PORT = parseInt(process.env.GEMINI_PERMIT_GATE_PORT || "8798", 10);
// Concurrency is adaptive, not fixed. MIN is a throughput floor: a queue that
// never runs more than one request in flight cannot exceed one request per
// service time, so a burst of provider errors must never collapse the gate into
// a single serialized stream. Throttles walk concurrency down toward MIN and
// clean windows walk it back up toward MAX.
const MIN = Math.max(1, parseInt(process.env.GEMINI_PERMIT_GATE_MIN || "2", 10));
const MAX = Math.max(MIN, parseInt(process.env.GEMINI_PERMIT_GATE_MAX || "12", 10));
// MIN protects throughput against a service-time spike. It must not protect
// throughput against a provider outage: when failures are sustained, continuing
// to push two requests at a failing provider produces neither completed work nor
// a recovering provider. Sustained failure unlocks a deeper floor.
const ABSOLUTE_MIN = Math.max(1, Math.min(MIN, parseInt(process.env.GEMINI_PERMIT_GATE_ABSOLUTE_MIN || "1", 10)));
const INCIDENT_THRESHOLD = Math.max(2, parseInt(process.env.GEMINI_PERMIT_GATE_INCIDENT_THRESHOLD || "3", 10));
const INCIDENT_WINDOW_MS = Math.max(1000, parseInt(process.env.GEMINI_PERMIT_GATE_INCIDENT_WINDOW_MS || "120000", 10));
// During an incident a longer pause is correct: the cost of waiting is bounded,
// while the cost of retrying into an outage is wasted turns and more errors.
const INCIDENT_MAX_COOLDOWN_MS = Math.max(1000, parseInt(process.env.GEMINI_PERMIT_GATE_INCIDENT_MAX_COOLDOWN_MS || "60000", 10));
// Ramping back up mid-incident is what produced the observed 2->3->2 flapping,
// so recovery demands a longer quiet period than an ordinary clean window.
const INCIDENT_RECOVERY_FACTOR = Math.max(1, parseInt(process.env.GEMINI_PERMIT_GATE_INCIDENT_RECOVERY_FACTOR || "3", 10));
let current = Math.min(MAX, Math.max(MIN, parseInt(process.env.GEMINI_PERMIT_GATE_START || "6", 10)));
// A cooldown pauses every lane, so it is priced in seconds. Provider faults are
// retried; queue time is not recoverable.
const COOLDOWN_MS = Math.max(1000, parseInt(process.env.GEMINI_PERMIT_GATE_COOLDOWN_MS || "5000", 10));
// Hard ceiling on any single cooldown, so one throttle (or a stale client that
// still asks for a multi-minute cooldown) can never freeze an idle lane for
// minutes. A throttle paces the next grant; it does not take the lane offline.
const MAX_COOLDOWN_MS = Math.max(1000, parseInt(process.env.GEMINI_PERMIT_GATE_MAX_COOLDOWN_MS || "15000", 10));
const INCREASE_AFTER_MS = Math.max(10000, parseInt(process.env.GEMINI_PERMIT_GATE_INCREASE_AFTER_MS || "60000", 10));
// A granted permit whose client stops renewing is auto-reclaimed after this
// long. Live clients renew while their provider request runs, so request age
// alone never creates a second concurrent grant.
const PERMIT_TTL_MS = Math.max(0, parseInt(process.env.GEMINI_PERMIT_GATE_PERMIT_TTL_MS || "300000", 10));
// Google AI Ultra enforces per-model requests-per-minute limits (for example,
// 60 RPM on gemini-4-carbon) across the whole account. Pacing each model to 90%
// of that ceiling prevents fast tool-call fanouts from tripping 429s while
// leaving headroom for other machines on the same account. Set to 0 to disable.
const MODEL_RPM = Math.max(0, parseInt(process.env.GEMINI_PERMIT_GATE_MODEL_RPM || "54", 10));
const MODEL_RPM_WINDOW_MS = Math.max(100, parseInt(process.env.GEMINI_PERMIT_GATE_MODEL_RPM_WINDOW_MS || "60000", 10));
const LOG = path.join(localAuthDirectory(), "permit-daemon.log");
const { rejectLocalRequest, stats: localAuthStats, directory: tokenDirectory } = localRequestGuard(log);

const stats = {
  startedAt: new Date().toISOString(),
  granted: 0,
  released: 0,
  cancelled: 0,
  expired: 0,
  throttles: 0,
  peakActive: 0,
  peakQueued: 0,
  peakOldestWaitMs: 0,
};

const active = new Map(); // permitId -> {group, session, model, grantedAt, renewedAt}
const lanes = new Map(); // group -> request[]
const grantsByGroup = new Map(); // group -> cumulative grants, for round-robin fairness auditing
const modelGrants = new Map(); // model -> grant timestamps inside MODEL_RPM_WINDOW_MS
const modelCaps = new Map(); // model -> tightened RPM cap learned from provider 429s
const rr = [];
let cooldownUntil = 0;
let lastThrottleAt = 0;
const throttleTimes = [];
// An incident is sustained failure, not a single bad response. Several throttles
// inside one window means the provider is degraded rather than briefly unlucky.
function incidentActive(now = Date.now()) {
  const cutoff = now - INCIDENT_WINDOW_MS;
  while (throttleTimes.length && throttleTimes[0] < cutoff) throttleTimes.shift();
  return throttleTimes.length >= INCIDENT_THRESHOLD;
}
function normalizeModel(value) {
  const trimmed = typeof value === "string" ? value.trim() : "";
  return trimmed || undefined;
}
function capForModel(model) {
  if (!model || !MODEL_RPM) return 0;
  return modelCaps.get(model) ?? MODEL_RPM;
}
function pruneModelGrants(model, now = Date.now()) {
  const times = modelGrants.get(model);
  if (!times) return undefined;
  const cutoff = now - MODEL_RPM_WINDOW_MS;
  while (times.length && times[0] <= cutoff) times.shift();
  if (!times.length) {
    modelGrants.delete(model);
    return undefined;
  }
  return times;
}
function modelWaitMs(model, now = Date.now()) {
  const cap = capForModel(model);
  if (!cap) return 0;
  const times = pruneModelGrants(model, now);
  if (!times || times.length < cap) return 0;
  return Math.max(1, times[0] + MODEL_RPM_WINDOW_MS - now);
}
function recordModelGrant(model, now = Date.now()) {
  if (!model || !MODEL_RPM) return;
  let times = pruneModelGrants(model, now);
  if (!times) {
    times = [];
    modelGrants.set(model, times);
  }
  times.push(now);
}
function tightenModelCap(model, reportedRpm) {
  if (!model || !MODEL_RPM) return;
  const rpm = Number(reportedRpm);
  if (!Number.isFinite(rpm) || rpm < 1) return;
  const next = Math.max(1, Math.min(MODEL_RPM, Math.floor(rpm * 0.9)));
  const prev = capForModel(model);
  if (next < prev) {
    modelCaps.set(model, next);
    log(`model(${model}): tightened RPM cap ${prev} -> ${next} from provider limit ${rpm}/min`);
  }
}
let lastIncreaseAt = Date.now();
let pumpTimer;
let pumpAt = Infinity;

function log(...args) {
  const line = `[${new Date().toISOString()}] [:${PORT}] ${args.map(String).join(" ")}\n`;
  fs.appendFile(LOG, line, (error) => { if (error) process.stderr.write(line); });
}
function json(res, code, obj) {
  res.writeHead(code, { "content-type": "application/json" });
  res.end(JSON.stringify(obj));
}
function body(req) {
  return new Promise((resolve) => {
    let s = "";
    req.on("data", (c) => s += c);
    req.on("end", () => {
      try { resolve(s ? JSON.parse(s) : {}); } catch { resolve({}); }
    });
  });
}
// Report full group identifiers, never truncated: a collision between two roots
// and a failure to propagate a group to descendants look identical once the ids
// are shortened, and those are exactly the two failures this scheduler can have.
function snapshot() {
  let queued = 0;
  let oldestWaitMs = 0;
  const groups = {};
  const now = Date.now();
  const ensure = (g) => (groups[g] ||= { queued: 0, active: 0, granted: grantsByGroup.get(g) || 0, oldestWaitMs: 0, sessions: [] });
  for (const [g, q] of lanes) {
    if (!q.length) continue;
    queued += q.length;
    const entry = ensure(g);
    entry.queued = q.length;
    entry.oldestWaitMs = now - q[0].enqueuedAt;
    entry.sessions = [...new Set(q.map((r) => r.session))];
    oldestWaitMs = Math.max(oldestWaitMs, entry.oldestWaitMs);
  }
  for (const info of active.values()) ensure(info.group).active++;
  for (const g of grantsByGroup.keys()) ensure(g);
  const models = {};
  const seenModels = new Set([...modelGrants.keys(), ...modelCaps.keys()]);
  for (const q of lanes.values()) {
    for (const r of q) if (r.model) seenModels.add(r.model);
  }
  for (const info of active.values()) if (info.model) seenModels.add(info.model);
  for (const model of seenModels) {
    const times = pruneModelGrants(model, now);
    models[model] = { used: times ? times.length : 0, limit: capForModel(model), waitMs: modelWaitMs(model, now) };
  }
  stats.peakQueued = Math.max(stats.peakQueued, queued);
  stats.peakOldestWaitMs = Math.max(stats.peakOldestWaitMs, oldestWaitMs);
  return { queued, oldestWaitMs, groups, modelRpm: MODEL_RPM, modelRpmWindowMs: MODEL_RPM_WINDOW_MS, models };
}
function schedulePump(ms) {
  const delayMs = Math.max(0, ms);
  const target = Date.now() + delayMs;
  if (pumpTimer) {
    if (target >= pumpAt) return;
    clearTimeout(pumpTimer);
  }
  pumpAt = target;
  pumpTimer = setTimeout(() => { pumpTimer = undefined; pumpAt = Infinity; pump(); }, delayMs);
}
// Queues are keyed by orchestration group, not by session. A parent and every
// subagent it spawns share one queue, so a wide fanout can no longer create
// extra scheduling identities and outvote another top-level session.
function enqueue(group, session, model, res) {
  const req = { group, session, model, enqueuedAt: Date.now(), res, done: false };
  let q = lanes.get(group);
  if (!q) { q = []; lanes.set(group, q); }
  q.push(req);
  if (!rr.includes(group)) rr.push(group);
  req.cancel = () => {
    if (req.permitId) {
      if (!req.responseFinished) releasePermit(req.permitId);
      return;
    }
    if (req.done) return;
    req.done = true;
    const q = lanes.get(group);
    if (q) {
      const i = q.indexOf(req);
      if (i >= 0) q.splice(i, 1);
      if (!q.length) {
        lanes.delete(group);
        const ri = rr.indexOf(group);
        if (ri >= 0) rr.splice(ri, 1);
      }
    }
    stats.cancelled++;
  };
  res.on("close", req.cancel);
  pump();
}
function takeEligibleRequest(q, now) {
  let minWait = Infinity;
  for (let i = 0; i < q.length; i++) {
    const req = q[i];
    if (req.done) { q.splice(i, 1); i--; continue; }
    const wait = modelWaitMs(req.model, now);
    if (wait === 0) { q.splice(i, 1); return { req, wait: 0 }; }
    if (wait < minWait) minWait = wait;
  }
  return { req: undefined, wait: minWait };
}
function pump() {
  const now = Date.now();
  const pause = cooldownUntil - now;
  if (pause > 0) { schedulePump(pause); return; }
  let minRpmWait = Infinity;
  while (active.size < current && rr.length) {
    let grantedInPass = false;
    let checked = 0;
    const totalGroups = rr.length;
    while (checked < totalGroups && active.size < current && rr.length) {
      checked++;
      const group = rr.shift();
      const q = lanes.get(group);
      if (!q || !q.length) { lanes.delete(group); continue; }
      const { req, wait } = takeEligibleRequest(q, now);
      if (!q.length) lanes.delete(group);
      else rr.push(group);
      if (!req) {
        if (wait < minRpmWait) minRpmWait = wait;
        continue;
      }
      req.done = true;
      const permitId = crypto.randomUUID();
      const grantedAt = Date.now();
      req.permitId = permitId;
      active.set(permitId, { group, session: req.session, model: req.model, grantedAt, renewedAt: grantedAt });
      recordModelGrant(req.model, grantedAt);
      stats.granted++;
      grantsByGroup.set(group, (grantsByGroup.get(group) || 0) + 1);
      stats.peakActive = Math.max(stats.peakActive, active.size);
      req.res.once("finish", () => { req.responseFinished = true; req.res.removeListener("close", req.cancel); });
      json(req.res, 200, { ok: true, permitId, waitedMs: grantedAt - req.enqueuedAt, current, max: MAX, permitTtlMs: PERMIT_TTL_MS });
      grantedInPass = true;
      break;
    }
    if (!grantedInPass) break;
  }
  if (active.size < current && rr.length && Number.isFinite(minRpmWait)) {
    schedulePump(minRpmWait);
  }
}
function maybeIncrease() {
  const now = Date.now();
  if (current >= MAX) return;
  if (now < cooldownUntil) return;
  const quietRequired = incidentActive(now) ? INCREASE_AFTER_MS * INCIDENT_RECOVERY_FACTOR : INCREASE_AFTER_MS;
  if (now - lastThrottleAt < quietRequired) return;
  if (now - lastIncreaseAt < INCREASE_AFTER_MS) return;
  const before = current;
  current++;
  lastIncreaseAt = now;
  log(`clean window: concurrency ${before} -> ${current}`);
  pump();
}
function renewPermit(permitId) {
  const info = permitId ? active.get(permitId) : undefined;
  if (!info) return false;
  info.renewedAt = Date.now();
  return true;
}
function releasePermit(permitId) {
  if (!permitId || !active.has(permitId)) return false;
  active.delete(permitId);
  stats.released++;
  maybeIncrease();
  pump();
  return true;
}
function throttle(reason, cooldownMs = COOLDOWN_MS) {
  // Bound every cooldown to MAX_COOLDOWN_MS. This is the backstop that keeps a
  // single throttle (or several sessions each reporting one) from compounding
  // into a multi-minute freeze of an otherwise idle lane.
  const now = Date.now();
  throttleTimes.push(now);
  const incident = incidentActive(now);
  const requested = Math.max(1000, Number(cooldownMs) || COOLDOWN_MS);
  // Back off harder the longer an incident persists, bounded by the incident cap.
  const escalations = incident ? Math.min(throttleTimes.length - INCIDENT_THRESHOLD + 1, 4) : 0;
  const ceiling = incident ? INCIDENT_MAX_COOLDOWN_MS : MAX_COOLDOWN_MS;
  const effectiveCooldownMs = Math.min(requested * Math.pow(2, escalations), ceiling);
  stats.throttles++;
  lastThrottleAt = now;
  // Take the later of the existing window and the new one, still bounded, so a
  // burst of throttles paces rather than ratchets indefinitely.
  cooldownUntil = Math.min(now + ceiling, Math.max(cooldownUntil, now + effectiveCooldownMs));
  const before = current;
  const floor = incident ? ABSOLUTE_MIN : MIN;
  // Never let reasserting a higher normal floor turn a failure report into an
  // increase. Climbing back is the clean-window path's job, not a throttle's.
  current = Math.min(current, Math.max(floor, current - 1));
  log(`throttle(${reason}): concurrency ${before} -> ${current}; cooldown ${effectiveCooldownMs}ms${incident ? `; incident (${throttleTimes.length} throttles/${Math.round(INCIDENT_WINDOW_MS / 1000)}s, floor ${floor})` : ""}`);
  schedulePump(effectiveCooldownMs);
}
function sweepStalePermits() {
  if (!PERMIT_TTL_MS) return;
  const now = Date.now();
  let expired = 0;
  for (const [permitId, info] of active) {
    if (now - info.renewedAt > PERMIT_TTL_MS) {
      active.delete(permitId);
      stats.expired++;
      expired++;
    }
  }
  if (expired) {
    log(`reclaimed ${expired} unrenewed permit(s) older than ${PERMIT_TTL_MS}ms`);
    maybeIncrease();
    pump();
  }
}

const server = http.createServer(async (req, res) => {
  const rejection = rejectLocalRequest(req);
  if (rejection) return json(res, rejection.status, { ok: false, error: rejection.message });
  if (req.method === "GET" && req.url === "/health") {
    sweepStalePermits();
    const s = snapshot();
    json(res, 200, { ok: true, version: 3, active: active.size, min: MIN, absoluteMin: ABSOLUTE_MIN, current, max: MAX, incident: incidentActive(), recentThrottles: throttleTimes.length, cooldownMsRemaining: Math.max(0, cooldownUntil - Date.now()), ...s, ...stats, ...localAuthStats });
    return;
  }
  if (req.method === "POST" && req.url === "/acquire") {
    const b = await body(req);
    const session = String(b.session || "unknown");
    // A client that predates grouping sends only a session; treat it as its own
    // group so an older session still schedules fairly against grouped ones.
    const group = String(b.group || session);
    const model = normalizeModel(b.model);
    enqueue(group, session, model, res);
    return;
  }
  if (req.method === "POST" && req.url === "/renew") {
    const b = await body(req);
    json(res, 200, { ok: renewPermit(b.permitId) });
    return;
  }
  if (req.method === "POST" && req.url === "/release") {
    const b = await body(req);
    json(res, 200, { ok: releasePermit(b.permitId) });
    return;
  }
  if (req.method === "POST" && req.url === "/throttle") {
    const b = await body(req);
    const model = normalizeModel(b.model) ?? active.get(b.permitId)?.model;
    tightenModelCap(model, b.reportedRpm);
    // Set cooldown before releasing the permit so no queued request can slip
    // through in the tiny window between release and throttle.
    throttle(String(b.reason || "unknown"), b.cooldownMs);
    if (b.permitId) releasePermit(b.permitId);
    json(res, 200, { ok: true, current, cooldownMsRemaining: Math.max(0, cooldownUntil - Date.now()) });
    return;
  }
  json(res, 404, { ok: false, error: "not found" });
});

server.on("error", (err) => {
  if (err.code === "EADDRINUSE") process.exit(0);
  log("server error", err.message);
  process.exit(1);
});
server.listen(PORT, LOCAL_HOST, () => log(`permit daemon listening on ${LOCAL_HOST}:${PORT}; concurrency ${current}/${MAX}; modelRpm ${MODEL_RPM}/${MODEL_RPM_WINDOW_MS}ms; cooldown<=${MAX_COOLDOWN_MS}ms; permitTtl ${PERMIT_TTL_MS}ms; token directory ${JSON.stringify(tokenDirectory)}`));
const sweepTimer = setInterval(sweepStalePermits, 30000);
if (sweepTimer.unref) sweepTimer.unref();
function gracefulExit() {
  // Tell every still-waiting client to re-acquire from the replacement daemon
  // instead of erroring its turn, so a restart does not interrupt live work.
  for (const [, q] of lanes) {
    for (const req of q) {
      if (req.done) continue;
      req.done = true;
      try { req.res.removeListener("close", req.cancel); json(req.res, 503, { ok: false, retry: true }); } catch {}
    }
  }
  server.close(() => process.exit(0));
  const t = setTimeout(() => process.exit(0), 500);
  if (t.unref) t.unref();
}
for (const sig of ["SIGINT", "SIGTERM"]) process.on(sig, gracefulExit);
