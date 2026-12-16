# Changelog

## 0.1.5

- Park Antigravity permits during local tool execution and resume them at the front of the session group so nested subagents never deadlock at low concurrency while per-model RPM pacing still counts every tool round.
- Isolate permit leases per extension session instance so concurrent in-process subagents never overwrite or release another session's lease, and release parked leases on provider or pool switches.
- Coalesce repeat in-flight retry notifications per permit so one multi-retry turn reduces concurrency once instead of collapsing the pool, and tune port `8799` defaults to initial concurrency 3, ceiling 6, and 24 RPM per model.

## 0.1.4

- Classify Google's standard `RESOURCE_EXHAUSTED (code 429): Resource has been exhausted (e.g. check quota)` message as a transient rate limit instead of ignoring it as a billing quota error.
- Listen for `antigravity:throttle` events from `pi-antigravity` so in-flight `agy acp` 429/5xx retries immediately trigger concurrency backoff and cooldown on the Antigravity permit pool.

## 0.1.3

- Add a dedicated permit-gate pool for `antigravity` requests on port `8799` with adaptive concurrency, per-model RPM pacing, and incident backoff.
- Classify Antigravity capacity and demand errors as overloaded while leaving weekly and five-hour allowance errors out of transient backoff.

## 0.1.2

- Add a per-model sliding-window RPM pacer (default 54 requests per 60 seconds, 90% of Google's 60 RPM per-model cap) without head-of-line blocking other Gemini models.
- Tighten a model's cap automatically if Google reports a lower `limit: N requests per minute` 429, and display per-model RPM usage in `/health` and `/gemini-permit`.

## 0.1.1

- Raise the default Gemini permit pool from 3/6 to 6/12 (initial concurrency 6, ceiling 12).

## 0.1.0

- Add a fair local permit queue for Google AI Ultra requests in Pi.
- Slow down after overload and transient rate limits without slowing down after allowance or plan errors.
- Add `/gemini-permit`, version 3 health output, and optional token enforcement for local control requests.
