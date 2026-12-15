# pi-gemini-permit-gate

A shared concurrency gate for Gemini requests (`google-ai-ultra` and `antigravity`) in [Pi](https://github.com/badlogic/pi-mono). By default it gates `google-ai-ultra` on `127.0.0.1:8798` and `antigravity` on `127.0.0.1:8799`.

## Install

Requires Node.js 22 or newer. Install from a local checkout with `pi install /path/to/pi-gemini-permit-gate`. When a release is published, install by immutable tag:

```bash
pi install git:github.com/longweekendprojects/pi-gemini-permit-gate@v0.1.0
```

Start Pi or run `/reload`. Run `/gemini-permit` to see the queue, active permits, concurrency and cooldown for each mapped provider. The extension starts the daemon when needed. Every Pi process that shares the gate must load the extension and use the same provider map.

## How it works

Requests wait locally for a permit. The daemon rotates among top-level Pi sessions and serves each session and its subagents as one group. A child inherits the group only when Pi Subagents sets `PI_SUBAGENT_CHILD=1`; an unrelated process ignores an inherited group. Parents on ungated providers still pass their group to their children.

The gate starts with three concurrent requests. Overload and transient rate limits lower concurrency and briefly pause new grants. A clean window raises concurrency again. Repeated failures can lower concurrency below the usual floor and extend the pause. Daily or monthly allowance errors and models unavailable on the plan do not trigger cooldowns.

Live clients renew their permits. The daemon reclaims abandoned permits after five minutes by default. If a permit is unavailable, the request stays blocked and retries. Esc cancels the wait. The gate does not proxy provider traffic, read provider credentials, or change request payloads.

## Configuration

| Variable | Default | Purpose |
| --- | --- | --- |
| `GEMINI_PERMIT_GATE_DISABLE` | `0` | Set to `1` to bypass the extension. |
| `GEMINI_PERMIT_GATE_PROVIDER_PORTS` | `google-ai-ultra:8798,antigravity:8799` | Comma-separated provider-to-port map. Replaces the default. |
| `GEMINI_PERMIT_GATE_PORT` | `8798` | Port for a standalone daemon. Pi sets it from the provider map when launching a daemon. |
| `GEMINI_PERMIT_GATE_GROUP` | Session ID | Inherited scheduling group for a recognized subagent. |
| `GEMINI_PERMIT_GATE_MIN` | `2` | Normal concurrency floor. |
| `GEMINI_PERMIT_GATE_ABSOLUTE_MIN` | `1` | Concurrency floor during an incident. |
| `GEMINI_PERMIT_GATE_START` | `6` | Initial concurrency, bounded by the floor and ceiling. |
| `GEMINI_PERMIT_GATE_MAX` | `12` | Concurrency ceiling. |
| `GEMINI_PERMIT_GATE_MODEL_RPM` | `54` | Per-model sliding-window request cap per window (90% of Google's 60 RPM ceiling). Set to `0` to disable. |
| `GEMINI_PERMIT_GATE_MODEL_RPM_WINDOW_MS` | `60000` | Sliding window duration in milliseconds for per-model RPM pacing. |
| `GEMINI_PERMIT_GATE_INCIDENT_THRESHOLD` | `3` | Number of failures that trigger incident mode within the incident window. |
| `GEMINI_PERMIT_GATE_INCIDENT_WINDOW_MS` | `120000` | Window in which failures count toward an incident. |
| `GEMINI_PERMIT_GATE_INCIDENT_MAX_COOLDOWN_MS` | `60000` | Cooldown ceiling during an incident. |
| `GEMINI_PERMIT_GATE_INCIDENT_RECOVERY_FACTOR` | `3` | Multiplier on the clean window needed to recover during an incident. |
| `GEMINI_PERMIT_GATE_COOLDOWN_MS` | `5000` | Fallback cooldown when a throttle omits one. |
| `GEMINI_PERMIT_GATE_OVERLOADED_COOLDOWN_MS` | `8000` | Cooldown requested after overload. |
| `GEMINI_PERMIT_GATE_RATE_LIMIT_COOLDOWN_MS` | `10000` | Cooldown requested after a transient rate limit. |
| `GEMINI_PERMIT_GATE_MAX_COOLDOWN_MS` | `15000` | Cooldown ceiling outside an incident. |
| `GEMINI_PERMIT_GATE_INCREASE_AFTER_MS` | `60000` | Clean window before concurrency increases. |
| `GEMINI_PERMIT_GATE_PERMIT_TTL_MS` | `300000` | Time before an unrenewed permit expires. Set to `0` to disable expiration. |
| `GEMINI_PERMIT_GATE_ACQUIRE_WARNING_ATTEMPTS` | `600` | Failed attempts before reporting prolonged unavailability. Retries continue. |
| `GEMINI_PERMIT_GATE_ACQUIRE_RETRY_MS` | `500` | Delay between failed permit attempts. |
| `GEMINI_PERMIT_GATE_VERBOSE` | `0` | Set to `1` for permit-grant notifications. |

Provider names must be unique and ports must be between 1 and 65535. An empty or malformed map blocks `google-ai-ultra` and providers named in the override. Fix or unset the map and restart Pi. To bypass the gate, restart Pi with `GEMINI_PERMIT_GATE_DISABLE=1`.

Daemon settings are read at startup. Use the same settings in every session that might start the daemon. After a change, stop the daemon with `pkill -TERM -f 'gemini-permit-gate/permit-daemon.mjs'`. A new request restarts it.

## Local health and authentication

```bash
curl http://127.0.0.1:8798/health
```

`GET /health` uses schema version 3 for `pi-inference-lane-monitor`. It reports queue, lease, cooldown and incident state, plus local admission counters. It does not require a token. The daemon listens only on loopback, requires a matching `Host` header, rejects `Origin`, and requires `Content-Type: application/json` on control POSTs.

The daemon keeps `permit-daemon.log` and a mode-`0600` `local-token` under `<agent dir>/gemini-permit-gate/`. The agent directory is `PI_CODING_AGENT_DIR` or `~/.pi/agent`. Keep it the same for all clients and daemons. Clients read the token before each control POST.

Before enabling enforcement, use each client and check that `localControlPostsWithoutValidToken` does not increase. Create an empty `require-local-token.on` alongside the token to require it on control POSTs. Remove the switch to undo enforcement without restarting. `localRejectionsByStatus` counts rejected local requests by status. Both counters reset on daemon restart. The token does not protect against other programs running as the same user.

## Development

Run `npm test`. Tests use isolated local ports and scratch agent directories. They cover scheduling, cooldowns, failure classification, lease expiry, aborts, daemon launch and local authentication.

## License

MIT
