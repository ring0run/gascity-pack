# `ring0-gascity-pack`

Official [`ring0.run`](https://ring0.run) persistent microVM host helper and [`gastownhall/gascity`](https://github.com/gastownhall/gascity) pack (`pack.toml` + Exec Session Provider). Provision an entire Gas City inside a single isolated Ubuntu microVM, or scale individual Gas City sessions onto dedicated microVMs.

To provision a city, use an API key from a subscribed Ring0 organization.

## Using with AI Agents

If you are using an AI coding agent with this repository, point it to [`AGENTS.md`](./AGENTS.md) and the live platform reference rather than relying on static README lists:

- Concise index: [`https://ring0.run/llms.txt`](https://ring0.run/llms.txt)
- Full platform reference: [`https://ring0.run/llms-full.txt`](https://ring0.run/llms-full.txt)
- Interactive docs: [`https://ring0.run/docs`](https://ring0.run/docs)

## Installation

```bash
npm install ring0-gascity-pack
```

---

## 1. Whole-City Persistent MicroVM (Primary Use Case)

Run an entire **Gas City** (`gc` supervisor on `:8372`, Dolt bead store, repos and rigs, `.md` workspace files, `tmux`, and chat adapters such as Slack or Google Chat) inside **one isolated, persistent Ubuntu 24.04 microVM** instead of leaving agents running on a personal workstation:

- **Full Workspace Isolation:** Agents read and edit repos, `.md` files, and local tools inside a dedicated Linux computer isolated from your workstation `~/.ssh`, browser cookies, keychain, and local network.
- **Host-Enforced Safe YOLO Egress:** Real LLM, GitHub, Slack, and Google Chat tokens stay strictly outside the microVM on the host, paired with sliding-window `429` spend caps and live human approval holds.
- **Wake-on-HTTP for Chat Webhooks:** Point Slack, Google Chat, or Telegram webhooks at `city.extmsgInboundUrl` (`https://<sandbox-id>-8372.on.ring0.run/v0/city/<slug>/extmsg/inbound`). An incoming request to a hibernated city is held open while the microVM wakes and is then delivered (measured: 1.9 s wake for a `micro` city). The preview edge requires a preview grant: mint one with `POST /api/v1/sandboxes/{id}/preview-token` (`{"port": 8372, "ttl_secs": 86400}`) and append `?_token=<token>` to the URL. A grant lives at most 24 hours, so a webhook URL needs a fresh one before it expires.
- **Automatic Guest Timer Wake-Sync:** Before hibernating, `ring0.run` inspects guest `crontab`, custom `systemd.timer` units, and `/root/.ring0/next-wake` (`city.setWakeHint(...)`) so scheduled patrols and reminders wake right on time with zero compute billing while asleep.
- **Whole-City Live Fork:** Call `city.forkCity("try-formula")` to clone the entire running city (Dolt state, `.md` files, repos, and live `tmux` sessions) to test formulas or refactors safely before touching production (measured: 30 s for a `micro` city).

### Recommended Compute Tiers

| Tier | Hardware (vCPU / RAM / Disk) | Recommended Use |
| :--- | :---: | :--- |
| `small` | 2 vCPU / 4 GiB / 50 GiB | Lightweight city or isolated scale-out session worker |
| `default` | 4 vCPU / 8 GiB / 80 GiB | Recommended whole-city persistent host |
| `large` | 8 vCPU / 16 GiB / 160 GiB | Large monorepo builds and heavy multi-rig cities |

Additional tiers (`micro`, `xlarge`) are also available. See [`ring0.run`](https://ring0.run) for full hardware specs and current pricing.

### Quick Start (`bootCity`)

Only `RING0_API_KEY` is required (`https://api.ring0.run` and `https://on.ring0.run` are used by default). The sample's credential rule references a vault secret, which must exist before the call (otherwise the API answers `400 secret 'ANTHROPIC_API_KEY' not found in organization vault`): `ring0 secrets set ANTHROPIC_API_KEY --value-env ANTHROPIC_API_KEY`.

`bootCity` provisions the microVM and sets `GC_CITY`, `GC_CITY_NAME`, `GC_DEFAULT_PROVIDER`, `GC_SUPERVISOR_PORT`, and `GC_RIGS` in its environment for your own setup scripts (`gc` itself reads none of them except `GC_CITY`). It does not install or start Gas City: pass a `bootstrapCmd` (run once with the API's default 60 s exec timeout), or install over `city.exec(...)`. For example, this installs the `gc` release binary (verified with 1.5.1):

```ts
bootstrapCmd:
  "curl -fsSL https://github.com/gastownhall/gascity/releases/download/v1.5.1/gascity_1.5.1_linux_amd64.tar.gz | tar -xz -C /usr/local/bin gc && gc version",
```

`city.extmsgInboundUrl` names the city by `city.slug`, so register the city under that name (`gc init --name <slug>`).

```ts
import { bootCity } from "ring0-gascity-pack";

const city = await bootCity({
  apiKey: process.env.RING0_API_KEY,
  cityName: "acme-city",
  size: "default",
  defaultProvider: "claude",
  rigs: ["https://github.com/acme/api", "https://github.com/acme/web"],
  // Hibernates after 15 minutes of inactivity; set alwaysOn: true for 24/7 operation.
  idleHibernateSecs: 900,
  networkPolicy: {
    outbound: "allow",
    inbound: "ring0-only",
    allow_domains: ["api.anthropic.com", "api.github.com", "slack.com"],
    credentials: [
      {
        domain: "api.anthropic.com",
        methods: ["POST"],
        path_prefix: "/v1/",
        header_name: "x-api-key",
        placeholder: "ring0_placeholder_anthropic",
        secret_ref: "secret:ANTHROPIC_API_KEY",
      },
    ],
  },
  envVars: {
    ANTHROPIC_API_KEY: "ring0_placeholder_anthropic",
  },
});

console.log("Dashboard:", city.dashboardUrl);
console.log("Slack / Google Chat Webhook:", city.extmsgInboundUrl);

// Schedule an automatic wake before hibernating
await city.setWakeHint("+30m", "morning-standup");
await city.hibernate();

// Live-clone the entire running city (Dolt + .md files + repos + tmux)
await city.wake();
const staging = await city.forkCity("test-refactor");
await staging.destroy();
```

---

## 2. Pack-Declared Runtime (`pack.toml` + `scripts/gc-runtime-ring0`)

When you want to scale out individual Gas City agent sessions onto separate `ring0.run` microVMs, load this pack in Gas City (`pack.toml`, `schema = 2`) and select `ring0` as your session provider in `city.toml`:

```toml
[session]
provider = "ring0"
```

`pack.toml` declares the runtime provider using Gas City's Exec Session Provider contract (`protocol = 0`):

```toml
[pack]
name = "ring0"
schema = 2
version = "0.5.0"

[runtimes.ring0]
command = "scripts/gc-runtime-ring0"
protocol = 0
```

### Loading the Pack into a City

Install the package next to the city, import it by path, select it, and smoke-test it with Gas City's own checker (verified with `gc` 1.5.1):

```bash
npm install ring0-gascity-pack          # in the directory that holds the city
cd my-city
gc import add ../node_modules/ring0-gascity-pack --name ring0
printf '\n[session]\nprovider = "ring0"\n' >> city.toml
gc runtime check ring0                  # creates, drives, and destroys one session microVM
```

The script runs with Gas City's environment (for a supervisor-run city, the supervisor's), so `node` (20 or later) and `RING0_API_KEY` must be set there. Importing the pack straight from its Git repository does not work: the repository has no compiled `dist/`.

### Environment Variables for `scripts/gc-runtime-ring0`

| Variable | Default | Description |
| :--- | :--- | :--- |
| `RING0_API_KEY` | *(required)* | Bearer API key (`ring0_...`) |
| `RING0_GC_SIZE` | `small` | MicroVM size tier for each session (`micro`, `small`, `default`, `large`, `xlarge`) |
| `RING0_GC_IDLE_HIBERNATE_SECS` | `0` | Idle auto-hibernate timeout in seconds (`0` disables; off by default) |
| `RING0_GC_HARD_TTL_SECS` | `0` | Longest continuous run in seconds, counted from creation or the last wake, after which the platform stops (not hibernates) the session microVM; time spent hibernated does not count (`0` disables) |
| `RING0_GC_STOP_MODE` | `destroy` | Action on `stop`: `destroy` (DELETE) or `hibernate` (live RAM+disk sleep) |
| `RING0_GC_PREFIX` | `gc-` | Deterministic prefix prepended to sanitized session microVM names |

### Supported Exec Session Provider Operations

`scripts/gc-runtime-ring0` invokes the compiled TypeScript entrypoint (`dist/index.js`) and implements Gas City's `exec-session-provider` calling convention (`<script> <operation> <session-name> [args...]`):

- Lifecycle: `start` (with `SIGTERM` rollback; exit `75` when the platform is out of capacity or unavailable, so Gas City retries it), `stop`, `is-running`, `process-alive`, `list-running [prefix]`, `get-last-activity`, `is-attached`
- Terminal I/O: `peek [lines]`, `nudge`, `send-keys <keys...>`, `interrupt`, `clear-scrollback`, `exec` (stdout then stderr on stdout and exact exit-code propagation; the API caps output at 4 MiB and returns text, so bytes that are not valid UTF-8 arrive as U+FFFD)
- Metadata: `set-meta <key>`, `get-meta <key>`, `remove-meta <key>` (stored under `/run/ring0/gc-meta/`)
- Version probing: exits cleanly with code `2` on unknown operations (including `protocol` for protocol version-0 floor negotiation)

### What a Session Gets, and What It Does Not

- **One microVM per session**, named `RING0_GC_PREFIX` plus the session name lowercased with every run of characters outside `a-z0-9-` replaced by `-` and the whole name cut to 63 characters (so `gastown__mayor` becomes `gc-gastown-mayor`, and `list-running` reports that sanitized form). Two session names that sanitize to the same string share one microVM.
- **The agent runs in tmux session `main`** with the start config's `command` and `env` (an empty value unsets the variable), in `work_dir` created empty inside the microVM. The orchestrator's work directory is **not** copied in, the agent CLI (`claude`, `codex`, ...) must already be installed in the microVM, and the start config fields `pre_start`, `session_setup`, `session_setup_script`, `session_live`, `overlay_dir`, `pack_overlay_dirs`, `copy_files`, `process_names`, and `nudge` are ignored.
- **The prefix is the ownership boundary.** `list-running` reports every running sandbox in the API key's organization whose name starts with `RING0_GC_PREFIX`, and `gc stop` stops listed sessions the city does not want. Give each city that shares an organization its own prefix, and do not give unrelated sandboxes a name with that prefix.
- **`stop` can outlast Gas City's 30 s operation deadline.** Live, a destroy took 21 s to 30+ s and a hibernate 14 s to 54 s. Gas City then reports the stop as timed out while the platform finishes it; the next `stop` succeeds and `is-running` reads `false`.
- **`RING0_GC_STOP_MODE=hibernate` resumes, not restarts.** The next `start` wakes the microVM and keeps the tmux session that survived in RAM, so a changed `command` or `env` takes effect only after the session's tmux session exits. `start` on a session that is already running fails with `already running`.
- **`exec` exit code 2:** without a `protocol` handshake declaring `proc.exec`, Gas City reads an `exec` exit of `2` as "exec unsupported" and drives the session through `nudge`, `peek`, `send-keys`, `interrupt`, and `clear-scrollback` from then on, which this provider also implements.

---

## Development

```bash
npm install
npm run typecheck
npm run build
npm test
```
