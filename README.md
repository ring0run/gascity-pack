# `ring0-gascity-pack`

Official [`ring0.run`](https://ring0.run) persistent microVM host helper and [`gastownhall/gascity`](https://github.com/gastownhall/gascity) pack (`pack.toml` + Exec Session Provider). Provision an entire Gas City inside a single isolated Ubuntu microVM, or scale individual Gas City sessions onto dedicated microVMs.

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
- **`<500 ms` Wake-on-HTTP for Chat Webhooks:** Point Slack, Google Chat, or Telegram webhooks at `city.extmsgInboundUrl` (`/8372/v0/city/<slug>/extmsg/inbound`). Incoming messages transparently wake a sleeping city in under 500 ms and deliver the webhook without dropping the request.
- **Automatic Guest Timer Wake-Sync:** Before hibernating, `ring0.run` inspects guest `crontab`, custom `systemd.timer` units, and `/root/.ring0/next-wake` (`city.setWakeHint(...)`) so scheduled patrols and reminders wake right on time with zero compute billing while asleep.
- **Whole-City Live Fork:** Call `city.forkCity("try-formula")` to clone the entire running city (Dolt state, `.md` files, repos, and live `tmux` sessions) in seconds to test formulas or refactors safely before touching production.

### Recommended Compute Tiers

| Tier | Hardware (vCPU / RAM / Disk) | Recommended Use |
| :--- | :---: | :--- |
| `small` | 2 vCPU / 4 GiB / 51 GiB | Lightweight city or isolated scale-out session worker |
| `default` | 4 vCPU / 8 GiB / 51 GiB | Recommended whole-city persistent host |
| `large` | 8 vCPU / 16 GiB / 111 GiB | Large monorepo builds and heavy multi-rig cities |

Additional tiers (`micro`, `xlarge`) are also available. See [`ring0.run`](https://ring0.run) for full hardware specs and current pricing.

### Quick Start (`bootCity`)

Only `RING0_API_KEY` is required (`https://api.ring0.run` and `https://on.ring0.run` are used by default):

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
version = "0.2.0"

[runtimes.ring0]
command = "scripts/gc-runtime-ring0"
protocol = 0
```

### Environment Variables for `scripts/gc-runtime-ring0`

| Variable | Default | Description |
| :--- | :--- | :--- |
| `RING0_API_KEY` | *(required)* | Bearer API key (`ring0_...`) |
| `RING0_API_URL` | `https://api.ring0.run` | Optional Control Plane API override |
| `RING0_GC_SIZE` | `small` | MicroVM size tier for each session (`micro`, `small`, `default`, `large`, `xlarge`) |
| `RING0_GC_IDLE_HIBERNATE_SECS` | `900` | Idle auto-hibernate timeout in seconds (`0` disables) |
| `RING0_GC_STOP_MODE` | `destroy` | Action on `stop`: `destroy` (DELETE) or `hibernate` (live RAM+disk sleep) |
| `RING0_GC_PREFIX` | `gc-` | Deterministic prefix prepended to sanitized session microVM names |

### Supported Exec Session Provider Operations

`scripts/gc-runtime-ring0` invokes the compiled TypeScript entrypoint (`dist/index.js`) and implements Gas City's `exec-session-provider` calling convention (`<script> <operation> <session-name> [args...]`):

- Lifecycle: `start` (with `SIGTERM` rollback), `stop`, `is-running`, `process-alive`, `list-running [prefix]`, `get-last-activity`, `is-attached`
- Terminal I/O: `peek [lines]`, `nudge`, `send-keys <keys...>`, `interrupt`, `clear-scrollback`, `exec` (combined stdout/stderr and exact exit-code propagation)
- Metadata: `set-meta <key>`, `get-meta <key>`, `remove-meta <key>` (stored under `/run/ring0/gc-meta/`)
- Version probing: exits cleanly with code `2` on unknown operations (including `protocol` for protocol version-0 floor negotiation)

---

## Development

```bash
npm install
npm run typecheck
npm run build
npm test
```
