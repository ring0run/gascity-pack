import { describe, it, before, after } from "node:test";
import assert from "node:assert/strict";
import http from "node:http";
import type { AddressInfo } from "node:net";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { spawn, type ChildProcess } from "node:child_process";
import { fileURLToPath } from "node:url";
import {
  bootCity,
  GasCityRing0Host,
  DEFAULT_GASCITY_SUPERVISOR_PORT,
  WAKE_HINT_PATH,
} from "../src/index.js";
import { escapeTmuxArg } from "../src/runtime.js";

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const PACK_ROOT =
  path.basename(path.resolve(__dirname, "..")) === ".test-dist"
    ? path.resolve(__dirname, "..", "..")
    : path.resolve(__dirname, "..");
const RUNTIME_SCRIPT = path.join(PACK_ROOT, "scripts", "gc-runtime-ring0");
const VALID_KEY = "ring0_gascity_test_key";
const GUEST_STOCK_DIRS = new Set(["/", "/root", "/tmp"]);
/** Newest `#{window_activity}` the mock's tmux reports; deliberately unrelated to the sandbox's state-change time. */
const PANE_ACTIVITY_UNIX = 1796453000;
/** Larger than any OS pipe buffer, so output still in flight when the process exits is lost. */
const BIG_OUTPUT_BYTES = 1024 * 1024;

interface ProviderRunResult {
  code: number | null;
  signal: NodeJS.Signals | null;
  stdout: string;
  stderr: string;
}

function runProvider(
  args: string[],
  options: {
    stdin?: string;
    env?: Record<string, string>;
    onSpawn?: (child: ChildProcess) => void;
    script?: string;
  } = {},
): Promise<ProviderRunResult> {
  const { stdin = "", env = {}, onSpawn, script = RUNTIME_SCRIPT } = options;
  return new Promise((resolve, reject) => {
    const child = spawn(script, args, {
      env: {
        ...process.env,
        ...env,
      },
      stdio: ["pipe", "pipe", "pipe"],
    });

    const stdoutChunks: Buffer[] = [];
    const stderrChunks: Buffer[] = [];
    child.stdout.on("data", (chunk: Buffer) => stdoutChunks.push(chunk));
    child.stderr.on("data", (chunk: Buffer) => stderrChunks.push(chunk));
    child.on("error", reject);
    child.on("close", (code, signal) => {
      resolve({
        code,
        signal,
        stdout: Buffer.concat(stdoutChunks).toString("utf8"),
        stderr: Buffer.concat(stderrChunks).toString("utf8"),
      });
    });

    if (typeof onSpawn === "function") {
      onSpawn(child);
    }

    if (stdin.length > 0) {
      child.stdin.write(stdin);
    }
    child.stdin.end();
  });
}

interface MockRequest {
  method: string;
  url: string;
  pathname: string;
  body: Record<string, any>;
}

interface MockApi {
  server: http.Server;
  baseUrl: string;
  requests: MockRequest[];
  sandboxes: Map<string, Record<string, any>>;
  files: Map<string, string>;
  paneLogs: Map<string, string[]>;
  /** State the list endpoint reports for a sandbox, standing in for a transition the list has not caught up with. */
  listedState: Map<string, string>;
  setOnRollbackStartReady(fn: ((id: string) => void) | null): void;
}

function startMockApi(): Promise<MockApi> {
  const sandboxes = new Map<string, Record<string, any>>();
  const files = new Map<string, string>();
  const tmuxSessions = new Map<string, Set<string>>();
  const paneLogs = new Map<string, string[]>();
  const aliveProcesses = new Map<string, Set<string>>();
  const requests: MockRequest[] = [];
  let sbxSeq = 1;
  let onRollbackStartReady: ((id: string) => void) | null = null;
  const listedState = new Map<string, string>();

  const server = http.createServer((req, res) => {
    const chunks: Buffer[] = [];
    req.on("data", (c: Buffer) => chunks.push(c));
    req.on("end", () => {
      const bodyText = Buffer.concat(chunks).toString("utf8");
      const body = bodyText ? (JSON.parse(bodyText) as Record<string, any>) : {};
      const method = req.method ?? "GET";
      const reqUrl = req.url ?? "/";
      const parsedUrl = new URL(reqUrl, "http://127.0.0.1");
      const pathname = parsedUrl.pathname;
      requests.push({ method, url: reqUrl, pathname, body });

      const send = (status: number, data: unknown) => {
        const str = JSON.stringify(data);
        res.writeHead(status, { "Content-Type": "application/json" });
        res.end(str);
      };

      if (req.headers.authorization !== `Bearer ${VALID_KEY}`) {
        send(401, { error: "unauthorized", message: "missing token" });
        return;
      }

      if (method === "GET" && pathname === "/api/v1/sandboxes") {
        send(
          200,
          Array.from(sandboxes.values()).map((s) =>
            listedState.has(s.id) ? { ...s, state: listedState.get(s.id) } : s,
          ),
        );
        return;
      }

      if (method === "POST" && pathname === "/api/v1/sandboxes") {
        if (String(body.name).includes("no-capacity")) {
          send(429, {
            error: "resource_exhausted",
            message: "no compute node currently has capacity for 1 vCPU / 2048 MiB RAM",
          });
          return;
        }
        const id = `sbx-gc-${sbxSeq++}`;
        // A create that the server completes after the caller was signaled: the sandbox
        // exists from the moment the request arrives, the response comes 500 ms later.
        const slowCreate = String(body.name).includes("slow-create");
        if (slowCreate && typeof onRollbackStartReady === "function") {
          onRollbackStartReady(id);
        }
        const sbx = {
          id,
          name: body.name ?? id,
          size: body.size ?? "default",
          region: body.region ?? "us-east",
          state: "running",
          nested_kvm: Boolean(body.nested_kvm),
          generation: 1,
          node_id: "node-us-east-1",
          guest_ip: `198.51.100.${20 + sbxSeq}`,
          ssh_command: `ring0 ssh ${id}`,
          preview_base_url: `https://on.ring0.run/s/${id}`,
          idle_hibernate_secs: body.idle_hibernate_secs ?? 0,
          hard_ttl_secs: body.hard_ttl_secs ?? 86400,
          last_state_change_unix: 1764790200,
          created_at: "2026-12-03T19:30:00Z",
          env_vars: body.env_vars ?? {},
          network_policy: body.network_policy ?? null,
        };
        sandboxes.set(id, sbx);
        tmuxSessions.set(id, new Set());
        paneLogs.set(id, ["booted ring0 microVM", "agent ready"]);
        aliveProcesses.set(id, new Set(["claude", "node"]));
        if (slowCreate) {
          setTimeout(() => {
            if (!res.writableEnded) {
              send(201, sbx);
            }
          }, 500);
          return;
        }
        send(201, sbx);
        return;
      }

      const match = pathname.match(/^\/api\/v1\/sandboxes\/([^/]+)(?:\/(.*))?$/);
      if (match) {
        const [, id, rest = ""] = match;
        const sbx = sandboxes.get(id);
        if (!sbx) {
          send(404, { error: "not_found", message: `sandbox ${id} not found` });
          return;
        }

        if (method === "GET" && rest === "") {
          send(200, sbx);
          return;
        }

        if (method === "DELETE" && rest === "") {
          sandboxes.delete(id);
          tmuxSessions.delete(id);
          paneLogs.delete(id);
          aliveProcesses.delete(id);
          for (const key of Array.from(files.keys())) {
            if (key.startsWith(`${id}:`)) {
              files.delete(key);
            }
          }
          res.writeHead(204);
          res.end();
          return;
        }

        if (method === "POST" && rest === "fork") {
          const childId = `sbx-fork-${sbxSeq++}`;
          const child = {
            ...sbx,
            id: childId,
            name: body.name ?? childId,
            generation: sbx.generation + 1,
            preview_base_url: `https://on.ring0.run/s/${childId}`,
          };
          sandboxes.set(childId, child);
          tmuxSessions.set(childId, new Set(tmuxSessions.get(id) ?? []));
          paneLogs.set(childId, [...(paneLogs.get(id) ?? [])]);
          aliveProcesses.set(childId, new Set(aliveProcesses.get(id) ?? []));
          send(201, child);
          return;
        }

        if (method === "POST" && rest === "hibernate") {
          if (sbx.state !== "running") {
            send(409, {
              error: "failed_precondition",
              message: `cannot hibernate sandbox '${id}' in state ${sbx.state}`,
            });
            return;
          }
          sbx.state = "hibernated";
          send(200, {
            sandbox: sbx,
            snapshot_id: `snap-${id}`,
            snapshot_ms: 410,
            local_nvme_mib: 220,
            r2_zstd_mib: body.upload_to_r2 ? 95 : 0,
          });
          return;
        }

        if (method === "POST" && rest === "wake") {
          sbx.state = "running";
          sbx.generation += 1;
          send(200, {
            sandbox: sbx,
            wake_ms: 382,
            generation: sbx.generation,
          });
          return;
        }

        if (method === "PUT" && rest === "files") {
          const filePath = String(body.path);
          const content =
            typeof body.content === "string"
              ? body.content
              : typeof body.content_base64 === "string"
                ? Buffer.from(body.content_base64, "base64").toString("utf8")
                : "";
          files.set(`${id}:${filePath}`, content);
          send(200, {
            path: filePath,
            bytes_written: Buffer.byteLength(content, "utf8"),
          });
          return;
        }

        if (method === "GET" && rest === "files") {
          const filePath = parsedUrl.searchParams.get("path") ?? "";
          const key = `${id}:${filePath}`;
          if (!files.has(key)) {
            // The live API answers a read of a missing guest file with a bare 502, not a 404.
            res.writeHead(502, { "Content-Type": "text/plain" });
            res.end("error code: 502");
            return;
          }
          const content = files.get(key)!;
          send(200, {
            path: filePath,
            mode: 0o644,
            size_bytes: Buffer.byteLength(content, "utf8"),
            content_base64: Buffer.from(content, "utf8").toString("base64"),
            content_utf8: content,
          });
          return;
        }

        if (sbx.state !== "running" && (rest === "commands" || rest === "files")) {
          send(409, {
            error: "failed_precondition",
            message: `sandbox '${id}' is not running (state: ${sbx.state})`,
          });
          return;
        }

        if (method === "POST" && rest === "commands") {
          const cmd = String(body.cmd ?? "");

          // The live API answers an exec whose cwd does not exist in the guest with a
          // bare 502; a fresh microVM only has its stock directories.
          if (typeof body.cwd === "string" && !GUEST_STOCK_DIRS.has(body.cwd)) {
            res.writeHead(502, { "Content-Type": "text/plain" });
            res.end("error code: 502");
            return;
          }

          if (sbx.name === "gc-rollback-target" && cmd.includes("tmux new-session")) {
            if (typeof onRollbackStartReady === "function") {
              onRollbackStartReady(id);
            }
            setTimeout(() => {
              if (!res.writableEnded) {
                send(200, {
                  exit_code: 0,
                  stdout: "",
                  stderr: "",
                  duration_ms: 500,
                  truncated: false,
                });
              }
            }, 500);
            return;
          }

          if (cmd.includes("tmux new-session -d -s main")) {
            if (tmuxSessions.get(id)?.has("main")) {
              // `tmux has-session || { ... }`: nothing after has-session runs.
              send(200, { exit_code: 0, stdout: "", stderr: "", duration_ms: 3, truncated: false });
              return;
            }
            for (const m of cmd.matchAll(/printf '%s' '([^']*)' > '(\/run\/ring0\/gc-meta\/[^']+)'/g)) {
              files.set(`${id}:${m[2]}`, m[1]);
            }
            tmuxSessions.get(id)?.add("main");
            send(200, { exit_code: 0, stdout: "", stderr: "", duration_ms: 14, truncated: false });
            return;
          }

          if (cmd === "tmux has-session -t main") {
            const exists = tmuxSessions.get(id)?.has("main");
            send(200, {
              exit_code: exists ? 0 : 1,
              stdout: "",
              stderr: exists ? "" : "can't find session: main\n",
              duration_ms: 5,
              truncated: false,
            });
            return;
          }

          if (cmd.startsWith("tmux capture-pane -t main -p -S -")) {
            const lines = paneLogs.get(id) ?? [];
            send(200, {
              exit_code: 0,
              stdout: `${lines.join("\n")}\n`,
              stderr: "",
              duration_ms: 6,
              truncated: false,
            });
            return;
          }

          if (cmd.startsWith("tmux send-keys -t main -l -- ")) {
            paneLogs.get(id)?.push(`NUDGE: ${cmd}`);
            send(200, { exit_code: 0, stdout: "", stderr: "", duration_ms: 5, truncated: false });
            return;
          }

          if (cmd === "tmux send-keys -t main C-c") {
            paneLogs.get(id)?.push("CTRL-C");
            send(200, { exit_code: 0, stdout: "", stderr: "", duration_ms: 4, truncated: false });
            return;
          }

          if (cmd.startsWith("tmux send-keys -t main ")) {
            paneLogs.get(id)?.push(`KEYS: ${cmd}`);
            send(200, { exit_code: 0, stdout: "", stderr: "", duration_ms: 5, truncated: false });
            return;
          }

          if (cmd === "tmux clear-history -t main") {
            paneLogs.set(id, []);
            send(200, { exit_code: 0, stdout: "", stderr: "", duration_ms: 4, truncated: false });
            return;
          }

          if (cmd.includes("pgrep -x --")) {
            const aliveSet = aliveProcesses.get(id) ?? new Set<string>();
            const matched = Array.from(aliveSet).some((proc) => cmd.includes(`'${proc}'`));
            send(200, {
              exit_code: matched ? 0 : 1,
              stdout: "",
              stderr: "",
              duration_ms: 4,
              truncated: false,
            });
            return;
          }

          if (cmd === "tmux list-windows -t main -F '#{window_activity}'") {
            const exists = tmuxSessions.get(id)?.has("main");
            send(200, {
              exit_code: exists ? 0 : 1,
              stdout: exists ? `${PANE_ACTIVITY_UNIX - 60}\n${PANE_ACTIVITY_UNIX}\n` : "",
              stderr: exists ? "" : "can't find session: main\n",
              duration_ms: 5,
              truncated: false,
            });
            return;
          }

          const readMeta = cmd.match(/^if \[ -f '([^']+)' \]; then base64 -w 0 '[^']+'; fi$/);
          if (readMeta) {
            const stored = files.get(`${id}:${readMeta[1]}`);
            send(200, {
              exit_code: 0,
              stdout: stored === undefined ? "" : Buffer.from(stored, "utf8").toString("base64"),
              stderr: "",
              duration_ms: 4,
              truncated: false,
            });
            return;
          }

          if (cmd.startsWith("rm -f '")) {
            const pathMatch = cmd.match(/^rm -f '([^']+)'$/);
            if (pathMatch) {
              files.delete(`${id}:${pathMatch[1]}`);
            }
            send(200, { exit_code: 0, stdout: "", stderr: "", duration_ms: 4, truncated: false });
            return;
          }

          if (cmd === "BIG_OUTPUT") {
            send(200, {
              exit_code: 3,
              stdout: "a".repeat(BIG_OUTPUT_BYTES),
              stderr: "tail-of-stderr\n",
              duration_ms: 12,
              truncated: false,
            });
            return;
          }

          if (cmd.includes("EXIT_42")) {
            send(200, {
              exit_code: 42,
              stdout: "partial output\n",
              stderr: "fatal: boom\n",
              duration_ms: 9,
              truncated: false,
            });
            return;
          }

          send(200, {
            exit_code: 0,
            stdout: `exec-ok: ${cmd}\n`,
            stderr: "",
            duration_ms: 10,
            truncated: false,
          });
          return;
        }
      }

      send(404, { error: "not_found", message: `unhandled ${method} ${pathname}` });
    });
  });

  return new Promise((resolve) => {
    server.listen(0, "127.0.0.1", () => {
      const addr = server.address() as AddressInfo;
      resolve({
        server,
        baseUrl: `http://127.0.0.1:${addr.port}`,
        requests,
        sandboxes,
        files,
        paneLogs,
        listedState,
        setOnRollbackStartReady(fn) {
          onRollbackStartReady = fn;
        },
      });
    });
  });
}

describe("ring0-gascity-pack", () => {
  let mock: MockApi;

  before(async () => {
    mock = await startMockApi();
  });

  after(async () => {
    await new Promise<void>((resolve) => mock.server.close(() => resolve()));
  });

  it("1. ships a genuine Gas City pack.toml (schema = 2, protocol = 0) and executable scripts/gc-runtime-ring0", () => {
    const pkg = JSON.parse(fs.readFileSync(path.join(PACK_ROOT, "package.json"), "utf8")) as { version: string };
    const toml = fs.readFileSync(path.join(PACK_ROOT, "pack.toml"), "utf8");
    assert.match(toml, /\[pack\]/);
    assert.match(toml, /name\s*=\s*"ring0"/);
    assert.match(toml, /schema\s*=\s*2/);
    assert.ok(toml.includes(`version = "${pkg.version}"`), `pack.toml version must match package.json (${pkg.version})`);
    assert.match(toml, /\[runtimes\.ring0\]/);
    assert.match(toml, /command\s*=\s*"scripts\/gc-runtime-ring0"/);
    assert.match(toml, /protocol\s*=\s*0/);

    const stat = fs.statSync(RUNTIME_SCRIPT);
    assert.ok(stat.isFile(), "scripts/gc-runtime-ring0 must exist");
    assert.ok((stat.mode & 0o111) !== 0, "scripts/gc-runtime-ring0 must be executable");

    const scriptBody = fs.readFileSync(RUNTIME_SCRIPT, "utf8");
    assert.match(scriptBody, /^#!\/usr\/bin\/env sh/m);
    assert.match(scriptBody, /dist\/index\.js/);
  });

  it("2. bootCity() default idle-sleep mode, alwaysOn mode, setWakeHint(), and live forkCity()", async () => {
    assert.equal(DEFAULT_GASCITY_SUPERVISOR_PORT, 8372);

    const city = await bootCity({
      apiUrl: mock.baseUrl,
      apiKey: VALID_KEY,
      cityName: "Acme City",
      defaultProvider: "claude",
      rigs: ["https://github.com/acme/api", "https://github.com/acme/web"],
      bootstrapCmd: "gc init --provider claude && gc start",
      envVars: { ANTHROPIC_API_KEY: "ring0_placeholder_anthropic" },
      networkPolicy: {
        outbound: "allow",
        inbound: "ring0-only",
        allow_domains: ["api.anthropic.com", "api.github.com", "slack.com"],
      },
    });

    assert.equal(city.cityName, "Acme City");
    assert.equal(city.slug, "acme-city");
    assert.equal(city.supervisorPort, 8372);
    assert.equal(city.sandbox.size, "default");
    assert.equal(city.sandbox.idle_hibernate_secs, 0);
    assert.equal(city.sandbox.hard_ttl_secs, 0);
    assert.equal(city.alwaysOn, true);
    assert.equal(city.defaultProvider, "claude");
    assert.deepEqual(city.rigs, ["https://github.com/acme/api", "https://github.com/acme/web"]);
    // The production edge routes previews by subdomain; the path form in the API's
    // preview_base_url answers 404 there.
    assert.equal(city.dashboardUrl, `https://${city.sandbox.id}-8372.on.ring0.run/`);
    assert.equal(
      city.extmsgInboundUrl,
      `https://${city.sandbox.id}-8372.on.ring0.run/v0/city/acme-city/extmsg/inbound`,
    );
    const localEdgeCity = await bootCity({
      apiUrl: mock.baseUrl,
      apiKey: VALID_KEY,
      edgeUrl: "http://127.0.0.1:8090/",
      cityName: "local-edge",
    });
    assert.equal(
      localEdgeCity.dashboardUrl,
      `http://127.0.0.1:8090/s/${localEdgeCity.sandbox.id}/8372/`,
      "a local or IP edge uses path routing, as the API's own preview URLs do",
    );
    await localEdgeCity.destroy();
    assert.equal(city.bootstrapExec?.exit_code, 0);

    const wakeHint = await city.setWakeHint("+15m", "standup-check");
    assert.equal(wakeHint.path, WAKE_HINT_PATH);
    assert.equal(mock.files.get(`${city.sandbox.id}:${WAKE_HINT_PATH}`), "+15m standup-check\n");

    const wakeHintNoLabel = await city.setWakeHint("+300s");
    assert.equal(wakeHintNoLabel.label, null);
    assert.equal(mock.files.get(`${city.sandbox.id}:${WAKE_HINT_PATH}`), "+300s\n");

    const forked = await city.forkCity("test-formula");
    assert.equal(forked.forkMode, "live_ram_and_disk");
    assert.equal(forked.parentSandboxId, city.sandbox.id);
    assert.equal(forked.branchName, "test-formula");
    assert.notEqual(forked.sandbox.id, city.sandbox.id);

    const forkReq = mock.requests.find(
      (r) => r.method === "POST" && r.pathname === `/api/v1/sandboxes/${city.sandbox.id}/fork`,
    );
    assert.ok(forkReq, "expected POST /fork request");
    assert.equal(forkReq.body.mode, "live_ram_and_disk");

    const hib = await city.hibernate();
    assert.equal(hib.sandbox.state, "hibernated");
    const woke = await city.wake();
    assert.equal(woke.sandbox.state, "running");
    const status = await city.status();
    assert.equal(status.state, "running");
    assert.equal(status.dashboardUrl, city.dashboardUrl);

    await forked.destroy();
    await city.destroy();
    assert.equal(mock.sandboxes.has(forked.sandbox.id), false);
    assert.equal(mock.sandboxes.has(city.sandbox.id), false);

    const host = new GasCityRing0Host({ apiUrl: mock.baseUrl, apiKey: VALID_KEY });
    const alwaysOnCity = await host.bootCity({
      cityName: "always-on-hq",
      size: "small",
      defaultProvider: "codex",
      alwaysOn: true,
    });
    assert.equal(alwaysOnCity.alwaysOn, true);
    assert.equal(alwaysOnCity.sandbox.size, "small");
    assert.equal(alwaysOnCity.sandbox.idle_hibernate_secs, 0);
    assert.equal(alwaysOnCity.sandbox.hard_ttl_secs, 0);
    await alwaysOnCity.destroy();
  });

  it("3. scripts/gc-runtime-ring0 subprocess executes full Gas City Exec Session Provider protocol", async () => {
    const baseEnv = {
      RING0_API_URL: mock.baseUrl,
      RING0_API_KEY: VALID_KEY,
      RING0_GC_SIZE: "small",
      RING0_GC_IDLE_HIBERNATE_SECS: "900",
      RING0_GC_PREFIX: "gc-",
    };

    const protoProbe = await runProvider(["protocol"], { env: baseEnv });
    assert.equal(protoProbe.code, 2, "protocol probe must exit 2 for version-0 floor");

    const unknownOp = await runProvider(["not-a-real-op", "worker-1"], { env: baseEnv });
    assert.equal(unknownOp.code, 2, "unknown operation must exit 2");

    const beforeStart = await runProvider(["is-running", "city--coder-1"], { env: baseEnv });
    assert.equal(beforeStart.code, 0);
    assert.equal(beforeStart.stdout.trim(), "false");

    const started = await runProvider(["start", "city--coder-1"], {
      env: baseEnv,
      stdin: JSON.stringify({
        command: "claude --print",
        work_dir: "/workspace/api",
        env: { GC_AGENT: "coder-1", GC_CONTROLLER_TOKEN: "" },
      }),
    });
    assert.equal(started.code, 0, `start failed: ${started.stderr}`);
    const runtimeCreateReq = mock.requests.find(
      (r) => r.method === "POST" && r.pathname === "/api/v1/sandboxes" && r.body.name === "gc-city--coder-1",
    );
    assert.ok(runtimeCreateReq, "expected runtime start to POST /api/v1/sandboxes");
    assert.equal("region" in runtimeCreateReq.body, false);
    assert.equal(runtimeCreateReq.body.idle_hibernate_secs, 900);
    assert.deepEqual(
      runtimeCreateReq.body.env_vars,
      { GC_AGENT: "coder-1" },
      "an empty env value means unset: it must not reach the microVM as an empty variable",
    );
    assert.equal(
      runtimeCreateReq.body.hard_ttl_secs,
      0,
      "session microVMs must not inherit the API's 24 h hard TTL, which stops (not hibernates) them",
    );
    const startExecReq = mock.requests.find(
      (r) => r.method === "POST" && r.pathname.endsWith("/commands") && String(r.body.cmd).includes("tmux new-session"),
    );
    assert.ok(startExecReq, "expected start to exec tmux new-session");
    assert.equal("cwd" in startExecReq.body, false, "work_dir is a host path: start must not send it as exec cwd");
    assert.match(String(startExecReq.body.cmd), /^mkdir -p '\/workspace\/api' && .*-c '\/workspace\/api'/);
    assert.deepEqual(startExecReq.body.env, { GC_AGENT: "coder-1" });

    const started2 = await runProvider(["start", "other--reviewer-1"], {
      env: { ...baseEnv, RING0_GC_HARD_TTL_SECS: "3600" },
      stdin: JSON.stringify({ command: "codex" }),
    });
    assert.equal(started2.code, 0, `start2 failed: ${started2.stderr}`);
    const ttlCreateReq = mock.requests.find(
      (r) => r.method === "POST" && r.pathname === "/api/v1/sandboxes" && r.body.name === "gc-other--reviewer-1",
    );
    assert.equal(ttlCreateReq?.body.hard_ttl_secs, 3600, "RING0_GC_HARD_TTL_SECS sets the hard TTL");

    const runningCheck = await runProvider(["is-running", "city--coder-1"], { env: baseEnv });
    assert.equal(runningCheck.stdout.trim(), "true");

    const aliveYes = await runProvider(["process-alive", "city--coder-1"], {
      env: baseEnv,
      stdin: "claude\ncodex\n",
    });
    assert.equal(aliveYes.stdout.trim(), "true");

    const aliveNo = await runProvider(["process-alive", "city--coder-1"], {
      env: baseEnv,
      stdin: "nonexistent-proc\n",
    });
    assert.equal(aliveNo.stdout.trim(), "false");

    const aliveNoNames = await runProvider(["process-alive", "city--coder-1"], { env: baseEnv, stdin: "" });
    assert.equal(aliveNoNames.code, 0);
    assert.equal(aliveNoNames.stdout.trim(), "true", "no process names must read alive (RPP-PROCESS-001)");

    assert.equal(
      (await runProvider(["set-meta", "city--coder-1", "bead.active"], { env: baseEnv, stdin: "bd-42" })).code,
      0,
    );
    assert.equal(
      (await runProvider(["get-meta", "city--coder-1", "bead.active"], { env: baseEnv })).stdout,
      "bd-42",
    );
    assert.equal(
      (await runProvider(["remove-meta", "city--coder-1", "bead.active"], { env: baseEnv })).code,
      0,
    );
    const unsetMeta = await runProvider(["get-meta", "city--coder-1", "bead.active"], { env: baseEnv });
    assert.equal(unsetMeta.code, 0, `get-meta of an unset key must exit 0: ${unsetMeta.stderr}`);
    assert.equal(unsetMeta.stdout, "");

    const prompt = "› ";
    assert.equal(
      (await runProvider(["set-meta", "city--coder-1", "GC_READY_PROMPT_PREFIX"], { env: baseEnv, stdin: prompt })).code,
      0,
    );
    assert.equal(
      (await runProvider(["get-meta", "city--coder-1", "GC_READY_PROMPT_PREFIX"], { env: baseEnv })).stdout,
      prompt,
      "get-meta must answer the stored value byte for byte",
    );

    const missingSessionMeta = await runProvider(["get-meta", "no-such-session", "GC_SESSION_ID"], { env: baseEnv });
    assert.equal(missingSessionMeta.code, 0);
    assert.equal(missingSessionMeta.stdout, "");

    assert.equal(
      (await runProvider(["nudge", "city--coder-1"], { env: baseEnv, stdin: "check failing tests\n" })).code,
      0,
    );
    assert.equal(
      (await runProvider(["send-keys", "city--coder-1", "C-l", "Enter"], { env: baseEnv })).code,
      0,
    );
    assert.equal((await runProvider(["interrupt", "city--coder-1"], { env: baseEnv })).code, 0);

    const peeked = await runProvider(["peek", "city--coder-1", "50"], { env: baseEnv });
    assert.match(peeked.stdout, /NUDGE:.*check failing tests/);
    assert.match(peeked.stdout, /KEYS:.*'C-l' 'Enter'/);
    assert.match(peeked.stdout, /CTRL-C/);

    assert.equal(
      (await runProvider(["clear-scrollback", "city--coder-1"], { env: baseEnv })).code,
      0,
    );

    const execOk = await runProvider(["exec", "city--coder-1"], {
      env: baseEnv,
      stdin: "echo hello",
    });
    assert.equal(execOk.code, 0);
    assert.equal(execOk.stdout, "exec-ok: echo hello\n");

    const execFail = await runProvider(["exec", "city--coder-1"], {
      env: baseEnv,
      stdin: "EXIT_42",
    });
    assert.equal(execFail.code, 42, "exec must propagate exact non-zero exit_code");
    assert.equal(execFail.stdout, "partial output\nfatal: boom\n");

    const execBig = await runProvider(["exec", "city--coder-1"], { env: baseEnv, stdin: "BIG_OUTPUT" });
    assert.equal(execBig.code, 3);
    assert.equal(
      execBig.stdout.length,
      BIG_OUTPUT_BYTES + "tail-of-stderr\n".length,
      "exec must deliver all output before exiting, not just what fits in the pipe buffer",
    );
    assert.ok(execBig.stdout.endsWith("tail-of-stderr\n"));

    const listAll = await runProvider(["list-running"], { env: baseEnv });
    assert.deepEqual(listAll.stdout.trim().split("\n").sort(), [
      "city--coder-1",
      "other--reviewer-1",
    ]);

    const listFiltered = await runProvider(["list-running", "city--"], { env: baseEnv });
    assert.equal(listFiltered.stdout.trim(), "city--coder-1");

    const activity = await runProvider(["get-last-activity", "city--coder-1"], { env: baseEnv });
    assert.equal(activity.code, 0);
    assert.equal(
      activity.stdout,
      `${new Date(PANE_ACTIVITY_UNIX * 1000).toISOString().replace(/\.000Z$/, "Z")}\n`,
      "last activity is the agent's newest tmux window activity, not the sandbox state change",
    );
    const noActivity = await runProvider(["get-last-activity", "no-such-session"], { env: baseEnv });
    assert.equal(noActivity.code, 0);
    assert.equal(noActivity.stdout, "", "an unknown session reports no activity (empty = unsupported)");

    const attached = await runProvider(["is-attached", "city--coder-1"], { env: baseEnv });
    assert.equal(attached.stdout.trim(), "false");

    const stopHib = await runProvider(["stop", "other--reviewer-1"], {
      env: { ...baseEnv, RING0_GC_STOP_MODE: "hibernate" },
    });
    assert.equal(stopHib.code, 0);
    assert.equal(
      (await runProvider(["is-running", "other--reviewer-1"], { env: baseEnv })).stdout.trim(),
      "false",
    );

    assert.equal((await runProvider(["stop", "city--coder-1"], { env: baseEnv })).code, 0);
    assert.equal((await runProvider(["stop", "city--coder-1"], { env: baseEnv })).code, 0);
    assert.equal((await runProvider(["stop", "other--reviewer-1"], { env: baseEnv })).code, 0);
  });

  it("5. driving ops are best-effort (exit 0, nothing sent) for missing and hibernated sessions", async () => {
    const baseEnv = { RING0_API_URL: mock.baseUrl, RING0_API_KEY: VALID_KEY, RING0_GC_PREFIX: "gc-" };
    const started = await runProvider(["start", "drive-hib"], { env: baseEnv, stdin: "{}" });
    assert.equal(started.code, 0, started.stderr);
    const sbx = Array.from(mock.sandboxes.values()).find((s) => s.name === "gc-drive-hib");
    assert.ok(sbx);
    sbx.state = "hibernated";
    const sent = mock.requests.length;

    for (const name of ["drive-hib", "never-started"]) {
      for (const [op, ...args] of [["nudge"], ["send-keys", "Enter"], ["interrupt"], ["clear-scrollback"]]) {
        const res = await runProvider([op, name, ...args], { env: baseEnv, stdin: op === "nudge" ? "hello" : "" });
        assert.equal(res.code, 0, `${op} ${name} must be best-effort: ${res.stderr}`);
      }
      const meta = await runProvider(["get-meta", name, "GC_SESSION_ID"], { env: baseEnv });
      assert.equal(meta.code, 0, `get-meta ${name} must print nothing and exit 0: ${meta.stderr}`);
      assert.equal(meta.stdout, "");
    }
    assert.equal(
      mock.requests.slice(sent).some((r) => r.pathname.endsWith("/commands") || r.pathname.endsWith("/wake")),
      false,
      "driving ops must not exec into or wake a stopped session",
    );
    assert.equal((await runProvider(["stop", "drive-hib"], { env: baseEnv })).code, 0);
  });

  it("6. stop in hibernate mode is idempotent and never fails on a sandbox that cannot be hibernated", async () => {
    const env = {
      RING0_API_URL: mock.baseUrl,
      RING0_API_KEY: VALID_KEY,
      RING0_GC_PREFIX: "gc-",
      RING0_GC_STOP_MODE: "hibernate",
    };
    const byName = (name: string) => Array.from(mock.sandboxes.values()).find((s) => s.name === name);

    // A hibernation finished (for example one Gas City canceled at its stop deadline) while
    // the listing still reports the sandbox running.
    assert.equal((await runProvider(["start", "stop-stale"], { env, stdin: "{}" })).code, 0);
    const stale = byName("gc-stop-stale");
    assert.ok(stale);
    stale.state = "hibernated";
    mock.listedState.set(stale.id, "running");
    const staleRunning = await runProvider(["is-running", "stop-stale"], { env });
    assert.equal(staleRunning.code, 0, `is-running must answer, not fail, while the listing trails: ${staleRunning.stderr}`);
    assert.equal(staleRunning.stdout, "false\n");
    const staleAlive = await runProvider(["process-alive", "stop-stale"], { env, stdin: "claude\n" });
    assert.equal(staleAlive.code, 0, staleAlive.stderr);
    assert.equal(staleAlive.stdout, "false\n");
    const again = await runProvider(["stop", "stop-stale"], { env });
    mock.listedState.delete(stale.id);
    assert.equal(again.code, 0, `a repeated stop must succeed: ${again.stderr}`);
    assert.equal(stale.state, "hibernated", "an already hibernated session is kept");

    // A sandbox the platform stopped (hard TTL) holds nothing to keep and cannot be hibernated.
    assert.equal((await runProvider(["start", "stop-dead"], { env, stdin: "{}" })).code, 0);
    const dead = byName("gc-stop-dead");
    assert.ok(dead);
    dead.state = "stopped";
    const stopDead = await runProvider(["stop", "stop-dead"], { env });
    assert.equal(stopDead.code, 0, `stop of a stopped sandbox must succeed: ${stopDead.stderr}`);
    assert.equal(mock.sandboxes.has(dead.id), false, "a sandbox that cannot be woken is destroyed");

    assert.equal((await runProvider(["stop", "stop-stale"], { env: { ...env, RING0_GC_STOP_MODE: "destroy" } })).code, 0);
  });

  it("7. start exits 75 (EX_TEMPFAIL) when the platform has no capacity", async () => {
    const env = { RING0_API_URL: mock.baseUrl, RING0_API_KEY: VALID_KEY, RING0_GC_PREFIX: "gc-" };
    const res = await runProvider(["start", "no-capacity"], { env, stdin: "{}" });
    assert.equal(res.code, 75, `capacity exhaustion is a retryable start failure: ${res.stderr}`);
    assert.match(res.stderr, /no compute node currently has capacity/);
    assert.equal(
      Array.from(mock.sandboxes.values()).some((s) => s.name === "gc-no-capacity"),
      false,
    );
  });

  it("8. scripts/gc-runtime-ring0 runs the op when the pack is reached through a symlink", async () => {
    // pnpm node_modules, npm link, and macOS /tmp (-> /private/tmp) all put a symlink in
    // the path Gas City execs. The provider must not silently skip the op there.
    const linkDir = fs.mkdtempSync(path.join(os.tmpdir(), "gc-pack-link-"));
    const linkedPack = path.join(linkDir, "ring0-gascity-pack");
    fs.symlinkSync(PACK_ROOT, linkedPack);
    try {
      const res = await runProvider(["is-running", "never-started"], {
        env: { RING0_API_URL: mock.baseUrl, RING0_API_KEY: VALID_KEY, RING0_GC_PREFIX: "gc-" },
        script: path.join(linkedPack, "scripts", "gc-runtime-ring0"),
      });
      assert.equal(res.code, 0, res.stderr);
      assert.equal(res.stdout, "false\n", "is-running through a symlinked pack path must answer");
    } finally {
      fs.rmSync(linkDir, { recursive: true, force: true });
    }
  });

  it("9. start refuses an already-running session but resumes a hibernated one", async () => {
    const env = { RING0_API_URL: mock.baseUrl, RING0_API_KEY: VALID_KEY, RING0_GC_PREFIX: "gc-" };
    const cfg = JSON.stringify({ command: "sleep 300" });
    assert.equal((await runProvider(["start", "twice"], { env, stdin: cfg })).code, 0);

    const second = await runProvider(["start", "twice"], { env, stdin: cfg });
    assert.equal(second.code, 1, "a second start must fail so gc never double-launches (RPP-LIFECYCLE-002)");
    assert.match(second.stderr, /already running/, "gc reads 'already running' as the name being taken");

    // RING0_GC_STOP_MODE=hibernate keeps the agent's tmux session in RAM: the next start wakes
    // the sandbox and resumes it instead of failing.
    const hibEnv = { ...env, RING0_GC_STOP_MODE: "hibernate" };
    assert.equal((await runProvider(["stop", "twice"], { env: hibEnv })).code, 0);
    assert.equal((await runProvider(["is-running", "twice"], { env: hibEnv })).stdout, "false\n");
    const resumed = await runProvider(["start", "twice"], { env: hibEnv, stdin: cfg });
    assert.equal(resumed.code, 0, `start must resume a hibernated session: ${resumed.stderr}`);
    assert.equal((await runProvider(["is-running", "twice"], { env })).stdout, "true\n");

    assert.equal((await runProvider(["stop", "twice"], { env })).code, 0);
  });

  it("10. scripts/gc-runtime-ring0 fails with an actionable error when dist/ cannot be built", async () => {
    // A Git checkout of the pack (what `gc import add <repo url>` clones) has no dist/ and no
    // node_modules, so the fallback build cannot run.
    const bare = fs.mkdtempSync(path.join(os.tmpdir(), "gc-pack-bare-"));
    try {
      fs.mkdirSync(path.join(bare, "scripts"));
      fs.copyFileSync(RUNTIME_SCRIPT, path.join(bare, "scripts", "gc-runtime-ring0"));
      fs.chmodSync(path.join(bare, "scripts", "gc-runtime-ring0"), 0o755);
      fs.writeFileSync(
        path.join(bare, "package.json"),
        JSON.stringify({ name: "bare", private: true, scripts: { build: "exit 1" } }),
      );
      const res = await runProvider(["protocol"], { script: path.join(bare, "scripts", "gc-runtime-ring0") });
      assert.equal(res.code, 1, "a provider that cannot run must fail, not exit 2 (unknown op) or 127");
      assert.match(res.stderr, /dist\/index\.js is missing.*npm install && npm run build/);
    } finally {
      fs.rmSync(bare, { recursive: true, force: true });
    }
  });

  it("11. stop destroys every sandbox carrying the session's name", async () => {
    // The API accepts duplicate names, and two concurrent starts of one session (observed
    // live) each create a sandbox. stop must not leave one running behind.
    const env = { RING0_API_URL: mock.baseUrl, RING0_API_KEY: VALID_KEY, RING0_GC_PREFIX: "gc-" };
    for (const id of ["sbx-dup-a", "sbx-dup-b"]) {
      mock.sandboxes.set(id, { id, name: "gc-dup", size: "micro", state: "running", last_state_change_unix: 1 });
    }
    const stopped = await runProvider(["stop", "dup"], { env });
    assert.equal(stopped.code, 0, stopped.stderr);
    assert.equal(mock.sandboxes.has("sbx-dup-a") || mock.sandboxes.has("sbx-dup-b"), false, "no duplicate may survive stop");
    assert.equal((await runProvider(["is-running", "dup"], { env })).stdout, "false\n");
  });

  it("12. start seeds the session identity that get-meta answers, and resume keeps it", async () => {
    // Gas City reads GC_SESSION_ID / GC_INSTANCE_TOKEN / GC_RUNTIME_EPOCH with get-meta to
    // tell whose box a running session is; empty answers read as another session's box,
    // and Gas City 1.5.1 then rolls back every pending create it finds alive.
    const env = { RING0_API_URL: mock.baseUrl, RING0_API_KEY: VALID_KEY, RING0_GC_PREFIX: "gc-" };
    const identity = { GC_SESSION_ID: "mc-seed", GC_INSTANCE_TOKEN: "tok-1", GC_RUNTIME_EPOCH: "3" };
    const started = await runProvider(["start", "seeded"], {
      env,
      stdin: JSON.stringify({ command: "sleep 300", env: { GC_AGENT: "a", ...identity } }),
    });
    assert.equal(started.code, 0, started.stderr);
    for (const [key, value] of Object.entries(identity)) {
      const got = await runProvider(["get-meta", "seeded", key], { env });
      assert.equal(got.stdout, value, `get-meta ${key} must answer the identity the session started with`);
    }
    assert.equal((await runProvider(["get-meta", "seeded", "GC_AGENT"], { env })).stdout, "", "only identity keys are seeded");

    const hibEnv = { ...env, RING0_GC_STOP_MODE: "hibernate" };
    assert.equal((await runProvider(["stop", "seeded"], { env: hibEnv })).code, 0);
    const resumed = await runProvider(["start", "seeded"], {
      env: hibEnv,
      stdin: JSON.stringify({ command: "sleep 300", env: { ...identity, GC_INSTANCE_TOKEN: "tok-2" } }),
    });
    assert.equal(resumed.code, 0, resumed.stderr);
    assert.equal(
      (await runProvider(["get-meta", "seeded", "GC_INSTANCE_TOKEN"], { env })).stdout,
      "tok-1",
      "a resumed tmux session is still the first incarnation",
    );
    assert.equal((await runProvider(["stop", "seeded"], { env })).code, 0);
  });

  it("4. scripts/gc-runtime-ring0 rolls back newly created microVM on SIGTERM mid-start", async () => {
    const baseEnv = {
      RING0_API_URL: mock.baseUrl,
      RING0_API_KEY: VALID_KEY,
      RING0_GC_PREFIX: "gc-",
    };

    let createdId: string | null = null;
    let spawnedChild: ChildProcess | null = null;
    mock.setOnRollbackStartReady((id) => {
      createdId = id;
      if (spawnedChild) {
        spawnedChild.kill("SIGTERM");
      }
    });

    const result = await runProvider(["start", "rollback-target"], {
      env: baseEnv,
      stdin: JSON.stringify({ command: "claude" }),
      onSpawn(child) {
        spawnedChild = child;
      },
    });
    mock.setOnRollbackStartReady(null);

    assert.ok(createdId, "expected sandbox to be created before SIGTERM");
    assert.equal(result.code, 143, "SIGTERM rollback should exit 143");
    assert.equal(
      mock.sandboxes.has(createdId),
      false,
      "SIGTERM mid-start must destroy the created microVM",
    );

    // SIGTERM while the create request itself is still in flight.
    let inFlightId: string | null = null;
    let child2: ChildProcess | null = null;
    mock.setOnRollbackStartReady((id) => {
      inFlightId = id;
      child2?.kill("SIGTERM");
    });
    const result2 = await runProvider(["start", "slow-create"], {
      env: baseEnv,
      stdin: JSON.stringify({ command: "claude" }),
      onSpawn(child) {
        child2 = child;
      },
    });
    mock.setOnRollbackStartReady(null);
    assert.ok(inFlightId, "expected the create request to reach the API before SIGTERM");
    assert.equal(result2.code, 143);
    assert.equal(
      mock.sandboxes.has(inFlightId),
      false,
      "a sandbox whose create was in flight at SIGTERM must be destroyed, not leaked",
    );
  });

  it("13. bootCity destroys newly created microVM if bootstrapCmd exec throws", async () => {
    const beforeCount = mock.sandboxes.size;
    // Trigger an exec rejection by closing/failing commands on a custom mock client
    const host = new GasCityRing0Host({ apiUrl: mock.baseUrl, apiKey: VALID_KEY });
    let createdId: string | undefined;
    const origCreate = host.client.createSandbox.bind(host.client);
    const origExec = host.client.exec.bind(host.client);
    (host.client as any).createSandbox = async (req: any) => {
      const sbx = await origCreate(req);
      createdId = sbx.id;
      return sbx;
    };
    (host.client as any).exec = async () => {
      throw new Error("simulated bootstrap timeout");
    };
    try {
      await assert.rejects(
        () => host.bootCity({ cityName: "Leak Test City", bootstrapCmd: "gc init" }),
        /simulated bootstrap timeout/,
      );
      assert.ok(createdId, "expected sandbox to have been created before bootstrapCmd threw");
      assert.equal(
        mock.sandboxes.has(createdId),
        false,
        "bootCity must destroy the newly created sandbox when bootstrapCmd exec throws",
      );
      assert.equal(mock.sandboxes.size, beforeCount);
    } finally {
      (host.client as any).createSandbox = origCreate;
      (host.client as any).exec = origExec;
    }
  });

  it("14. nudge and send-keys escape trailing semicolons for tmux and terminate options with --", async () => {
    // Unit-check tmux escaping helper directly
    assert.equal(escapeTmuxArg("Run SELECT 1;"), "Run SELECT 1\\;");
    assert.equal(escapeTmuxArg(";"), "\\;");
    assert.equal(escapeTmuxArg("foo\\;"), "foo\\\\;");
    assert.equal(escapeTmuxArg("foo;bar"), "foo;bar");

    const env = { RING0_API_URL: mock.baseUrl, RING0_API_KEY: VALID_KEY, RING0_GC_PREFIX: "gc-" };
    assert.equal(
      (await runProvider(["start", "tmux-semi"], { env, stdin: JSON.stringify({ command: "sleep 300" }) })).code,
      0,
    );
    try {
      const nudgeRes = await runProvider(["nudge", "tmux-semi"], {
        env,
        stdin: "Run SELECT 1;\n",
      });
      assert.equal(nudgeRes.code, 0, nudgeRes.stderr);

      const keysRes = await runProvider(["send-keys", "tmux-semi", "-l", "x;", "kill-server"], {
        env,
      });
      assert.equal(keysRes.code, 0, keysRes.stderr);

      const peeked = await runProvider(["peek", "tmux-semi", "50"], { env });
      assert.equal(peeked.code, 0);
      assert.ok(
        peeked.stdout.includes("tmux send-keys -t main -l -- 'Run SELECT 1\\;'"),
        `expected escaped trailing semicolon in nudge, got:\n${peeked.stdout}`,
      );
      assert.ok(
        peeked.stdout.includes("tmux send-keys -t main -- '-l' 'x\\;' 'kill-server'"),
        `expected -- option terminator and escaped trailing semicolon in send-keys, got:\n${peeked.stdout}`,
      );
    } finally {
      await runProvider(["stop", "tmux-semi"], { env });
    }
  });
});
