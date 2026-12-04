import { describe, it, before, after } from "node:test";
import assert from "node:assert/strict";
import http from "node:http";
import type { AddressInfo } from "node:net";
import fs from "node:fs";
import path from "node:path";
import { spawn, type ChildProcess } from "node:child_process";
import { fileURLToPath } from "node:url";
import {
  bootCity,
  GasCityRing0Host,
  DEFAULT_GASCITY_SUPERVISOR_PORT,
  WAKE_HINT_PATH,
} from "../src/index.js";

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const PACK_ROOT =
  path.basename(path.resolve(__dirname, "..")) === ".test-dist"
    ? path.resolve(__dirname, "..", "..")
    : path.resolve(__dirname, "..");
const RUNTIME_SCRIPT = path.join(PACK_ROOT, "scripts", "gc-runtime-ring0");
const VALID_KEY = "ring0_gascity_test_key";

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
  } = {},
): Promise<ProviderRunResult> {
  const { stdin = "", env = {}, onSpawn } = options;
  return new Promise((resolve, reject) => {
    const child = spawn(RUNTIME_SCRIPT, args, {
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
        send(200, Array.from(sandboxes.values()));
        return;
      }

      if (method === "POST" && pathname === "/api/v1/sandboxes") {
        const id = `sbx-gc-${sbxSeq++}`;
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
          idle_hibernate_secs: body.idle_hibernate_secs ?? 600,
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
            send(404, { error: "not_found", message: `file not found: ${filePath}` });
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

        if (method === "POST" && rest === "commands") {
          const cmd = String(body.cmd ?? "");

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

          if (cmd.startsWith("rm -f '")) {
            const pathMatch = cmd.match(/^rm -f '([^']+)'$/);
            if (pathMatch) {
              files.delete(`${id}:${pathMatch[1]}`);
            }
            send(200, { exit_code: 0, stdout: "", stderr: "", duration_ms: 4, truncated: false });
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
    const toml = fs.readFileSync(path.join(PACK_ROOT, "pack.toml"), "utf8");
    assert.match(toml, /\[pack\]/);
    assert.match(toml, /name\s*=\s*"ring0"/);
    assert.match(toml, /schema\s*=\s*2/);
    assert.match(toml, /version\s*=\s*"0\.2\.0"/);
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
    assert.equal(city.sandbox.idle_hibernate_secs, 900);
    assert.equal(city.sandbox.hard_ttl_secs, 0);
    assert.equal(city.alwaysOn, false);
    assert.equal(city.defaultProvider, "claude");
    assert.deepEqual(city.rigs, ["https://github.com/acme/api", "https://github.com/acme/web"]);
    assert.equal(city.dashboardUrl, `${city.sandbox.preview_base_url}/8372/`);
    assert.equal(
      city.extmsgInboundUrl,
      `${city.sandbox.preview_base_url}/8372/v0/city/acme-city/extmsg/inbound`,
    );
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
        env: { GC_AGENT: "coder-1" },
      }),
    });
    assert.equal(started.code, 0, `start failed: ${started.stderr}`);
    const runtimeCreateReq = mock.requests.find(
      (r) => r.method === "POST" && r.pathname === "/api/v1/sandboxes" && r.body.name === "gc-city--coder-1",
    );
    assert.ok(runtimeCreateReq, "expected runtime start to POST /api/v1/sandboxes");
    assert.equal("region" in runtimeCreateReq.body, false);

    const started2 = await runProvider(["start", "other--reviewer-1"], {
      env: baseEnv,
      stdin: JSON.stringify({ command: "codex" }),
    });
    assert.equal(started2.code, 0, `start2 failed: ${started2.stderr}`);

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
    assert.equal(
      (await runProvider(["get-meta", "city--coder-1", "bead.active"], { env: baseEnv })).stdout,
      "",
    );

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

    const listAll = await runProvider(["list-running"], { env: baseEnv });
    assert.deepEqual(listAll.stdout.trim().split("\n").sort(), [
      "city--coder-1",
      "other--reviewer-1",
    ]);

    const listFiltered = await runProvider(["list-running", "city--"], { env: baseEnv });
    assert.equal(listFiltered.stdout.trim(), "city--coder-1");

    const activity = await runProvider(["get-last-activity", "city--coder-1"], { env: baseEnv });
    assert.match(activity.stdout.trim(), /^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}Z$/);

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
  });
});
