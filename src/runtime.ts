/**
 * Gas City Exec Session Provider (protocol = 0) backed by ring0.run microVMs.
 *
 * Calling convention (gastownhall/gascity exec-session-provider):
 *   gc-runtime-ring0 <operation> <session-name> [args...]
 *   gc-runtime-ring0 list-running [prefix]
 */

import {
  Ring0Client,
  Ring0Error,
  type ExecResponse,
  type Sandbox,
  type SandboxSize,
} from "./vendor-ring0-sdk.js";

const META_DIR = "/run/ring0/gc-meta";
const TMUX_SESSION = "main";
const DEFAULT_RUNTIME_API_URL = "https://api.ring0.run";

interface RuntimeConfig {
  apiUrl: string;
  apiKey: string;
  size: SandboxSize;
  idleHibernateSecs: number;
  stopMode: "destroy" | "hibernate";
  prefix: string;
}

interface StartConfigInput {
  command?: unknown;
  work_dir?: unknown;
  workDir?: unknown;
  env?: unknown;
}

function parseNonNegativeInt(raw: string | undefined, fallback: number): number {
  if (raw === undefined || raw.trim() === "") {
    return fallback;
  }
  const n = Number.parseInt(raw.trim(), 10);
  if (!Number.isFinite(n) || n < 0) {
    return fallback;
  }
  return n;
}

function loadConfig(env: NodeJS.ProcessEnv = process.env): RuntimeConfig {
  const rawSize = String(env.RING0_GC_SIZE || "small").trim() || "small";
  const validSizes: SandboxSize[] = ["micro", "small", "default", "large", "xlarge"];
  const size: SandboxSize = validSizes.includes(rawSize as SandboxSize)
    ? (rawSize as SandboxSize)
    : "small";
  return {
    apiUrl: String(env.RING0_API_URL || DEFAULT_RUNTIME_API_URL).trim() || DEFAULT_RUNTIME_API_URL,
    apiKey: String(env.RING0_API_KEY || ""),
    size,
    idleHibernateSecs: parseNonNegativeInt(env.RING0_GC_IDLE_HIBERNATE_SECS, 900),
    stopMode:
      String(env.RING0_GC_STOP_MODE || "destroy").trim().toLowerCase() === "hibernate"
        ? "hibernate"
        : "destroy",
    prefix: env.RING0_GC_PREFIX !== undefined ? String(env.RING0_GC_PREFIX) : "gc-",
  };
}

function sanitizeSessionName(name: string, prefix: string): string {
  const maxLen = Math.max(1, 63 - prefix.length);
  const clean = String(name ?? "")
    .trim()
    .toLowerCase()
    .replace(/[^a-z0-9-]+/g, "-")
    .replace(/^-+|-+$/g, "")
    .slice(0, maxLen);
  return clean || "session";
}

function vmNameForSession(sessionName: string, prefix: string): string {
  return `${prefix}${sanitizeSessionName(sessionName, prefix)}`;
}

function sanitizeMetaKey(key: string): string {
  const clean = String(key ?? "")
    .trim()
    .replace(/[^a-zA-Z0-9._-]+/g, "_")
    .replace(/^\.+/, "");
  if (!clean || clean === "." || clean === "..") {
    throw new Error(`invalid metadata key: ${key}`);
  }
  return clean.slice(0, 128);
}

function metaPathForKey(key: string): string {
  return `${META_DIR}/${sanitizeMetaKey(key)}`;
}

function shellQuote(value: string): string {
  return `'${String(value).replace(/'/g, `'\\''`)}'`;
}

async function readStdin(): Promise<string> {
  if (process.stdin.isTTY) {
    return "";
  }
  const chunks: Buffer[] = [];
  for await (const chunk of process.stdin) {
    chunks.push(typeof chunk === "string" ? Buffer.from(chunk, "utf8") : (chunk as Buffer));
  }
  return Buffer.concat(chunks).toString("utf8");
}

function requireSessionName(op: string, sessionName: string | undefined): string {
  if (!sessionName || !sessionName.trim()) {
    throw new Error(`operation "${op}" requires <session-name>`);
  }
  return sessionName.trim();
}

async function listSandboxesSafe(client: Ring0Client): Promise<Sandbox[]> {
  const data: unknown = await client.listSandboxes();
  if (Array.isArray(data)) {
    return data as Sandbox[];
  }
  if (data && typeof data === "object" && Array.isArray((data as { sandboxes?: unknown }).sandboxes)) {
    return (data as { sandboxes: Sandbox[] }).sandboxes;
  }
  return [];
}

async function findSandboxBySession(
  client: Ring0Client,
  config: RuntimeConfig,
  sessionName: string,
): Promise<Sandbox | null> {
  const targetName = vmNameForSession(sessionName, config.prefix);
  const sandboxes = await listSandboxesSafe(client);
  const matches = sandboxes.filter((s) => s && s.name === targetName);
  if (matches.length === 0) {
    return null;
  }
  const running = matches.find((s) => s.state === "running");
  if (running) {
    return running;
  }
  const hibernated = matches.find((s) => s.state === "hibernated");
  return hibernated ?? matches[0];
}

async function destroySandboxQuiet(client: Ring0Client, sandboxId: string): Promise<void> {
  try {
    await client.destroySandbox(sandboxId);
  } catch (err: unknown) {
    if (!(err instanceof Ring0Error && err.status === 404)) {
      throw err;
    }
  }
}

async function execInSandbox(
  client: Ring0Client,
  sandboxId: string,
  cmd: string,
  extra: { cwd?: string; env?: Record<string, string>; timeout_secs?: number } = {},
): Promise<ExecResponse> {
  return client.exec(sandboxId, {
    cmd,
    cwd: extra.cwd,
    env: extra.env && Object.keys(extra.env).length > 0 ? extra.env : undefined,
    timeout_secs: extra.timeout_secs,
  });
}

async function opStart(
  client: Ring0Client,
  config: RuntimeConfig,
  sessionName: string | undefined,
): Promise<number> {
  const name = requireSessionName("start", sessionName);
  const stdinRaw = (await readStdin()).trim();

  let cfg: StartConfigInput = {};
  if (stdinRaw) {
    let parsed: unknown;
    try {
      parsed = JSON.parse(stdinRaw);
    } catch (err: unknown) {
      const msg = err instanceof Error ? err.message : String(err);
      throw new Error(`invalid JSON config on stdin: ${msg}`);
    }
    if (!parsed || typeof parsed !== "object" || Array.isArray(parsed)) {
      throw new Error("stdin config must be a JSON object");
    }
    cfg = parsed as StartConfigInput;
  }

  const command =
    typeof cfg.command === "string" && cfg.command.trim() ? cfg.command.trim() : "bash";
  const workDir =
    typeof cfg.work_dir === "string" && cfg.work_dir.trim()
      ? cfg.work_dir.trim()
      : typeof cfg.workDir === "string" && cfg.workDir.trim()
        ? cfg.workDir.trim()
        : undefined;
  const env =
    cfg.env && typeof cfg.env === "object" && !Array.isArray(cfg.env)
      ? (cfg.env as Record<string, string>)
      : undefined;

  const vmName = vmNameForSession(name, config.prefix);
  let createdSandboxId: string | null = null;
  let signalReceived = false;
  let rollbackPromise: Promise<void> | null = null;

  const triggerRollback = (exitCode: number) => {
    signalReceived = true;
    if (rollbackPromise) {
      return;
    }
    rollbackPromise = (async () => {
      if (createdSandboxId) {
        try {
          await destroySandboxQuiet(client, createdSandboxId);
        } catch {
          // best-effort rollback during shutdown signal
        }
      }
      process.exit(exitCode);
    })();
  };

  const onSigterm = () => triggerRollback(143);
  const onSigint = () => triggerRollback(130);
  process.on("SIGTERM", onSigterm);
  process.on("SIGINT", onSigint);

  try {
    let sandbox = await findSandboxBySession(client, config, name);
    if (sandbox && sandbox.state === "hibernated") {
      const woken = await client.wakeSandbox(sandbox.id, { reason: "clean_hibernate" });
      sandbox = woken?.sandbox ?? sandbox;
    } else if (sandbox && sandbox.state !== "running") {
      await destroySandboxQuiet(client, sandbox.id);
      sandbox = null;
    }

    if (!sandbox) {
      const created = await client.createSandbox({
        name: vmName,
        size: config.size,
        nested_kvm: false,
        idle_hibernate_secs: config.idleHibernateSecs,
        env_vars: env && Object.keys(env).length > 0 ? env : undefined,
      });
      createdSandboxId = created.id;
      sandbox = created;

      if (signalReceived) {
        await destroySandboxQuiet(client, createdSandboxId);
        return 143;
      }
    }

    const startTmuxCmd = workDir
      ? `mkdir -p ${shellQuote(workDir)} && (tmux has-session -t ${TMUX_SESSION} 2>/dev/null || tmux new-session -d -s ${TMUX_SESSION} -c ${shellQuote(workDir)} ${shellQuote(command)})`
      : `tmux has-session -t ${TMUX_SESSION} 2>/dev/null || tmux new-session -d -s ${TMUX_SESSION} ${shellQuote(command)}`;

    const execRes = await execInSandbox(client, sandbox.id, startTmuxCmd, {
      cwd: workDir,
      env,
    });

    if (signalReceived) {
      if (createdSandboxId) {
        await destroySandboxQuiet(client, createdSandboxId);
      }
      return 143;
    }

    if (typeof execRes?.exit_code === "number" && execRes.exit_code !== 0) {
      const detail = (execRes.stderr || execRes.stdout || "").trim();
      throw new Error(
        `failed to start tmux session "${TMUX_SESSION}" (exit ${execRes.exit_code})${detail ? `: ${detail}` : ""}`,
      );
    }

    return 0;
  } catch (err) {
    if (createdSandboxId) {
      try {
        await destroySandboxQuiet(client, createdSandboxId);
      } catch {
        // best-effort rollback on startup failure
      }
    }
    throw err;
  } finally {
    process.off("SIGTERM", onSigterm);
    process.off("SIGINT", onSigint);
  }
}

async function opStop(
  client: Ring0Client,
  config: RuntimeConfig,
  sessionName: string | undefined,
): Promise<number> {
  const name = requireSessionName("stop", sessionName);
  const sandbox = await findSandboxBySession(client, config, name);
  if (!sandbox) {
    return 0;
  }

  if (config.stopMode === "hibernate") {
    if (sandbox.state !== "hibernated") {
      try {
        await client.hibernateSandbox(sandbox.id);
      } catch (err: unknown) {
        if (!(err instanceof Ring0Error && err.status === 404)) {
          throw err;
        }
      }
    }
  } else {
    await destroySandboxQuiet(client, sandbox.id);
  }
  return 0;
}

async function opIsRunning(
  client: Ring0Client,
  config: RuntimeConfig,
  sessionName: string | undefined,
): Promise<number> {
  const name = requireSessionName("is-running", sessionName);
  const sandbox = await findSandboxBySession(client, config, name);
  if (!sandbox || sandbox.state !== "running") {
    process.stdout.write("false\n");
    return 0;
  }
  try {
    const res = await execInSandbox(client, sandbox.id, `tmux has-session -t ${TMUX_SESSION}`);
    process.stdout.write(res && res.exit_code === 0 ? "true\n" : "false\n");
  } catch (err: unknown) {
    if (err instanceof Ring0Error && err.status === 404) {
      process.stdout.write("false\n");
      return 0;
    }
    throw err;
  }
  return 0;
}

async function opProcessAlive(
  client: Ring0Client,
  config: RuntimeConfig,
  sessionName: string | undefined,
): Promise<number> {
  const name = requireSessionName("process-alive", sessionName);
  const stdinText = await readStdin();
  const procNames = stdinText
    .split(/\r?\n/)
    .map((line) => line.trim())
    .filter(Boolean);

  if (procNames.length === 0) {
    process.stdout.write("false\n");
    return 0;
  }

  const sandbox = await findSandboxBySession(client, config, name);
  if (!sandbox || sandbox.state !== "running") {
    process.stdout.write("false\n");
    return 0;
  }

  const checks = procNames
    .map((proc) => `pgrep -x -- ${shellQuote(proc)} >/dev/null 2>&1`)
    .join(" || ");

  try {
    const res = await execInSandbox(client, sandbox.id, checks);
    process.stdout.write(res && res.exit_code === 0 ? "true\n" : "false\n");
  } catch (err: unknown) {
    if (err instanceof Ring0Error && err.status === 404) {
      process.stdout.write("false\n");
      return 0;
    }
    throw err;
  }
  return 0;
}

async function opPeek(
  client: Ring0Client,
  config: RuntimeConfig,
  sessionName: string | undefined,
  linesArg: string | undefined,
): Promise<number> {
  const name = requireSessionName("peek", sessionName);
  let lines = 100;
  if (linesArg !== undefined && linesArg.trim() !== "") {
    const parsed = Number.parseInt(linesArg.trim(), 10);
    if (Number.isFinite(parsed) && parsed > 0) {
      lines = parsed;
    }
  }

  const sandbox = await findSandboxBySession(client, config, name);
  if (!sandbox || sandbox.state !== "running") {
    return 0;
  }

  const res = await execInSandbox(
    client,
    sandbox.id,
    `tmux capture-pane -t ${TMUX_SESSION} -p -S -${lines}`,
  );
  if (res && typeof res.stdout === "string" && res.stdout.length > 0) {
    process.stdout.write(res.stdout);
  }
  return 0;
}

async function opNudge(
  client: Ring0Client,
  config: RuntimeConfig,
  sessionName: string | undefined,
): Promise<number> {
  const name = requireSessionName("nudge", sessionName);
  const rawMessage = await readStdin();
  const sandbox = await findSandboxBySession(client, config, name);
  if (!sandbox) {
    throw new Error(`session not found: ${name}`);
  }

  const message = rawMessage.replace(/\r?\n$/, "");
  const cmd =
    message.length > 0
      ? `tmux send-keys -t ${TMUX_SESSION} -l -- ${shellQuote(message)} && tmux send-keys -t ${TMUX_SESSION} Enter`
      : `tmux send-keys -t ${TMUX_SESSION} Enter`;

  const res = await execInSandbox(client, sandbox.id, cmd);
  if (typeof res?.exit_code === "number" && res.exit_code !== 0) {
    if (res.stderr) {
      process.stderr.write(res.stderr);
    }
    return res.exit_code;
  }
  return 0;
}

async function opSendKeys(
  client: Ring0Client,
  config: RuntimeConfig,
  sessionName: string | undefined,
  keys: string[],
): Promise<number> {
  const name = requireSessionName("send-keys", sessionName);
  const sandbox = await findSandboxBySession(client, config, name);
  if (!sandbox) {
    throw new Error(`session not found: ${name}`);
  }
  if (!keys || keys.length === 0) {
    return 0;
  }

  const cmd = `tmux send-keys -t ${TMUX_SESSION} ${keys.map(shellQuote).join(" ")}`;
  const res = await execInSandbox(client, sandbox.id, cmd);
  if (typeof res?.exit_code === "number" && res.exit_code !== 0) {
    if (res.stderr) {
      process.stderr.write(res.stderr);
    }
    return res.exit_code;
  }
  return 0;
}

async function opInterrupt(
  client: Ring0Client,
  config: RuntimeConfig,
  sessionName: string | undefined,
): Promise<number> {
  const name = requireSessionName("interrupt", sessionName);
  const sandbox = await findSandboxBySession(client, config, name);
  if (!sandbox) {
    throw new Error(`session not found: ${name}`);
  }

  const res = await execInSandbox(client, sandbox.id, `tmux send-keys -t ${TMUX_SESSION} C-c`);
  if (typeof res?.exit_code === "number" && res.exit_code !== 0) {
    if (res.stderr) {
      process.stderr.write(res.stderr);
    }
    return res.exit_code;
  }
  return 0;
}

async function opClearScrollback(
  client: Ring0Client,
  config: RuntimeConfig,
  sessionName: string | undefined,
): Promise<number> {
  const name = requireSessionName("clear-scrollback", sessionName);
  const sandbox = await findSandboxBySession(client, config, name);
  if (!sandbox) {
    throw new Error(`session not found: ${name}`);
  }

  const res = await execInSandbox(
    client,
    sandbox.id,
    `tmux clear-history -t ${TMUX_SESSION}`,
  );
  if (typeof res?.exit_code === "number" && res.exit_code !== 0) {
    if (res.stderr) {
      process.stderr.write(res.stderr);
    }
    return res.exit_code;
  }
  return 0;
}

async function opExec(
  client: Ring0Client,
  config: RuntimeConfig,
  sessionName: string | undefined,
): Promise<number> {
  const name = requireSessionName("exec", sessionName);
  const commandStr = await readStdin();
  const sandbox = await findSandboxBySession(client, config, name);
  if (!sandbox) {
    throw new Error(`session not found: ${name}`);
  }

  const res = await execInSandbox(client, sandbox.id, commandStr);
  const combined = `${res?.stdout ?? ""}${res?.stderr ?? ""}`;
  if (combined.length > 0) {
    process.stdout.write(combined);
  }
  return typeof res?.exit_code === "number" ? res.exit_code : 0;
}

async function opSetMeta(
  client: Ring0Client,
  config: RuntimeConfig,
  sessionName: string | undefined,
  key: string | undefined,
): Promise<number> {
  const name = requireSessionName("set-meta", sessionName);
  if (!key) {
    throw new Error('operation "set-meta" requires <key>');
  }
  const value = await readStdin();
  const sandbox = await findSandboxBySession(client, config, name);
  if (!sandbox) {
    throw new Error(`session not found: ${name}`);
  }

  const filePath = metaPathForKey(key);
  await client.writeFile(sandbox.id, filePath, value, { mode: 0o644 });
  return 0;
}

async function opGetMeta(
  client: Ring0Client,
  config: RuntimeConfig,
  sessionName: string | undefined,
  key: string | undefined,
): Promise<number> {
  const name = requireSessionName("get-meta", sessionName);
  if (!key) {
    throw new Error('operation "get-meta" requires <key>');
  }
  const sandbox = await findSandboxBySession(client, config, name);
  if (!sandbox) {
    return 0;
  }

  const filePath = metaPathForKey(key);
  try {
    const file = await client.readFile(sandbox.id, filePath);
    if (file && typeof file.content_utf8 === "string") {
      process.stdout.write(file.content_utf8);
    } else if (file && typeof file.content_base64 === "string") {
      process.stdout.write(Buffer.from(file.content_base64, "base64").toString("utf8"));
    }
  } catch (err: unknown) {
    if (err instanceof Ring0Error && err.status === 404) {
      return 0;
    }
    throw err;
  }
  return 0;
}

async function opRemoveMeta(
  client: Ring0Client,
  config: RuntimeConfig,
  sessionName: string | undefined,
  key: string | undefined,
): Promise<number> {
  const name = requireSessionName("remove-meta", sessionName);
  if (!key) {
    throw new Error('operation "remove-meta" requires <key>');
  }
  const sandbox = await findSandboxBySession(client, config, name);
  if (!sandbox) {
    return 0;
  }

  const filePath = metaPathForKey(key);
  await execInSandbox(client, sandbox.id, `rm -f ${shellQuote(filePath)}`);
  return 0;
}

async function opListRunning(
  client: Ring0Client,
  config: RuntimeConfig,
  filterPrefix: string | undefined,
): Promise<number> {
  const sandboxes = await listSandboxesSafe(client);
  const filter = typeof filterPrefix === "string" ? filterPrefix : "";
  const names: string[] = [];

  for (const sbx of sandboxes) {
    if (!sbx || sbx.state !== "running" || typeof sbx.name !== "string") {
      continue;
    }
    if (!sbx.name.startsWith(config.prefix)) {
      continue;
    }
    const sessionName = sbx.name.slice(config.prefix.length);
    if (!sessionName) {
      continue;
    }
    if (filter && !sessionName.startsWith(filter)) {
      continue;
    }
    names.push(sessionName);
  }

  if (names.length > 0) {
    process.stdout.write(`${names.join("\n")}\n`);
  }
  return 0;
}

async function opGetLastActivity(
  client: Ring0Client,
  config: RuntimeConfig,
  sessionName: string | undefined,
): Promise<number> {
  const name = requireSessionName("get-last-activity", sessionName);
  const sandbox = await findSandboxBySession(client, config, name);
  if (
    sandbox &&
    typeof sandbox.last_state_change_unix === "number" &&
    Number.isFinite(sandbox.last_state_change_unix) &&
    sandbox.last_state_change_unix > 0
  ) {
    const iso = new Date(sandbox.last_state_change_unix * 1000)
      .toISOString()
      .replace(/\.000Z$/, "Z");
    process.stdout.write(`${iso}\n`);
  }
  return 0;
}

async function opIsAttached(sessionName: string | undefined): Promise<number> {
  requireSessionName("is-attached", sessionName);
  process.stdout.write("false\n");
  return 0;
}

/**
 * Execute a Gas City Exec Session Provider command (`protocol = 0`) and return its exit code.
 */
export async function runGasCityRuntime(
  argv: string[] = process.argv.slice(2),
  env: NodeJS.ProcessEnv = process.env,
): Promise<number> {
  const [op, arg1, ...rest] = argv;
  if (!op) {
    return 2;
  }

  const config = loadConfig(env);
  const client = new Ring0Client({
    apiUrl: config.apiUrl,
    apiKey: config.apiKey,
  });

  switch (op) {
    case "start":
      return opStart(client, config, arg1);
    case "stop":
      return opStop(client, config, arg1);
    case "is-running":
      return opIsRunning(client, config, arg1);
    case "process-alive":
      return opProcessAlive(client, config, arg1);
    case "peek":
      return opPeek(client, config, arg1, rest[0]);
    case "nudge":
      return opNudge(client, config, arg1);
    case "send-keys":
      return opSendKeys(client, config, arg1, rest);
    case "interrupt":
      return opInterrupt(client, config, arg1);
    case "clear-scrollback":
      return opClearScrollback(client, config, arg1);
    case "exec":
      return opExec(client, config, arg1);
    case "set-meta":
      return opSetMeta(client, config, arg1, rest[0]);
    case "get-meta":
      return opGetMeta(client, config, arg1, rest[0]);
    case "remove-meta":
      return opRemoveMeta(client, config, arg1, rest[0]);
    case "list-running":
      return opListRunning(client, config, arg1);
    case "get-last-activity":
      return opGetLastActivity(client, config, arg1);
    case "is-attached":
      return opIsAttached(arg1);
    default:
      // Per Gas City Exec Session Provider spec, unknown operations (including `protocol`
      // for version-0 floor probing) must exit with status 2.
      return 2;
  }
}
