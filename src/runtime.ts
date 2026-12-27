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
} from "@ring0/sdk";

const META_DIR = "/run/ring0/gc-meta";
/** Start-config env keys that identify a session incarnation to Gas City. */
const IDENTITY_META_KEYS = [
  "GC_SESSION_ID",
  "GC_INSTANCE_TOKEN",
  "GC_RUNTIME_EPOCH",
  "GC_CONTINUATION_EPOCH",
  "GT_PROCESS_NAMES",
] as const;
const TMUX_SESSION = "main";
const DEFAULT_RUNTIME_API_URL = "https://api.ring0.run";

interface RuntimeConfig {
  apiUrl: string;
  apiKey: string;
  size: SandboxSize;
  idleHibernateSecs: number;
  hardTtlSecs: number;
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
    idleHibernateSecs: parseNonNegativeInt(env.RING0_GC_IDLE_HIBERNATE_SECS, 0),
    // 0 disables the hard TTL. Left unset, the API stops (not hibernates) a sandbox that has
    // run for 24 h without hibernating, which kills a long-lived session.
    hardTtlSecs: parseNonNegativeInt(env.RING0_GC_HARD_TTL_SECS, 0),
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

/**
 * The session's sandbox when it is running, else null. Driving ops are best-effort under
 * the Exec Session Provider contract: a session that does not exist or is stopped
 * (hibernated) answers exit 0 and is not woken.
 */
async function findRunningSandbox(
  client: Ring0Client,
  config: RuntimeConfig,
  sessionName: string,
): Promise<Sandbox | null> {
  const sandbox = await findSandboxBySession(client, config, sessionName);
  return sandbox && sandbox.state === "running" ? sandbox : null;
}

/**
 * True when the API says the sandbox is gone (404) or not running (409). The sandbox
 * listing can trail a transition, for example a hibernation that just finished, so an
 * exec into a sandbox listed as running can still answer 409.
 */
function isGoneOrNotRunning(err: unknown): boolean {
  return err instanceof Ring0Error && (err.status === 404 || err.status === 409);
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
  // Gas City sends some keys empty on purpose (GC_CONTROLLER_TOKEN among them): an empty
  // value means the variable must be unset, so it is dropped rather than set to "".
  const env =
    cfg.env && typeof cfg.env === "object" && !Array.isArray(cfg.env)
      ? Object.fromEntries(
          Object.entries(cfg.env as Record<string, unknown>)
            .filter(([, value]) => value !== undefined && value !== null && String(value) !== "")
            .map(([key, value]) => [key, String(value)]),
        )
      : undefined;

  const vmName = vmNameForSession(name, config.prefix);
  let createdSandboxId: string | null = null;
  let createInFlight: Promise<Sandbox> | null = null;
  let signalReceived = false;
  let rollbackPromise: Promise<void> | null = null;

  const triggerRollback = (exitCode: number) => {
    signalReceived = true;
    if (rollbackPromise) {
      return;
    }
    rollbackPromise = (async () => {
      // A create request still in flight completes server-side even if this process exits,
      // so wait for it (inside Gas City's 2 s grace before SIGKILL) and destroy its result.
      if (!createdSandboxId && createInFlight) {
        try {
          createdSandboxId = (await createInFlight).id;
        } catch {
          // the create failed: nothing to roll back
        }
      }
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
      // Resume: a tmux session that survived hibernation in RAM is kept as is.
      const woken = await client.wakeSandbox(sandbox.id, { reason: "clean_hibernate" });
      sandbox = woken?.sandbox ?? sandbox;
    } else if (sandbox && sandbox.state === "running") {
      // A live session must not be launched twice (RPP-LIFECYCLE-002). Gas City reads
      // "already running" on stderr as the name being taken and leaves the box alone.
      const probe = await execInSandbox(client, sandbox.id, `tmux has-session -t ${TMUX_SESSION}`);
      if (probe.exit_code === 0) {
        throw new Error(`session "${name}" already running in sandbox ${sandbox.id}`);
      }
    } else if (sandbox) {
      await destroySandboxQuiet(client, sandbox.id);
      sandbox = null;
    }

    if (!sandbox) {
      createInFlight = client.createSandbox({
        name: vmName,
        size: config.size,
        nested_kvm: false,
        idle_hibernate_secs: config.idleHibernateSecs,
        hard_ttl_secs: config.hardTtlSecs,
        env_vars: env && Object.keys(env).length > 0 ? env : undefined,
      });
      const created = await createInFlight;
      createdSandboxId = created.id;
      sandbox = created;

      if (signalReceived) {
        await destroySandboxQuiet(client, createdSandboxId);
        return 143;
      }
    }

    // Seed the session identity into the metadata store together with the launch, so
    // get-meta answers it from the moment is-running does. Gas City reads an empty answer
    // as a box that belongs to another session. A tmux session that survived hibernation
    // keeps the identity it was launched with.
    const seedIdentity = IDENTITY_META_KEYS.filter((key) => env?.[key])
      .map((key) => `printf '%s' ${shellQuote(env![key])} > ${shellQuote(metaPathForKey(key))} && `)
      .join("");
    const launch = `{ mkdir -p ${META_DIR} && ${seedIdentity}tmux new-session -d -s ${TMUX_SESSION}${workDir ? ` -c ${shellQuote(workDir)}` : ""} ${shellQuote(command)}; }`;
    const startTmuxCmd = `${workDir ? `mkdir -p ${shellQuote(workDir)} && ` : ""}(tmux has-session -t ${TMUX_SESSION} 2>/dev/null || ${launch})`;

    // No exec `cwd`: work_dir is an orchestrator-host path that does not exist in a
    // fresh microVM until the command's own `mkdir -p` creates it, and the API
    // rejects an exec whose cwd is missing.
    const execRes = await execInSandbox(client, sandbox.id, startTmuxCmd, { env });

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
  if (config.stopMode === "destroy") {
    // Every sandbox with the session's name: the API accepts duplicate names, so two
    // concurrent starts of one session leave two sandboxes, and stopping only one would
    // keep the session running (is-running true) and billing.
    const vmName = vmNameForSession(name, config.prefix);
    const matches = (await listSandboxesSafe(client)).filter((s) => s && s.name === vmName);
    await Promise.all(matches.map((s) => destroySandboxQuiet(client, s.id)));
    return 0;
  }

  const sandbox = await findSandboxBySession(client, config, name);
  if (!sandbox) {
    return 0;
  }

  if (sandbox.state === "running") {
    try {
      await client.hibernateSandbox(sandbox.id);
    } catch (err: unknown) {
      if (err instanceof Ring0Error && err.status === 404) {
        return 0;
      }
      // The listing can trail a transition: a hibernation that already finished (one an
      // earlier, canceled stop started) answers 409. Stop must stay idempotent.
      if (err instanceof Ring0Error && err.status === 409) {
        const latest = await client.getSandbox(sandbox.id);
        if (latest.state === "hibernated") {
          return 0;
        }
      }
      throw err;
    }
  } else if (sandbox.state !== "hibernated") {
    // A sandbox that is neither running nor hibernated (stopped by the platform, errored,
    // still creating) cannot be woken, and start would replace it.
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
    if (isGoneOrNotRunning(err)) {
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

  // Gas City's contract: no process names to look for reads as alive (RPP-PROCESS-001).
  if (procNames.length === 0) {
    process.stdout.write("true\n");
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
    if (isGoneOrNotRunning(err)) {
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

/**
 * Escape a trailing semicolon for tmux command-argument parsing.
 * Tmux splits commands on an argument ending in an unescaped ';', and strips a single
 * preceding backslash when an argument ends in '\\;'. Inserting one '\\' before any
 * trailing ';' therefore preserves both 'foo;' and 'foo\\;' verbatim.
 */
export function escapeTmuxArg(arg: string): string {
  return arg.endsWith(";") ? `${arg.slice(0, -1)}\\;` : arg;
}

async function opNudge(
  client: Ring0Client,
  config: RuntimeConfig,
  sessionName: string | undefined,
): Promise<number> {
  const name = requireSessionName("nudge", sessionName);
  const rawMessage = await readStdin();
  const sandbox = await findRunningSandbox(client, config, name);
  if (!sandbox) {
    return 0;
  }

  const message = rawMessage.replace(/\r?\n$/, "");
  const cmd =
    message.length > 0
      ? `tmux send-keys -t ${TMUX_SESSION} -l -- ${shellQuote(escapeTmuxArg(message))} && tmux send-keys -t ${TMUX_SESSION} Enter`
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
  const sandbox = await findRunningSandbox(client, config, name);
  if (!sandbox) {
    return 0;
  }
  if (!keys || keys.length === 0) {
    return 0;
  }

  const cmd = `tmux send-keys -t ${TMUX_SESSION} -- ${keys.map((k) => shellQuote(escapeTmuxArg(k))).join(" ")}`;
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
  const sandbox = await findRunningSandbox(client, config, name);
  if (!sandbox) {
    return 0;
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
  const sandbox = await findRunningSandbox(client, config, name);
  if (!sandbox) {
    return 0;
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
  // Gas City requires empty output and exit 0 for an unset key and for a session that does
  // not exist; a stopped (hibernated) session is not woken just to read metadata.
  const sandbox = await findRunningSandbox(client, config, name);
  if (!sandbox) {
    return 0;
  }

  // Read through exec rather than the files API: the API answers a missing file with a
  // bare 502 instead of a 404, which would turn every unset key into a failure.
  const filePath = shellQuote(metaPathForKey(key));
  const res = await execInSandbox(
    client,
    sandbox.id,
    `if [ -f ${filePath} ]; then base64 -w 0 ${filePath}; fi`,
  );
  if (res.exit_code !== 0) {
    const detail = (res.stderr || res.stdout || "").trim();
    throw new Error(`reading metadata key "${key}" failed (exit ${res.exit_code})${detail ? `: ${detail}` : ""}`);
  }
  process.stdout.write(Buffer.from(res.stdout.trim(), "base64"));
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
  // Gas City's idle timeout compares this time against the agent's idle_timeout whether
  // or not report-activity is declared, so it must be the agent's last output: the newest
  // tmux #{window_activity} of session main. The sandbox's last state change (its create
  // or wake time) would make a busy agent read idle. Anything unreadable is empty, which
  // Gas City reads as "activity unsupported".
  const sandbox = await findRunningSandbox(client, config, name);
  if (!sandbox) {
    return 0;
  }
  const res = await execInSandbox(
    client,
    sandbox.id,
    `tmux list-windows -t ${TMUX_SESSION} -F '#{window_activity}'`,
  );
  if (res.exit_code !== 0) {
    return 0;
  }
  const newest = Math.max(
    0,
    ...res.stdout
      .split("\n")
      .map((line) => Number.parseInt(line.trim(), 10))
      .filter((n) => Number.isFinite(n) && n > 0),
  );
  if (newest > 0) {
    const iso = new Date(newest * 1000).toISOString().replace(/\.000Z$/, "Z");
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
      try {
        return await opStart(client, config, arg1);
      } catch (err: unknown) {
        // Exit 75 (EX_TEMPFAIL) tells Gas City the start is retryable and not specific to
        // this session: the platform is out of capacity (429) or unavailable (503).
        if (err instanceof Ring0Error && (err.status === 429 || err.status === 503)) {
          process.stderr.write(`gc-runtime-ring0: ${err.message}\n`);
          return 75;
        }
        throw err;
      }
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
