/**
 * ring0-gascity-pack: Official ring0.run host helper and Gas City (gastownhall/gascity) pack.
 *
 * Primary workflow (Whole-City Persistent MicroVM):
 *   Provision a single isolated, persistent Ubuntu 24.04 microVM to host an entire Gas City
 *   (gc supervisor on :8372, Dolt bead store, repos/rigs, .md workspace files, tmux, and chat
 *   adapters like Slack or Google Chat) safely isolated from your personal workstation.
 *   Sleeps with zero active compute billing between work, wakes transparently in <500 ms on
 *   inbound webhooks, auto-syncs guest crontab / systemd.timer / ~/.ring0/next-wake timers,
 *   and live-forks the entire running city in ~1.59 s to test formulas or refactors safely.
 *
 * Multi-VM scale-out:
 *   See pack.toml and scripts/gc-runtime-ring0 for Gas City's Exec Session Provider (protocol = 0).
 */

import fs from "node:fs";
import { isIP } from "node:net";
import path from "node:path";
import { fileURLToPath } from "node:url";
import {
  Ring0Client,
  type ExecRequest,
  type ExecResponse,
  type ForkMode,
  type HibernateResponse,
  type NetworkPolicy,
  type Sandbox,
  type SandboxSize,
  type WakeReason,
  type WakeResponse,
} from "@ring0/sdk";
import { runGasCityRuntime } from "./runtime.js";

export { runGasCityRuntime } from "./runtime.js";

export const DEFAULT_GASCITY_SUPERVISOR_PORT = 8372 as const;
export const DEFAULT_IDLE_HIBERNATE_SECS = 0 as const;
export const WAKE_HINT_PATH = "/root/.ring0/next-wake" as const;
export const SUPPORTED_PROVIDERS = Object.freeze(["claude", "codex", "gemini"] as const);

export type GasCityProvider = (typeof SUPPORTED_PROVIDERS)[number];

export interface GasCityRing0HostOptions {
  client?: Ring0Client;
  apiUrl?: string;
  edgeUrl?: string;
  apiKey?: string;
  region?: string;
}

export interface BootCityOptions extends GasCityRing0HostOptions {
  cityName?: string;
  size?: SandboxSize;
  defaultProvider?: GasCityProvider;
  rigs?: string[];
  alwaysOn?: boolean;
  idleHibernateSecs?: number;
  hardTtlSecs?: number;
  fromSnapshot?: string;
  sshAuthorizedKeys?: string[];
  networkPolicy?: NetworkPolicy;
  envVars?: Record<string, string>;
  bootstrapCmd?: string;
  supervisorPort?: number;
}

export interface ForkCityOptions {
  name?: string;
  mode?: ForkMode;
  networkPolicy?: NetworkPolicy;
  cityName?: string;
  slug?: string;
  region?: string;
  size?: SandboxSize;
  defaultProvider?: GasCityProvider;
  rigs?: string[];
  alwaysOn?: boolean;
  supervisorPort?: number;
}

export interface WakeHintResult {
  path: typeof WAKE_HINT_PATH;
  spec: string;
  label: string | null;
  content: string;
  bytes_written: number;
}

export interface CityHibernateOptions {
  archive?: boolean;
  upload_to_r2?: boolean;
}

export interface CityWakeOptions {
  reason?: WakeReason;
}

export interface CityStatus {
  cityName: string;
  slug: string;
  sandbox: Sandbox;
  state: Sandbox["state"];
  supervisorPort: number;
  dashboardUrl: string;
  extmsgInboundUrl: string;
}

export interface CityHandle {
  sandbox: Sandbox;
  cityName: string;
  slug: string;
  region: string;
  size: SandboxSize;
  defaultProvider: GasCityProvider;
  rigs: string[];
  alwaysOn: boolean;
  supervisorPort: number;
  dashboardUrl: string;
  extmsgInboundUrl: string;
  bootstrapExec: ExecResponse | null;
  parentSandboxId: string | null;
  branchName: string | null;
  forkMode: ForkMode | null;
  forkCity(branchName: string, opts?: ForkCityOptions): Promise<CityHandle>;
  setWakeHint(spec: string | number, label?: string): Promise<WakeHintResult>;
  exec(req: ExecRequest): Promise<ExecResponse>;
  exec(cmd: string, extraOpts?: Omit<ExecRequest, "cmd">): Promise<ExecResponse>;
  hibernate(opts?: CityHibernateOptions): Promise<HibernateResponse>;
  wake(opts?: CityWakeOptions): Promise<WakeResponse>;
  status(): Promise<CityStatus>;
  destroy(): Promise<void>;
}

interface CityHandleMeta {
  cityName: string;
  slug: string;
  region: string;
  size: SandboxSize;
  defaultProvider: GasCityProvider;
  rigs: string[];
  alwaysOn: boolean;
  supervisorPort: number;
  bootstrapExec?: ExecResponse | null;
  parentSandboxId?: string | null;
  branchName?: string | null;
  forkMode?: ForkMode | null;
}

function sanitizeSlug(name: string | undefined, fallback = "my-city"): string {
  const clean = String(name ?? "")
    .trim()
    .toLowerCase()
    .replace(/[^a-z0-9-]+/g, "-")
    .replace(/^-+|-+$/g, "")
    .slice(0, 48);
  return clean || fallback;
}

function isLocalOrIpHost(hostname: string): boolean {
  const bare = hostname.trim().toLowerCase().replace(/^\[|\]$/g, "");
  return bare === "localhost" || isIP(bare) !== 0;
}

/**
 * Base URL of one sandbox port on the preview edge, built the way the API builds the URLs
 * it hands out: `https://<sandbox-id>-<port>.<edge host>` on a named edge host, and the
 * `/s/<sandbox-id>/<port>` path form only on a local or IP edge. The sandbox's
 * `preview_base_url` is always in the path form, which the production edge answers with 404.
 */
function previewPortBase(client: Ring0Client, sandboxId: string, port: number): string {
  const edge = client.edgeUrl.trim().replace(/\/+$/, "");
  try {
    const parsed = new URL(edge);
    if (!isLocalOrIpHost(parsed.hostname)) {
      return `${parsed.protocol}//${sandboxId}-${port}.${parsed.host}`;
    }
  } catch {
    // Not a parseable URL: fall through to the path form, as the API does.
  }
  return `${edge}/s/${encodeURIComponent(sandboxId)}/${port}`;
}

function buildCityUrls(
  client: Ring0Client,
  sandbox: Sandbox,
  slug: string,
  supervisorPort: number,
): { dashboardUrl: string; extmsgInboundUrl: string } {
  const portBase = previewPortBase(client, sandbox.id, supervisorPort);
  return {
    dashboardUrl: `${portBase}/`,
    extmsgInboundUrl: `${portBase}/v0/city/${slug}/extmsg/inbound`,
  };
}

function buildWakeHintContent(spec: string | number, label?: string): string {
  const cleanSpec = String(spec ?? "").trim();
  if (!cleanSpec) {
    throw new Error("wake hint spec is required (e.g. '+15m', '+300s', RFC3339, or Unix epoch)");
  }
  if (/[\r\n]/.test(cleanSpec)) {
    throw new Error("wake hint spec must be a single line");
  }
  const cleanLabel = label !== undefined && label !== null ? String(label).trim() : "";
  if (/[\r\n]/.test(cleanLabel)) {
    throw new Error("wake hint label must be a single line");
  }
  return cleanLabel ? `${cleanSpec} ${cleanLabel}\n` : `${cleanSpec}\n`;
}

/**
 * Hosts and manages a persistent whole-city Gas City installation on ring0.run microVMs.
 */
export class GasCityRing0Host {
  readonly client: Ring0Client;
  readonly defaultRegion?: string;

  constructor(options: GasCityRing0HostOptions = {}) {
    this.client =
      options.client ??
      new Ring0Client({
        apiUrl: options.apiUrl,
        edgeUrl: options.edgeUrl,
        apiKey: options.apiKey,
      });
    this.defaultRegion = options.region;
  }

  private _createHandle(sandbox: Sandbox, meta: CityHandleMeta): CityHandle {
    const host = this;
    const {
      cityName,
      slug,
      region,
      size,
      defaultProvider,
      rigs,
      alwaysOn,
      supervisorPort,
      bootstrapExec = null,
      parentSandboxId = null,
      branchName = null,
      forkMode = null,
    } = meta;

    const { dashboardUrl, extmsgInboundUrl } = buildCityUrls(
      host.client,
      sandbox,
      slug,
      supervisorPort,
    );

    async function execImpl(req: ExecRequest): Promise<ExecResponse>;
    async function execImpl(
      cmd: string,
      extraOpts?: Omit<ExecRequest, "cmd">,
    ): Promise<ExecResponse>;
    async function execImpl(
      cmdOrReq: string | ExecRequest,
      extraOpts: Omit<ExecRequest, "cmd"> = {},
    ): Promise<ExecResponse> {
      if (typeof cmdOrReq === "string") {
        return host.client.exec(sandbox.id, cmdOrReq, extraOpts);
      }
      return host.client.exec(sandbox.id, cmdOrReq);
    }

    return {
      sandbox,
      cityName,
      slug,
      region,
      size,
      defaultProvider,
      rigs,
      alwaysOn,
      supervisorPort,
      dashboardUrl,
      extmsgInboundUrl,
      bootstrapExec,
      parentSandboxId,
      branchName,
      forkMode,

      async forkCity(forkBranchName: string, opts: ForkCityOptions = {}): Promise<CityHandle> {
        return host.forkCity(sandbox.id, forkBranchName, {
          cityName,
          slug,
          region,
          size,
          defaultProvider,
          rigs,
          alwaysOn,
          supervisorPort,
          ...opts,
        });
      },

      async setWakeHint(spec: string | number, label?: string): Promise<WakeHintResult> {
        return host.setWakeHint(sandbox.id, spec, label);
      },

      exec: execImpl,

      async hibernate(opts: CityHibernateOptions = {}): Promise<HibernateResponse> {
        return host.client.hibernateSandbox(sandbox.id, {
          archive: opts.archive,
          upload_to_r2: opts.upload_to_r2,
        });
      },

      async wake(opts: CityWakeOptions = {}): Promise<WakeResponse> {
        return host.client.wakeSandbox(sandbox.id, {
          reason: opts.reason,
        });
      },

      async status(): Promise<CityStatus> {
        const latest = await host.client.getSandbox(sandbox.id);
        const latestUrls = buildCityUrls(host.client, latest, slug, supervisorPort);
        return {
          cityName,
          slug,
          sandbox: latest,
          state: latest.state,
          supervisorPort,
          dashboardUrl: latestUrls.dashboardUrl,
          extmsgInboundUrl: latestUrls.extmsgInboundUrl,
        };
      },

      async destroy(): Promise<void> {
        await host.client.destroySandbox(sandbox.id);
      },
    };
  }

  /**
   * Provision a single isolated, persistent Ubuntu 24.04 microVM to host an entire Gas City
   * (gc supervisor on :8372, Dolt bead store, repos/rigs, .md workspace files, tmux, and chat
   * adapters such as Slack or Google Chat).
   */
  async bootCity(options: BootCityOptions = {}): Promise<CityHandle> {
    const cityName = options.cityName ?? "my-city";
    const slug = sanitizeSlug(cityName, "my-city");
    const size: SandboxSize = options.size ?? "default";
    const region = options.region ?? this.defaultRegion;
    const defaultProvider: GasCityProvider = options.defaultProvider ?? "claude";
    if (!SUPPORTED_PROVIDERS.includes(defaultProvider)) {
      throw new Error(
        `unsupported defaultProvider "${defaultProvider}" (expected one of: ${SUPPORTED_PROVIDERS.join(", ")})`,
      );
    }

    const rigs = Array.isArray(options.rigs) ? [...options.rigs] : [];
    const idleHibernateSecs = options.alwaysOn
      ? 0
      : (options.idleHibernateSecs ?? DEFAULT_IDLE_HIBERNATE_SECS);
    const alwaysOn = options.alwaysOn ?? idleHibernateSecs === 0;
    const hardTtlSecs = options.hardTtlSecs ?? 0;
    const supervisorPort = options.supervisorPort ?? DEFAULT_GASCITY_SUPERVISOR_PORT;

    if (!Number.isInteger(supervisorPort) || supervisorPort < 1 || supervisorPort > 65535) {
      throw new Error(`invalid supervisorPort: ${supervisorPort}`);
    }

    const envVars: Record<string, string> = {
      GC_CITY: slug,
      GC_CITY_NAME: cityName,
      GC_DEFAULT_PROVIDER: defaultProvider,
      GC_SUPERVISOR_PORT: String(supervisorPort),
      ...(rigs.length > 0 ? { GC_RIGS: rigs.join(",") } : {}),
      ...(options.envVars ?? {}),
    };

    const sandbox = await this.client.createSandbox({
      name: `city-${slug}`,
      size,
      region,
      nested_kvm: false,
      from_snapshot: options.fromSnapshot,
      idle_hibernate_secs: idleHibernateSecs,
      hard_ttl_secs: hardTtlSecs,
      env_vars: envVars,
      ssh_authorized_keys: options.sshAuthorizedKeys,
      network_policy: options.networkPolicy,
    });

    let bootstrapExec: ExecResponse | null = null;
    if (options.bootstrapCmd) {
      try {
        bootstrapExec = await this.client.exec(sandbox.id, {
          cmd: options.bootstrapCmd,
        });
      } catch (err: unknown) {
        await this.client.destroySandbox(sandbox.id).catch(() => {});
        throw err;
      }
    }

    return this._createHandle(sandbox, {
      cityName,
      slug,
      region: sandbox.region ?? region ?? "",
      size: sandbox.size ?? size,
      defaultProvider,
      rigs,
      alwaysOn,
      supervisorPort,
      bootstrapExec,
    });
  }

  /**
   * Live-clone an entire running Gas City microVM (Dolt + .md files + repos + active tmux sessions)
   * using copy-on-write `live_ram_and_disk` forking (~1.59 s).
   */
  async forkCity(
    sandboxId: string,
    branchName: string,
    options: ForkCityOptions = {},
  ): Promise<CityHandle> {
    if (!sandboxId) {
      throw new Error("sandboxId is required");
    }
    if (!branchName || !String(branchName).trim()) {
      throw new Error("branchName is required");
    }

    const baseSlug = options.slug ?? sanitizeSlug(options.cityName ?? "city", "city");
    const branchSlug = sanitizeSlug(branchName, "branch");
    const mode: ForkMode = options.mode ?? "live_ram_and_disk";
    const forkName = options.name ?? `city-${baseSlug}-${branchSlug}`.slice(0, 63);

    const forked = await this.client.forkSandbox(sandboxId, {
      name: forkName,
      mode,
      network_policy: options.networkPolicy,
    });

    return this._createHandle(forked, {
      cityName: options.cityName ?? baseSlug,
      slug: baseSlug,
      region: forked.region ?? options.region ?? this.defaultRegion ?? "",
      size: forked.size ?? options.size ?? "default",
      defaultProvider: options.defaultProvider ?? "claude",
      rigs: Array.isArray(options.rigs) ? [...options.rigs] : [],
      alwaysOn: options.alwaysOn ?? forked.idle_hibernate_secs === 0,
      supervisorPort: options.supervisorPort ?? DEFAULT_GASCITY_SUPERVISOR_PORT,
      parentSandboxId: sandboxId,
      branchName: String(branchName),
      forkMode: mode,
    });
  }

  /**
   * Write `<spec> [label]` to `/root/.ring0/next-wake` inside a city microVM so ring0.run
   * Automatic Guest Timer Wake-Sync wakes the sleeping city right on schedule.
   */
  async setWakeHint(
    sandboxId: string,
    spec: string | number,
    label?: string,
  ): Promise<WakeHintResult> {
    if (!sandboxId) {
      throw new Error("sandboxId is required");
    }
    const content = buildWakeHintContent(spec, label);
    const res = await this.client.writeFile(sandboxId, WAKE_HINT_PATH, content, {
      mode: 0o644,
    });
    return {
      path: WAKE_HINT_PATH,
      spec: String(spec).trim(),
      label:
        label !== undefined && label !== null && String(label).trim()
          ? String(label).trim()
          : null,
      content,
      bytes_written: res?.bytes_written ?? Buffer.byteLength(content, "utf8"),
    };
  }
}

/**
 * Convenience top-level `bootCity()` to provision a whole-city persistent Gas City microVM.
 */
export async function bootCity(options: BootCityOptions = {}): Promise<CityHandle> {
  const host = new GasCityRing0Host({
    client: options.client,
    apiUrl: options.apiUrl,
    edgeUrl: options.edgeUrl,
    apiKey: options.apiKey,
    region: options.region,
  });
  return host.bootCity(options);
}

// Direct CLI entrypoint for `scripts/gc-runtime-ring0` (invoked as `node dist/index.js <op> ...`).
// Node resolves symlinks in the main module's URL but leaves argv[1] as given, so both sides
// are compared as real paths: otherwise a pack reached through a symlink (pnpm node_modules,
// npm link, macOS /tmp) would skip every operation and exit 0 with no output.
function realPathOrResolved(p: string): string {
  try {
    return fs.realpathSync(p);
  } catch {
    return path.resolve(p);
  }
}

const isMainModule =
  typeof process !== "undefined" &&
  typeof process.argv[1] === "string" &&
  realPathOrResolved(process.argv[1]) === realPathOrResolved(fileURLToPath(import.meta.url));

// Writes to a pipe are asynchronous in Node, and process.exit() drops whatever is still
// queued: exec, peek, or get-meta output beyond one pipe buffer (64 KiB) was cut off with
// exit 0. A write callback runs only after every earlier write on that stream is flushed.
function exitAfterFlush(code: number): void {
  let pending = 2;
  const done = () => {
    pending -= 1;
    if (pending === 0) {
      process.exit(code);
    }
  };
  process.stdout.write("", done);
  process.stderr.write("", done);
}

if (isMainModule) {
  runGasCityRuntime(process.argv.slice(2))
    .then((code) => {
      exitAfterFlush(typeof code === "number" ? code : 0);
    })
    .catch((err: unknown) => {
      const msg = err instanceof Error ? err.message : String(err);
      process.stderr.write(`gc-runtime-ring0: ${msg}\n`);
      exitAfterFlush(1);
    });
}
