// Bridge configuration, resolved once from the environment.
// Every knob has a default that matches a standard host install.

import { createRequire } from "node:module";
import { fileURLToPath } from "node:url";

const require = createRequire(import.meta.url);

export interface BridgeConfig {
  /** Port the bridge binds on localhost. The public route is the deploy layer's job. */
  port: number;
  /** Directory holding bridge state (token store). */
  stateDir: string;
  /** agent-desktop executable name or path. */
  agentDesktopBin: string;
  /** agent-browser executable name or path. */
  agentBrowserBin: string;
  /** screen-relay executable name or path (used for session discovery only). */
  screenRelayBin: string;
  /** Address of the self-built engine that shares the desktop. */
  engineUrl: string;
  /** Its session token file. No file means no such engine on this host. */
  engineTokenFile: string;
  /** Per-call timeout for adapter subprocesses, milliseconds. */
  adapterTimeoutMs: number;
}

function envInt(name: string, fallback: number): number {
  const raw = process.env[name];
  if (!raw) return fallback;
  const value = Number.parseInt(raw, 10);
  return Number.isFinite(value) && value > 0 ? value : fallback;
}

function defaultAgentBrowserBin(): string {
  try {
    return require.resolve("agent-browser/bin/agent-browser.js");
  } catch {
    return "agent-browser";
  }
}

function defaultAgentDesktopBin(): string {
  const { platform, arch } = process;
  if (platform === "linux" && (arch === "x64" || arch === "arm64")) {
    return require.resolve(`@xcbaoer6/agent-desktop-linux/bin/${arch}/agent-desktop`);
  }
  return "agent-desktop";
}

export function loadConfig(): BridgeConfig {
  const home = process.env.HOME ?? ".";
  return {
    port: envInt("RELAY_MCP_PORT", 8090),
    stateDir: process.env.RELAY_MCP_STATE_DIR ?? `${home}/.relay-anywhere-mcp`,
    agentDesktopBin: process.env.AGENT_DESKTOP_BIN ?? defaultAgentDesktopBin(),
    agentBrowserBin: process.env.AGENT_BROWSER_BIN ?? defaultAgentBrowserBin(),
    screenRelayBin: process.env.SCREEN_RELAY_BIN ?? "screen-relay",
    engineUrl: process.env.RELAY_ENGINE_URL ?? "http://127.0.0.1:8091",
    // install.sh puts the engine next to the bridge.
    engineTokenFile:
      process.env.RELAY_ENGINE_TOKEN_FILE ??
      fileURLToPath(new URL("../../engine/engine-token", import.meta.url)),
    adapterTimeoutMs: envInt("RELAY_MCP_ADAPTER_TIMEOUT_MS", 30_000),
  };
}
