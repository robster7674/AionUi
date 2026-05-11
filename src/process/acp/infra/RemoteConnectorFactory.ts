// src/process/acp/infra/RemoteConnectorFactory.ts

/**
 * RemoteConnectorFactory — creates AcpClient instances for remote Hermes agents.
 *
 * Supports two transport modes:
 *  1. WebSocket  — connects to `hermes acp --listen HOST:PORT --websocket`
 *  2. SSH        — spawns `ssh user@host hermes acp` via ProcessAcpClient
 *
 * Selected automatically when AgentConfig has `remoteUrl` or `sshConfig` set.
 * Both paths require no changes to the ACP protocol — the same JSON-RPC messages
 * over newline-delimited frames travel over the network socket or SSH tunnel.
 */

import type { ChildProcess } from "node:child_process";
import { spawn } from "node:child_process";
import type { AcpClient, ClientFactory } from "@process/acp/infra/IAcpClient";
import { ProcessAcpClient } from "@process/acp/infra/ProcessAcpClient";
import { WebSocketAcpClient } from "@process/acp/infra/WebSocketAcpClient";
import type { AgentConfig, ProtocolHandlers } from "@process/acp/types";

export class RemoteConnectorFactory implements ClientFactory {
  /**
   * Create an AcpClient for a remote Hermes agent.
   *
   * Transport selection:
   *  - `remoteUrl` with `ws://` or `wss://`  → WebSocketAcpClient
   *  - `sshConfig`                           → ProcessAcpClient over SSH
   *
   * The SSH path reuses ProcessAcpClient's existing `spawnViaSsh()` — the
   * remote Hermes side needs no changes (SSH transport only, ACP over stdio
   * tunnel, identical to local subprocess).
   *
   * The WebSocket path requires `hermes acp --listen HOST:PORT --websocket`
   * on the remote side.
   */
  create(config: AgentConfig, handlers: ProtocolHandlers): AcpClient {
    // Option 3: WebSocket transport
    if (config.remoteUrl?.startsWith("ws://") || config.remoteUrl?.startsWith("wss://")) {
      return this._createWebSocketClient(config, handlers);
    }

    // Option 1 (via SSH): spawn `ssh user@host hermes acp` directly.
    // Uses the same spawnViaSsh() path as ProcessAcpClient, but drives it from
    // here so RemoteConnectorFactory is the single place that knows about both transports.
    if (config.sshConfig) {
      const { host, port = 22, user, extraFlags = '' } = config.sshConfig;
      const sshCmd = `ssh -p ${port} ${extraFlags} ${user}@${host} hermes acp`;
      const spawnFn = (): Promise<ChildProcess> =>
        new Promise<ChildProcess>((resolve, reject) => {
          const child = spawn('sh', ['-c', sshCmd], { stdio: ['pipe', 'pipe', 'pipe'] });
          child.on('error', reject);
          child.stdout?.on('connect', () => resolve(child));
          setTimeout(() => reject(new Error('SSH connection timeout')), 5000);
        });
      return new ProcessAcpClient(spawnFn, {
        backend: config.agentBackend,
        handlers,
        sshConfig: config.sshConfig,
      });
    }

    throw new Error(
      `RemoteConnectorFactory: agent "${config.agentBackend}" has neither remoteUrl nor sshConfig`
    );

    // Fallback: local agent (no remote config)
    return new ProcessAcpClient(
      () => {
        throw new Error(
          `RemoteConnectorFactory: no spawn function provided for local agent "${config.agentBackend}"`
        );
      },
      { backend: config.agentBackend, handlers }
    );
  }

  private _createWebSocketClient(
    config: AgentConfig,
    handlers: ProtocolHandlers
  ): WebSocketAcpClient {
    const url = config.remoteUrl!;
    const ws = new WebSocket(url);
    return new WebSocketAcpClient(ws, {
      backend: config.agentBackend,
      handlers,
      closeTimeoutMs: config.processOptions?.gracePeriodMs ?? 5000,
    });
  }
}