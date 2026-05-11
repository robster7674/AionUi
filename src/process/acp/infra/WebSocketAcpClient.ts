// src/process/acp/infra/WebSocketAcpClient.ts

/**
 * WebSocketAcpClient — AcpClient interface over a WebSocket connection.
 *
 * Transport: `hermes acp --listen HOST:PORT --websocket` (Option 3 from the
 * remote Hermes issue). The ACP protocol is identical to the subprocess case —
 * JSON-RPC messages framed by newlines travel bidirectionally over the
 * WebSocket connection.
 *
 * The implementation mirrors ProcessAcpClient's structure:
 *   - Lifecycle (startup watcher, disconnect detection, pending request tracking)
 *   - Protocol methods (createSession, prompt, etc.)
 *   - Shutdown
 *
 * See docs/specs/acp-rewrite/02-reference-implementation.md §6.1-6.2.
 */

import type {
  Client,
  ForkSessionResponse,
  InitializeResponse,
  LoadSessionResponse,
  NewSessionResponse,
  PromptResponse,
  SetSessionConfigOptionRequest,
} from "@agentclientprotocol/sdk";
import {
  ClientSideConnection,
  PROTOCOL_VERSION,
} from "@agentclientprotocol/sdk";
import {
  AgentDisconnectedError,
  AgentStartupError,
} from "@process/acp/errors/AcpError";
import type {
  AcpClient,
  AgentDisconnectReason,
  AgentExitInfo,
  AgentLifecycleSnapshot,
  DisconnectInfo,
} from "@process/acp/infra/IAcpClient";
import { NdjsonTransport } from "@process/acp/infra/NdjsonTransport";
import type {
  CreateSessionParams,
  ForkSessionParams,
  LoadSessionParams,
} from "@process/acp/infra/AcpProtocol";
import type { PromptContent, ProtocolHandlers } from "@process/acp/types";

// ─── Types ─────────────────────────────────────────────────────────────────

type PendingRequest = {
  settled: boolean;
  reject: (error: unknown) => void;
};

export type WebSocketAcpClientOptions = {
  /** Human-readable backend name (used in error messages). */
  backend: string;
  /** ACP protocol handlers for incoming messages from the agent. */
  handlers: ProtocolHandlers;
  /** Close timeout in ms (default: 5000). */
  closeTimeoutMs?: number;
};

// ─── WebSocket adapter for NdjsonTransport ─────────────────────────────────

/**
 * Wraps a Node.js WebSocket to satisfy `NdjsonTransport` reader interface.
 *
 * `NdjsonTransport` reads lines via `transport.receive_loop()` which reads from
 * a `Readable` stream. We wire the WebSocket "message" events as the line source.
 *
 * Only the methods called by `NdjsonTransport` are implemented:
 *   - `on(event, handler)` — listen for "message" (line) events
 *   - `removeListener(event, handler)` — remove a listener
 *   - `close()`            — close the underlying WebSocket
 */
class _WsLineReader {
  private _buffer: string[] = [];
  private _resolve: ((value: string) => void) | null = null;
  private _eof = false;
  private _closed = false;

  constructor(private _ws: WebSocket) {
    _ws.on("message", this._onMessage.bind(this));
    _ws.on("close", this._onClose.bind(this));
    _ws.on("error", this._onError.bind(this));
  }

  private _onMessage(event: { data: string | Buffer }): void {
    if (this._closed) return;
    const text = typeof event.data === "string" ? event.data : new TextDecoder().decode(event.data);
    const line = text.endsWith("\n") ? text : text + "\n";
    if (this._resolve) {
      const r = this._resolve;
      this._resolve = null;
      r(line);
    } else {
      this._buffer.push(line);
    }
  }

  private _onClose(): void {
    this._eof = true;
    this._closed = true;
    if (this._resolve) {
      const r = this._resolve;
      this._resolve = null;
      r("");
    }
  }

  private _onError(): void {
    this._eof = true;
    this._closed = true;
    if (this._resolve) {
      const r = this._resolve;
      this._resolve = null;
      r("");
    }
  }

  /**
   * Wire up NdjsonTransport's receive loop.
   * NdjsonTransport uses `transport.on("message", handler)` to receive lines.
   */
  on(event: string, handler: (msg: string) => void): void {
    if (event === "message") {
      this._ws.on("message", (ev: { data: string | Buffer }) => {
        const text = typeof ev.data === "string" ? ev.data : new TextDecoder().decode(ev.data);
        const line = text.endsWith("\n") ? text : text + "\n";
        handler(line);
      });
    }
  }

  removeListener(event: string, handler: (...args: unknown[]) => void): void {
    this._ws.removeListener(event, handler);
  }

  close(): void {
    this._closed = true;
    this._ws.close();
  }
}

// ─── WebSocket stream writer ────────────────────────────────────────────────

/**
 * Minimal WebSocket → Writable stream adapter for NdjsonTransport.
 *
 * NdjsonTransport calls `transport.write(line)` to send JSON-RPC frames.
 * We forward each line as a WebSocket text message.
 */
class _WsStreamWriter {
  constructor(private _ws: WebSocket) {}

  write(line: string): void {
    if (
      this._ws.readyState === WebSocket.OPEN ||
      this._ws.readyState === WebSocket.CONNECTING
    ) {
      this._ws.send(line);
    }
  }

  end(): void {
    // Called when NdjsonTransport closes the send side.
    // For WebSocket we don't need to do anything — the socket stays open
    // for incoming messages until we explicitly close it.
  }
}

// ─── WebSocketAcpClient ─────────────────────────────────────────────────────

export class WebSocketAcpClient implements AcpClient {
  private _conn: ClientSideConnection | null = null;
  private _connProxy: ClientSideConnection | null = null;
  private _reader: _WsLineReader | null = null;
  private _writer: _WsStreamWriter | null = null;
  private _transport: NdjsonTransport | null = null;

  private _disconnectReason: AgentDisconnectReason | null = null;
  private _exitCode: number | null = null;
  private _signal: string | null = null;
  private _disconnectHandler: ((info: DisconnectInfo) => void) | null = null;
  private _pendingRequests = new Set<PendingRequest>();
  private _closing = false;
  private _lifecycleSnapshot: AgentLifecycleSnapshot = {
    pid: null,
    running: false,
    lastExit: null,
  };

  constructor(
    private readonly _ws: WebSocket,
    private readonly _options: WebSocketAcpClientOptions
  ) {}

  // ─── Lifecycle ─────────────────────────────────────────────────────────

  get lifecycleSnapshot(): AgentLifecycleSnapshot {
    return this._lifecycleSnapshot;
  }

  onDisconnect(handler: (info: DisconnectInfo) => void): void {
    this._disconnectHandler = handler;
  }

  // ─── start() ──────────────────────────────────────────────────────────

  async start(): Promise<InitializeResponse> {
    const { backend, handlers, closeTimeoutMs = 5000 } = this._options;

    // Create WebSocket stream adapters for NdjsonTransport
    this._reader = new _WsLineReader(this._ws);
    this._writer = new _WsStreamWriter(this._ws);

    // Create NdjsonTransport over the WebSocket streams.
    // NdjsonTransport handles framing: JSON-RPC objects → NL-delimited lines.
    this._transport = new NdjsonTransport(this._reader as unknown as import("@agentclientprotocol/sdk").StreamReader, this._writer as unknown as import("@agentclientprotocol/sdk").StreamWriter);

    // Build the agent-side callback object from our protocol handlers.
    const agent: Client = {
      sessionUpdate: async (params) => handlers.onSessionUpdate(params),
      requestPermission: async (params) => handlers.onRequestPermission(params),
      readTextFile: async (params) => handlers.onReadTextFile(params),
      writeTextFile: async (params) => handlers.onWriteTextFile(params),
    };

    // Create the ACP client connection over the NdjsonTransport.
    // This mirrors what ProcessAcpClient does with
    //   new ClientSideConnection(agentFn, stream)
    this._conn = new ClientSideConnection(
      (_conn) => agent,
      this._reader as unknown as import("@agentclientprotocol/sdk").StreamReader,
      this._writer as unknown as import("@agentclientprotocol/sdk").StreamWriter,
      { useUnstableProtocol: true }
    );

    this._lifecycleSnapshot = { pid: null, running: true, lastExit: null };

    // Watch for WebSocket close before init completes → startup failure
    const startupFailure = this._createStartupFailureWatcher(closeTimeoutMs);

    try {
      const result = await this._runConnectionRequest(() =>
        this._conn!.initialize({
          clientInfo: { name: "AionUi", version: "2.0.0" },
          protocolVersion: PROTOCOL_VERSION,
          clientCapabilities: {
            fs: { readTextFile: true, writeTextFile: true },
          },
        })
      );
      startupFailure.dispose();
      return result;
    } catch (err) {
      startupFailure.dispose();
      throw err;
    }
  }

  // ─── Protocol Methods ───────────────────────────────────────────────────

  async createSession(params: CreateSessionParams): Promise<NewSessionResponse> {
    return this._runConnectionRequest(() =>
      this._conn!.newSession({
        cwd: params.cwd,
        mcpServers: params.mcpServers ?? [],
        additionalDirectories: params.additionalDirectories,
      })
    );
  }

  async loadSession(params: LoadSessionParams): Promise<LoadSessionResponse> {
    return this._runConnectionRequest(() =>
      this._conn!.loadSession({
        sessionId: params.sessionId,
        cwd: params.cwd,
        mcpServers: params.mcpServers ?? [],
        additionalDirectories: params.additionalDirectories,
      })
    );
  }

  async forkSession(params: ForkSessionParams): Promise<ForkSessionResponse> {
    return this._runConnectionRequest(() =>
      this._conn!.extMethod("session/new", {
        cwd: params.cwd,
        mcpServers: params.mcpServers ?? [],
        _meta: { claudeCode: { options: { resume: params.sessionId } } },
        forkSession: true,
      })
    ) as Promise<ForkSessionResponse>;
  }

  async prompt(sessionId: string, content: PromptContent): Promise<PromptResponse> {
    return this._runConnectionRequest(() =>
      this._conn!.prompt({ sessionId, prompt: content })
    );
  }

  async cancel(sessionId: string): Promise<void> {
    await this._runConnectionRequest(() => this._conn!.cancel({ sessionId }));
  }

  async closeSession(sessionId: string): Promise<void> {
    await this._runConnectionRequest(() =>
      this._conn!.unstable_closeSession({ sessionId })
    );
  }

  async setModel(sessionId: string, modelId: string): Promise<void> {
    await this._runConnectionRequest(() =>
      this._conn!.unstable_setSessionModel({ sessionId, modelId })
    );
  }

  async setMode(sessionId: string, modeId: string): Promise<void> {
    await this._runConnectionRequest(() =>
      this._conn!.setSessionMode({ sessionId, modeId })
    );
  }

  async setConfigOption(
    sessionId: string,
    configId: string,
    value: string | boolean
  ): Promise<void> {
    const params: SetSessionConfigOptionRequest =
      typeof value === "boolean"
        ? { sessionId, configId, type: "boolean", value }
        : { sessionId, configId, value };
    await this._runConnectionRequest(() =>
      this._conn!.setConfigOption(params)
    );
  }

  async authenticate(methodId: string): Promise<unknown> {
    return this._runConnectionRequest(() =>
      this._conn!.authenticate({ methodId })
    );
  }

  async extMethod(method: string, params: Record<string, unknown>): Promise<unknown> {
    return this._runConnectionRequest(() =>
      this._conn!.extMethod(method, params)
    );
  }

  // ─── Shutdown ─────────────────────────────────────────────────────────

  async close(): Promise<void> {
    this._closing = true;
    if (this._transport) {
      try {
        this._transport.close();
      } catch {
        /* ignore */
      }
      this._transport = null;
    }
    if (
      this._ws.readyState === WebSocket.OPEN ||
      this._ws.readyState === WebSocket.CONNECTING
    ) {
      this._ws.close();
    }
    this._conn = null;
    this._connProxy = null;
  }

  // ─── Internals ────────────────────────────────────────────────────────

  private get _realConn(): ClientSideConnection {
    if (!this._conn) {
      throw new AgentDisconnectedError(
        this._disconnectReason ?? "connection_close",
        this._exitCode,
        this._signal
      );
    }
    if (!this._connProxy) {
      this._connProxy = this._loggingProxy(this._conn);
    }
    return this._connProxy;
  }

  private _loggingProxy(conn: ClientSideConnection): ClientSideConnection {
    const backend = this._options.backend;
    return new Proxy(conn, {
      get(target, prop, receiver) {
        const value = Reflect.get(target, prop, receiver) as unknown;
        if (typeof value !== "function") return value;
        const label = String(prop);
        const tag = `[AcpClient:${backend}:${label}]`;
        return (...args: unknown[]) => {
          console.debug(`${tag}\n  -> ${JSON.stringify(args)}`);
          const result = (value as (...a: unknown[]) => unknown).apply(target, args);
          if (result instanceof Promise) {
            return result.then(
              (res: unknown) => {
                console.debug(`${tag}\n  <- ${JSON.stringify(res)}`);
                return res;
              },
              (err: unknown) => {
                console.debug(`${tag}\n  <- ERROR ${JSON.stringify(err)}`);
                throw err;
              }
            );
          }
          return result;
        };
      },
    });
  }

  private async _runConnectionRequest<T>(run: () => Promise<T>): Promise<T> {
    return new Promise<T>((resolve, reject) => {
      const pending: PendingRequest = { settled: false, reject };
      this._pendingRequests.add(pending);

      const finish = (fn: () => void) => {
        if (pending.settled) return;
        pending.settled = true;
        this._pendingRequests.delete(pending);
        fn();
      };

      Promise.resolve()
        .then(run)
        .then(
          (value) => finish(() => resolve(value)),
          (error) => finish(() => reject(error))
        );
    });
  }

  private _rejectPendingRequests(error: unknown): void {
    for (const pending of this._pendingRequests) {
      if (pending.settled) continue;
      pending.settled = true;
      this._pendingRequests.delete(pending);
      pending.reject(error);
    }
  }

  private _recordDisconnect(
    reason: AgentDisconnectReason,
    exitCode: number | null = null,
    signal: string | null = null
  ): void {
    if (this._lifecycleSnapshot.lastExit) return;

    const exitInfo: AgentExitInfo = {
      exitCode,
      signal,
      reason,
      stderr: "",
      unexpectedDuringPrompt: !this._closing,
    };

    this._disconnectReason = reason;
    this._exitCode = exitCode;
    this._signal = signal;
    this._lifecycleSnapshot = {
      ...this._lifecycleSnapshot,
      running: false,
      lastExit: exitInfo,
    };

    const error = new AgentDisconnectedError(reason, exitCode, signal, {
      outputAlreadyEmitted: false,
    });
    this._rejectPendingRequests(error);

    if (this._disconnectHandler) {
      this._disconnectHandler({ reason, exitCode, signal, stderr: "" });
    }
  }

  private _createStartupFailureWatcher(
    timeoutMs: number
  ): { promise: Promise<never>; dispose: () => void } {
    let rejectFn: ((err: Error) => void) | null = null;
    let disposed = false;

    const onClose = () => {
      if (disposed) return;
      disposed = true;
      rejectFn?.(
        new AgentStartupError(
          this._options.backend,
          null,
          null,
          "WebSocket closed during initialization"
        )
      );
    };

    this._ws.on("close", onClose);

    const dispose = () => {
      if (disposed) return;
      disposed = true;
      this._ws.removeListener("close", onClose);
    };

    const promise = new Promise<never>((_resolve, reject) => {
      rejectFn = reject;
    });

    // Timeout guard: if we don't get init response within timeoutMs, reject.
    const timeoutHandle = setTimeout(() => {
      if (!disposed) {
        disposed = true;
        this._ws.removeListener("close", onClose);
        rejectFn?.(
          new AgentStartupError(
            this._options.backend,
            null,
            null,
            `initialize timed out after ${timeoutMs}ms`
          )
        );
      }
    }, timeoutMs);

    // Clear the timeout when dispose is called (init succeeded before timeout)
    const originalDispose = dispose;
    return {
      promise,
      dispose: () => {
        clearTimeout(timeoutHandle);
        originalDispose();
      },
    };
  }
}