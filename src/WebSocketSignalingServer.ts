import { randomUUID } from 'node:crypto';
import type { Server as HttpServer } from 'node:http';
import type { Server as HttpsServer } from 'node:https';
import { WebSocket, WebSocketServer } from 'ws';
import type { SignalMessage } from './protocol';
import {
  SignalingEngine,
  type ClientConnection,
  type SignalingEngineOptions,
} from './SignalingEngine';

export interface WebSocketSignalingServerOptions extends SignalingEngineOptions {
  /** Standalone port to listen on (omit if attaching to an existing `server`). */
  port?: number;
  /** Host to bind when running standalone. */
  host?: string;
  /** Existing Node HTTP/HTTPS server (Express, Fastify, Next.js custom server, etc.). */
  server?: HttpServer | HttpsServer;
  /** WebSocket upgrade path, e.g. `/ws`. */
  path?: string;
  /** Optional custom SignalingEngine instance. */
  engine?: SignalingEngine;
  /** Maximum WebSocket frame size in bytes to prevent memory DoS. Defaults to `65536` (64 KB). */
  maxPayload?: number;
  /** Maximum signaling messages per second per connection (`0` to disable). Defaults to `60`. */
  maxMessagesPerSecond?: number;
  /** WebSocket protocol ping/pong liveness check interval in ms (`0` to disable). Defaults to `30000`. */
  heartbeatIntervalMs?: number;
}

interface TrackedSocket extends WebSocket {
  isAlive?: boolean;
}

export class WebSocketSignalingServer {
  readonly engine: SignalingEngine;
  readonly wss: WebSocketServer;
  private heartbeatTimer: ReturnType<typeof setInterval> | null = null;

  constructor(options: WebSocketSignalingServerOptions = {}) {
    this.engine = options.engine ?? new SignalingEngine(options);
    const maxPayload = options.maxPayload ?? 64 * 1024;
    const maxMessagesPerSecond = options.maxMessagesPerSecond ?? 60;
    const heartbeatIntervalMs = options.heartbeatIntervalMs ?? 30_000;

    this.wss = new WebSocketServer({
      port: options.server ? undefined : options.port,
      host: options.server ? undefined : options.host,
      server: options.server,
      path: options.path,
      maxPayload,
    });

    if (heartbeatIntervalMs > 0) {
      this.heartbeatTimer = setInterval(() => {
        for (const rawSocket of this.wss.clients) {
          const socket = rawSocket as TrackedSocket;
          if (socket.isAlive === false) {
            socket.terminate();
            continue;
          }
          socket.isAlive = false;
          socket.ping();
        }
      }, heartbeatIntervalMs);
      this.heartbeatTimer.unref?.();
    }

    this.wss.on('connection', (rawSocket) => {
      const ws = rawSocket as TrackedSocket;
      ws.isAlive = true;

      let windowStart = Date.now();
      let messageCount = 0;

      const connection: ClientConnection = {
        id: randomUUID(),
        send(message: SignalMessage) {
          if (ws.readyState === WebSocket.OPEN) {
            ws.send(JSON.stringify(message));
          }
        },
        close(code?: number, reason?: string) {
          ws.close(code, reason);
        },
      };

      ws.on('pong', () => {
        ws.isAlive = true;
      });

      ws.on('message', (data) => {
        ws.isAlive = true;

        if (maxMessagesPerSecond > 0) {
          const now = Date.now();
          if (now - windowStart >= 1000) {
            windowStart = now;
            messageCount = 0;
          }
          messageCount += 1;
          if (messageCount > maxMessagesPerSecond) {
            if (messageCount === maxMessagesPerSecond + 1) {
              connection.send({
                type: 'error',
                code: 'RATE_LIMITED',
                message: 'Too many signaling messages. Please slow down.',
              });
            }
            return;
          }
        }

        try {
          const text = typeof data === 'string' ? data : data.toString('utf8');
          const parsed: unknown = JSON.parse(text);
          void this.engine.handleMessage(connection, parsed);
        } catch {
          connection.send({
            type: 'error',
            code: 'INVALID_JSON',
            message: 'Signaling payload must be valid JSON.',
          });
        }
      });

      ws.on('close', () => {
        void this.engine.handleDisconnect(connection);
      });

      ws.on('error', () => {
        void this.engine.handleDisconnect(connection);
      });
    });
  }

  get address() {
    return this.wss.address();
  }

  close(): Promise<void> {
    if (this.heartbeatTimer) {
      clearInterval(this.heartbeatTimer);
      this.heartbeatTimer = null;
    }
    return new Promise((resolve, reject) => {
      for (const client of this.wss.clients) {
        client.terminate();
      }
      this.wss.close((err) => {
        if (err) reject(err);
        else resolve();
      });
    });
  }
}
