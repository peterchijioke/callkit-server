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
}

export class WebSocketSignalingServer {
  readonly engine: SignalingEngine;
  readonly wss: WebSocketServer;

  constructor(options: WebSocketSignalingServerOptions = {}) {
    this.engine = options.engine ?? new SignalingEngine(options);

    this.wss = new WebSocketServer({
      port: options.server ? undefined : options.port,
      host: options.server ? undefined : options.host,
      server: options.server,
      path: options.path,
    });

    this.wss.on('connection', (ws) => {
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

      ws.on('message', (data) => {
        try {
          const text = typeof data === 'string' ? data : data.toString('utf8');
          const parsed = JSON.parse(text) as SignalMessage;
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
