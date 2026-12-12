# `@peterchijioke/callkit-server`

Standalone Node.js / TypeScript WebRTC signaling and room management backend with built-in WebSocket support, authentication hooks, dynamic ICE/TURN server provisioning, and first-class SFU orchestration hooks.

> **Live Demo:** Try a real-time WebRTC call powered by this server at **[packages-site.vercel.app/demo/callkit](https://packages-site.vercel.app/demo/callkit)** (Docker/Render reference backend: [`callkit-backend`](https://github.com/peterchijioke/callkit-backend)).

## Companion Packages

| Package | Purpose |
| --- | --- |
| `@peterchijioke/callkit-server` | Node.js signaling & room server (this package) |
| `@peterchijioke/callkit-core` | Shared WebRTC client engine |
| `@peterchijioke/callkit-react` | React & Next.js App Router hooks + components |
| `@peterchijioke/callkit-react-native` | React Native adapter, hooks & `<NativeVideoView>` |

## Installation

```bash
npm install @peterchijioke/callkit-server
```

## Quick Start

### 1. Standalone WebSocket Server

```ts
import { WebSocketSignalingServer } from '@peterchijioke/callkit-server';

const server = new WebSocketSignalingServer({
  port: 8080,
  path: '/ws',
  maxPeersPerRoom: 50,
  async authenticate({ roomId, peerId, token }) {
    if (!token) {
      return { allowed: false, reason: 'Missing authentication token' };
    }
    return true;
  },
  async getIceServers(roomId, peerId) {
    return [
      { urls: 'stun:stun.l.google.com:19302' },
      // Return short-lived TURN credentials here if needed
    ];
  },
  onPeerJoined(roomId, peer) {
    console.log(`${peer.id} joined ${roomId}`);
  },
  onPeerLeft(roomId, peerId) {
    console.log(`${peerId} left ${roomId}`);
  },
});

console.log('Signaling server listening on ws://localhost:8080/ws');
```

### 2. Attaching to Express / Existing HTTP Server

```ts
import http from 'node:http';
import express from 'express';
import { WebSocketSignalingServer } from '@peterchijioke/callkit-server';

const app = express();
const httpServer = http.createServer(app);

const signaling = new WebSocketSignalingServer({
  server: httpServer,
  path: '/ws',
});

httpServer.listen(3001, () => {
  console.log('HTTP + WebSocket signaling running on port 3001');
});
```

### 3. Transport-Agnostic Usage (Socket.IO, Fastify, uWebSockets, etc.)

Use `SignalingEngine` directly when you want to bring your own socket layer:

```ts
import { SignalingEngine, type ClientConnection, type SignalMessage } from '@peterchijioke/callkit-server';

const engine = new SignalingEngine({ maxPeersPerRoom: 20 });

io.on('connection', (socket) => {
  const conn: ClientConnection = {
    id: socket.id,
    send: (msg: SignalMessage) => socket.emit('signal', msg),
    close: () => socket.disconnect(true),
  };

  socket.on('signal', (msg: SignalMessage) => void engine.handleMessage(conn, msg));
  socket.on('disconnect', () => void engine.handleDisconnect(conn));
});
```

---

## API Reference

### `WebSocketSignalingServer`

Wraps `SignalingEngine` with a `ws` `WebSocketServer`.

#### Options (`WebSocketSignalingServerOptions`)

Extends all `SignalingEngineOptions`, plus:

| Option | Type | Description |
| --- | --- | --- |
| `port` | `number` | Port to listen on when running standalone (omit when passing `server`). |
| `host` | `string` | Host interface to bind when running standalone. |
| `server` | `http.Server \| https.Server` | Existing Node HTTP/HTTPS server to attach upgrades to. |
| `path` | `string` | WebSocket endpoint path (e.g. `'/ws'`). |
| `engine` | `SignalingEngine` | Optional pre-created `SignalingEngine` instance. |
| `maxPayload` | `number` | Maximum WebSocket frame size in bytes (DoS guard). Defaults to `65536` (64 KB). |
| `maxMessagesPerSecond` | `number` | Per-connection signaling rate limit (`0` to disable). Defaults to `60`. |
| `heartbeatIntervalMs` | `number` | WebSocket protocol ping/pong liveness check interval in ms (`0` to disable). Defaults to `30000`. |

#### Methods & Properties

- `server.engine: SignalingEngine` — Underlying room and signaling engine.
- `server.wss: WebSocketServer` — Underlying `ws` server instance.
- `server.address` — Bound address/port info from `wss.address()`.
- `server.close(): Promise<void>` — Terminates connected clients and closes the server gracefully.

---

### `SignalingEngine`

Transport-agnostic room registry, presence manager, P2P SDP/ICE relay, and SFU signaling router.

#### Options (`SignalingEngineOptions`)

| Option | Type | Description |
| --- | --- | --- |
| `authenticate` | `(ctx: AuthContext) => AuthResult \| Promise<AuthResult>` | Called on every `join`. Return `true`/`false` or `{ allowed, reason }`. |
| `getIceServers` | `(roomId, peerId) => IceServerConfig[] \| Promise<IceServerConfig[]>` | Dynamically provides STUN/TURN servers in the `joined` response. |
| `sfu` | `SfuServerAdapter` | Server-side SFU adapter for handling `sfu-signal` frames (mediasoup, LiveKit, Janus). |
| `maxPeersPerRoom` | `number` | Optional room capacity limit. Sends `ROOM_FULL` error when exceeded. |
| `allowPeerIdTakeover` | `boolean` | When `false` (default), rejects duplicate `peerId` joins with `PEER_ID_IN_USE`. When `true`, cleanly evicts the previous connection (`SESSION_REPLACED`). |
| `maxIdLength` | `number` | Maximum length for `roomId` and `peerId`. Defaults to `128`. |
| `maxDisplayNameLength` | `number` | Maximum length for `displayName`. Defaults to `128`. |
| `onError` | `(error, context) => void` | Server-side error handler for unexpected exceptions in auth/SFU hooks (internal errors are never leaked to clients). |
| `onRoomCreated` | `(roomId: string) => void` | Fired when the first peer creates a room. |
| `onRoomEmpty` | `(roomId: string) => void` | Fired when the last peer leaves and the room is cleaned up. |
| `onPeerJoined` | `(roomId: string, peer: RemoteParticipantInfo) => void` | Fired after a peer successfully joins a room. |
| `onPeerLeft` | `(roomId: string, peerId: string) => void` | Fired when a peer leaves or disconnects. |

#### Methods

| Method | Description |
| --- | --- |
| `handleMessage(connection, message): Promise<void>` | Validates and processes an incoming `SignalMessage` (`join`, `leave`, `offer`, `answer`, `ice-candidate`, `media-state`, `sfu-signal`, `ping`) serialized per connection. |
| `handleDisconnect(connection): Promise<void>` | Removes the peer from its room, notifies remaining peers with `peer-left`, and cleans up empty rooms. |
| `getRoomIds(): string[]` | Returns all currently active room IDs. |
| `getRoomPeers(roomId: string): RemoteParticipantInfo[]` | Returns all participants currently in a room. |

---

### SFU Integration (`SfuServerAdapter`)

Attach a server-side SFU adapter to handle `sfu-signal` messages while keeping room presence, auth, and WebSocket management unified:

```ts
import { WebSocketSignalingServer, type SfuServerAdapter } from '@peterchijioke/callkit-server';

const mediasoupAdapter: SfuServerAdapter = {
  async onRoomCreated(roomId) {
    // Create mediasoup Router and return public config sent to clients in `joined.sfuConfig`
    return { routerId: roomId };
  },
  async onRoomClosed(roomId) {
    // Close mediasoup Router
  },
  async onPeerLeft(roomId, peerId) {
    // Close peer's transports/producers/consumers
  },
  async onSfuSignal({ roomId, from, action, payload, sendToPeer, broadcastToRoom }) {
    if (action === 'getRouterRtpCapabilities') {
      sendToPeer(from, 'routerRtpCapabilities', { /* router.rtpCapabilities */ });
    }
  },
};

new WebSocketSignalingServer({ port: 8080, path: '/ws', sfu: mediasoupAdapter });
```

---

## License

MIT — see the [LICENSE](./LICENSE) file for details.
