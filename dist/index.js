"use strict";
var __defProp = Object.defineProperty;
var __getOwnPropDesc = Object.getOwnPropertyDescriptor;
var __getOwnPropNames = Object.getOwnPropertyNames;
var __hasOwnProp = Object.prototype.hasOwnProperty;
var __export = (target, all) => {
  for (var name in all)
    __defProp(target, name, { get: all[name], enumerable: true });
};
var __copyProps = (to, from, except, desc) => {
  if (from && typeof from === "object" || typeof from === "function") {
    for (let key of __getOwnPropNames(from))
      if (!__hasOwnProp.call(to, key) && key !== except)
        __defProp(to, key, { get: () => from[key], enumerable: !(desc = __getOwnPropDesc(from, key)) || desc.enumerable });
  }
  return to;
};
var __toCommonJS = (mod) => __copyProps(__defProp({}, "__esModule", { value: true }), mod);

// src/index.ts
var index_exports = {};
__export(index_exports, {
  SignalingEngine: () => SignalingEngine,
  WebSocketSignalingServer: () => WebSocketSignalingServer
});
module.exports = __toCommonJS(index_exports);

// src/SignalingEngine.ts
var VALID_ID_REGEX = /^[^\s\x00-\x1f\x7f]+$/;
var FORBIDDEN_KEYS = /* @__PURE__ */ new Set(["__proto__", "constructor", "prototype"]);
var SignalingEngine = class {
  constructor(options = {}) {
    this.options = options;
    this.maxIdLength = options.maxIdLength ?? 128;
    this.maxDisplayNameLength = options.maxDisplayNameLength ?? 128;
  }
  options;
  rooms = /* @__PURE__ */ new Map();
  connectionToPeer = /* @__PURE__ */ new Map();
  roomSfuConfigs = /* @__PURE__ */ new Map();
  /** Serializes async operations per connection so `join`, signals, and `disconnect` never race. */
  connectionQueues = /* @__PURE__ */ new Map();
  disconnectedConnections = /* @__PURE__ */ new Set();
  maxIdLength;
  maxDisplayNameLength;
  getRoomIds() {
    return Array.from(this.rooms.keys());
  }
  getRoomPeers(roomId) {
    const room = this.rooms.get(roomId);
    if (!room) return [];
    return Array.from(room.values()).map(toParticipantInfo);
  }
  handleMessage(connection, message) {
    if (this.disconnectedConnections.has(connection.id)) {
      return Promise.resolve();
    }
    return this.enqueueForConnection(
      connection.id,
      () => this.processMessage(connection, message)
    );
  }
  async processMessage(connection, message) {
    if (this.disconnectedConnections.has(connection.id)) return;
    if (!isPlainObject(message) || typeof message.type !== "string") {
      connection.send({
        type: "error",
        code: "INVALID_MESSAGE",
        message: "Signal message must be a JSON object with a string `type`."
      });
      return;
    }
    const msg = message;
    try {
      switch (msg.type) {
        case "ping":
          connection.send({
            type: "pong",
            timestamp: typeof msg.timestamp === "number" ? msg.timestamp : Date.now()
          });
          return;
        case "pong":
          return;
        case "join":
          await this.handleJoin(connection, msg);
          return;
        case "leave":
          await this.handleLeave(connection);
          return;
        case "offer":
        case "answer":
        case "ice-candidate":
          this.relayDirectMessage(connection, msg);
          return;
        case "media-state":
          this.handleMediaState(connection, msg);
          return;
        case "sfu-signal":
          await this.handleSfuSignal(connection, msg);
          return;
        default:
          connection.send({
            type: "error",
            code: "UNSUPPORTED_MESSAGE",
            message: "Unsupported signal type."
          });
      }
    } catch (err) {
      const error = err instanceof Error ? err : new Error(String(err));
      this.options.onError?.(error, { connectionId: connection.id, type: msg.type });
      connection.send({
        type: "error",
        code: "INTERNAL_ERROR",
        message: "An internal server error occurred while processing the signal."
      });
    }
  }
  handleDisconnect(connection) {
    this.disconnectedConnections.add(connection.id);
    return this.enqueueForConnection(connection.id, async () => {
      try {
        await this.handleLeave(connection);
      } catch (err) {
        const error = err instanceof Error ? err : new Error(String(err));
        this.options.onError?.(error, { connectionId: connection.id, type: "disconnect" });
      } finally {
        this.disconnectedConnections.delete(connection.id);
      }
    });
  }
  enqueueForConnection(connectionId, task) {
    const prev = this.connectionQueues.get(connectionId) ?? Promise.resolve();
    const run = prev.then(task);
    const tracked = run.catch(() => {
    }).finally(() => {
      if (this.connectionQueues.get(connectionId) === tracked) {
        this.connectionQueues.delete(connectionId);
      }
    });
    this.connectionQueues.set(connectionId, tracked);
    return run;
  }
  isValidIdentifier(value) {
    return typeof value === "string" && value.length > 0 && value.length <= this.maxIdLength && VALID_ID_REGEX.test(value) && !FORBIDDEN_KEYS.has(value);
  }
  async handleJoin(connection, message) {
    const { roomId, peerId, displayName, metadata, token } = message;
    if (!this.isValidIdentifier(roomId) || !this.isValidIdentifier(peerId)) {
      connection.send({
        type: "error",
        code: "INVALID_JOIN",
        message: `roomId and peerId must be non-empty strings (1-${this.maxIdLength} chars, no whitespace).`
      });
      return;
    }
    if (displayName !== void 0 && (typeof displayName !== "string" || displayName.length > this.maxDisplayNameLength)) {
      connection.send({
        type: "error",
        code: "INVALID_JOIN",
        message: `displayName must be a string up to ${this.maxDisplayNameLength} characters.`
      });
      return;
    }
    if (metadata !== void 0 && !isPlainObject(metadata)) {
      connection.send({
        type: "error",
        code: "INVALID_JOIN",
        message: "metadata must be a plain object."
      });
      return;
    }
    if (token !== void 0 && typeof token !== "string") {
      connection.send({
        type: "error",
        code: "INVALID_JOIN",
        message: "token must be a string."
      });
      return;
    }
    if (this.options.authenticate) {
      const result = await this.options.authenticate({
        roomId,
        peerId,
        token,
        displayName,
        metadata
      });
      if (this.disconnectedConnections.has(connection.id)) return;
      const allowed = typeof result === "boolean" ? result : result.allowed;
      if (!allowed) {
        const reason = typeof result === "object" && result.reason ? result.reason : "Authentication failed.";
        connection.send({ type: "error", code: "UNAUTHORIZED", message: reason });
        return;
      }
    }
    if (this.connectionToPeer.has(connection.id)) {
      await this.handleLeave(connection);
      if (this.disconnectedConnections.has(connection.id)) return;
    }
    const iceServers = this.options.getIceServers ? await this.options.getIceServers(roomId, peerId) : void 0;
    if (this.disconnectedConnections.has(connection.id)) return;
    let room = this.rooms.get(roomId);
    const existingPeer = room?.get(peerId);
    if (existingPeer && existingPeer.connection.id !== connection.id) {
      if (!this.options.allowPeerIdTakeover) {
        connection.send({
          type: "error",
          code: "PEER_ID_IN_USE",
          message: `Peer "${peerId}" is already connected in room "${roomId}".`
        });
        return;
      }
      this.connectionToPeer.delete(existingPeer.connection.id);
      room?.delete(peerId);
      existingPeer.connection.send({
        type: "error",
        code: "SESSION_REPLACED",
        message: "Your session was replaced by a newer connection."
      });
      existingPeer.connection.close?.(4001, "Session replaced");
      await this.options.sfu?.onPeerLeft?.(roomId, peerId);
      this.options.onPeerLeft?.(roomId, peerId);
      if (this.disconnectedConnections.has(connection.id)) {
        await this.cleanupRoomIfEmpty(roomId);
        return;
      }
      room = this.rooms.get(roomId);
    }
    const currentSize = room ? room.size : 0;
    const isReplacingSelf = Boolean(room?.has(peerId));
    if (this.options.maxPeersPerRoom !== void 0 && !isReplacingSelf && currentSize >= this.options.maxPeersPerRoom) {
      connection.send({
        type: "error",
        code: "ROOM_FULL",
        message: `Room "${roomId}" has reached capacity (${this.options.maxPeersPerRoom}).`
      });
      return;
    }
    const isNewRoom = !room;
    if (!room) {
      room = /* @__PURE__ */ new Map();
      this.rooms.set(roomId, room);
      try {
        const sfuRoomCfg = await this.options.sfu?.onRoomCreated?.(roomId);
        if (sfuRoomCfg) {
          this.roomSfuConfigs.set(roomId, sfuRoomCfg);
        }
      } catch (err) {
        if (room.size === 0) {
          this.rooms.delete(roomId);
          this.roomSfuConfigs.delete(roomId);
        }
        throw err;
      }
      if (this.disconnectedConnections.has(connection.id)) {
        await this.cleanupRoomIfEmpty(roomId);
        return;
      }
      this.options.onRoomCreated?.(roomId);
    }
    let peerSfuCfg;
    try {
      peerSfuCfg = await this.options.sfu?.onPeerJoined?.(roomId, peerId);
    } catch (err) {
      if (isNewRoom) {
        await this.cleanupRoomIfEmpty(roomId);
      }
      throw err;
    }
    if (this.disconnectedConnections.has(connection.id)) {
      await this.options.sfu?.onPeerLeft?.(roomId, peerId);
      await this.cleanupRoomIfEmpty(roomId);
      return;
    }
    const activeRoom = this.rooms.get(roomId) ?? room;
    if (!this.rooms.has(roomId)) {
      this.rooms.set(roomId, activeRoom);
    }
    const racedPeer = activeRoom.get(peerId);
    if (racedPeer && racedPeer.connection.id !== connection.id && !this.options.allowPeerIdTakeover) {
      await this.options.sfu?.onPeerLeft?.(roomId, peerId);
      connection.send({
        type: "error",
        code: "PEER_ID_IN_USE",
        message: `Peer "${peerId}" is already connected in room "${roomId}".`
      });
      return;
    }
    if (this.options.maxPeersPerRoom !== void 0 && !activeRoom.has(peerId) && activeRoom.size >= this.options.maxPeersPerRoom) {
      await this.options.sfu?.onPeerLeft?.(roomId, peerId);
      connection.send({
        type: "error",
        code: "ROOM_FULL",
        message: `Room "${roomId}" has reached capacity (${this.options.maxPeersPerRoom}).`
      });
      return;
    }
    const existingParticipants = Array.from(activeRoom.values()).filter((p) => p.id !== peerId).map(toParticipantInfo);
    const peer = {
      id: peerId,
      roomId,
      displayName,
      metadata: metadata ? sanitizeMetadata(metadata) : void 0,
      audioEnabled: true,
      videoEnabled: true,
      connection
    };
    activeRoom.set(peerId, peer);
    this.connectionToPeer.set(connection.id, { roomId, peerId });
    const mergedSfuConfig = this.roomSfuConfigs.has(roomId) || peerSfuCfg ? { ...this.roomSfuConfigs.get(roomId) ?? {}, ...peerSfuCfg ?? {} } : void 0;
    connection.send({
      type: "joined",
      roomId,
      peerId,
      participants: existingParticipants,
      iceServers,
      sfuConfig: mergedSfuConfig
    });
    const participantInfo = toParticipantInfo(peer);
    this.broadcastToRoom(
      roomId,
      {
        type: "peer-joined",
        roomId,
        participant: participantInfo
      },
      peerId
    );
    this.options.onPeerJoined?.(roomId, participantInfo);
  }
  async handleLeave(connection) {
    const binding = this.connectionToPeer.get(connection.id);
    if (!binding) return;
    this.connectionToPeer.delete(connection.id);
    const { roomId, peerId } = binding;
    const room = this.rooms.get(roomId);
    if (!room) return;
    const current = room.get(peerId);
    if (current && current.connection.id === connection.id) {
      room.delete(peerId);
      await this.options.sfu?.onPeerLeft?.(roomId, peerId);
      this.broadcastToRoom(roomId, {
        type: "peer-left",
        roomId,
        peerId
      });
      this.options.onPeerLeft?.(roomId, peerId);
    }
    await this.cleanupRoomIfEmpty(roomId);
  }
  async cleanupRoomIfEmpty(roomId) {
    const room = this.rooms.get(roomId);
    if (!room || room.size > 0) return;
    this.rooms.delete(roomId);
    this.roomSfuConfigs.delete(roomId);
    await this.options.sfu?.onRoomClosed?.(roomId);
    this.options.onRoomEmpty?.(roomId);
  }
  relayDirectMessage(connection, message) {
    const binding = this.connectionToPeer.get(connection.id);
    if (!binding || binding.roomId !== message.roomId) {
      connection.send({
        type: "error",
        code: "NOT_IN_ROOM",
        message: "Join a room before sending peer signals."
      });
      return;
    }
    if (!this.isValidIdentifier(message.to)) {
      connection.send({
        type: "error",
        code: "INVALID_SIGNAL",
        message: "Target peer ID `to` is invalid."
      });
      return;
    }
    if ((message.type === "offer" || message.type === "answer") && (!isPlainObject(message.sdp) || typeof message.sdp.type !== "string")) {
      connection.send({
        type: "error",
        code: "INVALID_SIGNAL",
        message: "Session description `sdp` is invalid."
      });
      return;
    }
    if (message.type === "ice-candidate" && !isPlainObject(message.candidate)) {
      connection.send({
        type: "error",
        code: "INVALID_SIGNAL",
        message: "ICE candidate payload is invalid."
      });
      return;
    }
    const room = this.rooms.get(binding.roomId);
    const target = room?.get(message.to);
    if (!target) return;
    target.connection.send({
      ...message,
      roomId: binding.roomId,
      from: binding.peerId
    });
  }
  handleMediaState(connection, message) {
    const binding = this.connectionToPeer.get(connection.id);
    if (!binding) return;
    if (typeof message.audioEnabled !== "boolean" || typeof message.videoEnabled !== "boolean") {
      connection.send({
        type: "error",
        code: "INVALID_SIGNAL",
        message: "audioEnabled and videoEnabled must be booleans."
      });
      return;
    }
    const room = this.rooms.get(binding.roomId);
    const peer = room?.get(binding.peerId);
    if (!peer) return;
    peer.audioEnabled = message.audioEnabled;
    peer.videoEnabled = message.videoEnabled;
    this.broadcastToRoom(
      binding.roomId,
      {
        type: "media-state",
        roomId: binding.roomId,
        peerId: binding.peerId,
        audioEnabled: message.audioEnabled,
        videoEnabled: message.videoEnabled
      },
      binding.peerId
    );
  }
  async handleSfuSignal(connection, message) {
    const binding = this.connectionToPeer.get(connection.id);
    if (!binding) {
      connection.send({
        type: "error",
        code: "NOT_IN_ROOM",
        message: "Join a room before sending SFU signals."
      });
      return;
    }
    if (typeof message.action !== "string" || message.action.length === 0 || message.action.length > 128) {
      connection.send({
        type: "error",
        code: "INVALID_SIGNAL",
        message: "SFU signal action must be a non-empty string."
      });
      return;
    }
    if (!this.options.sfu) {
      connection.send({
        type: "error",
        code: "SFU_NOT_CONFIGURED",
        message: "This signaling server does not have an SFU adapter configured."
      });
      return;
    }
    const { roomId, peerId } = binding;
    await this.options.sfu.onSfuSignal({
      roomId,
      from: peerId,
      to: typeof message.to === "string" ? message.to : void 0,
      action: message.action,
      payload: message.payload,
      sendToPeer: (targetPeerId, action, payload) => {
        const target = this.rooms.get(roomId)?.get(targetPeerId);
        target?.connection.send({
          type: "sfu-signal",
          roomId,
          from: "server",
          to: targetPeerId,
          action,
          payload
        });
      },
      broadcastToRoom: (action, payload, excludePeerId) => {
        this.broadcastToRoom(
          roomId,
          {
            type: "sfu-signal",
            roomId,
            from: "server",
            action,
            payload
          },
          excludePeerId
        );
      }
    });
  }
  broadcastToRoom(roomId, message, excludePeerId) {
    const room = this.rooms.get(roomId);
    if (!room) return;
    for (const peer of room.values()) {
      if (excludePeerId && peer.id === excludePeerId) continue;
      peer.connection.send(message);
    }
  }
};
function isPlainObject(value) {
  if (typeof value !== "object" || value === null || Array.isArray(value)) return false;
  const proto = Object.getPrototypeOf(value);
  return proto === Object.prototype || proto === null;
}
function sanitizeMetadata(input, depth = 0) {
  if (depth > 8) return {};
  const clean = {};
  for (const [key, val] of Object.entries(input)) {
    if (FORBIDDEN_KEYS.has(key)) continue;
    if (isPlainObject(val)) {
      clean[key] = sanitizeMetadata(val, depth + 1);
    } else if (Array.isArray(val)) {
      clean[key] = val.map(
        (item) => isPlainObject(item) ? sanitizeMetadata(item, depth + 1) : item
      );
    } else {
      clean[key] = val;
    }
  }
  return clean;
}
function toParticipantInfo(peer) {
  return {
    id: peer.id,
    displayName: peer.displayName,
    metadata: peer.metadata,
    audioEnabled: peer.audioEnabled,
    videoEnabled: peer.videoEnabled
  };
}

// src/WebSocketSignalingServer.ts
var import_node_crypto = require("crypto");
var import_ws = require("ws");
var WebSocketSignalingServer = class {
  engine;
  wss;
  heartbeatTimer = null;
  constructor(options = {}) {
    this.engine = options.engine ?? new SignalingEngine(options);
    const maxPayload = options.maxPayload ?? 64 * 1024;
    const maxMessagesPerSecond = options.maxMessagesPerSecond ?? 60;
    const heartbeatIntervalMs = options.heartbeatIntervalMs ?? 3e4;
    this.wss = new import_ws.WebSocketServer({
      port: options.server ? void 0 : options.port,
      host: options.server ? void 0 : options.host,
      server: options.server,
      path: options.path,
      maxPayload
    });
    if (heartbeatIntervalMs > 0) {
      this.heartbeatTimer = setInterval(() => {
        for (const rawSocket of this.wss.clients) {
          const socket = rawSocket;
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
    this.wss.on("connection", (rawSocket) => {
      const ws = rawSocket;
      ws.isAlive = true;
      let windowStart = Date.now();
      let messageCount = 0;
      const connection = {
        id: (0, import_node_crypto.randomUUID)(),
        send(message) {
          if (ws.readyState === import_ws.WebSocket.OPEN) {
            ws.send(JSON.stringify(message));
          }
        },
        close(code, reason) {
          ws.close(code, reason);
        }
      };
      ws.on("pong", () => {
        ws.isAlive = true;
      });
      ws.on("message", (data) => {
        ws.isAlive = true;
        if (maxMessagesPerSecond > 0) {
          const now = Date.now();
          if (now - windowStart >= 1e3) {
            windowStart = now;
            messageCount = 0;
          }
          messageCount += 1;
          if (messageCount > maxMessagesPerSecond) {
            if (messageCount === maxMessagesPerSecond + 1) {
              connection.send({
                type: "error",
                code: "RATE_LIMITED",
                message: "Too many signaling messages. Please slow down."
              });
            }
            return;
          }
        }
        try {
          const text = typeof data === "string" ? data : data.toString("utf8");
          const parsed = JSON.parse(text);
          void this.engine.handleMessage(connection, parsed);
        } catch {
          connection.send({
            type: "error",
            code: "INVALID_JSON",
            message: "Signaling payload must be valid JSON."
          });
        }
      });
      ws.on("close", () => {
        void this.engine.handleDisconnect(connection);
      });
      ws.on("error", () => {
        void this.engine.handleDisconnect(connection);
      });
    });
  }
  get address() {
    return this.wss.address();
  }
  close() {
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
};
// Annotate the CommonJS export names for ESM import in node:
0 && (module.exports = {
  SignalingEngine,
  WebSocketSignalingServer
});
//# sourceMappingURL=index.js.map