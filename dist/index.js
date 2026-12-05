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
var SignalingEngine = class {
  constructor(options = {}) {
    this.options = options;
  }
  options;
  rooms = /* @__PURE__ */ new Map();
  connectionToPeer = /* @__PURE__ */ new Map();
  roomSfuConfigs = /* @__PURE__ */ new Map();
  getRoomIds() {
    return Array.from(this.rooms.keys());
  }
  getRoomPeers(roomId) {
    const room = this.rooms.get(roomId);
    if (!room) return [];
    return Array.from(room.values()).map(toParticipantInfo);
  }
  async handleMessage(connection, message) {
    switch (message.type) {
      case "ping":
        connection.send({ type: "pong", timestamp: message.timestamp ?? Date.now() });
        return;
      case "pong":
        return;
      case "join":
        await this.handleJoin(connection, message);
        return;
      case "leave":
        await this.handleLeave(connection);
        return;
      case "offer":
      case "answer":
      case "ice-candidate":
        this.relayDirectMessage(connection, message);
        return;
      case "media-state":
        this.handleMediaState(connection, message);
        return;
      case "sfu-signal":
        await this.handleSfuSignal(connection, message);
        return;
      default:
        connection.send({
          type: "error",
          code: "UNSUPPORTED_MESSAGE",
          message: `Unsupported signal type.`
        });
    }
  }
  async handleDisconnect(connection) {
    await this.handleLeave(connection);
  }
  async handleJoin(connection, message) {
    const { roomId, peerId, displayName, metadata, token } = message;
    if (!roomId || !peerId) {
      connection.send({
        type: "error",
        code: "INVALID_JOIN",
        message: "Both roomId and peerId are required."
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
      const allowed = typeof result === "boolean" ? result : result.allowed;
      if (!allowed) {
        const reason = typeof result === "object" && result.reason ? result.reason : "Authentication failed.";
        connection.send({ type: "error", code: "UNAUTHORIZED", message: reason });
        return;
      }
    }
    if (this.connectionToPeer.has(connection.id)) {
      await this.handleLeave(connection);
    }
    let room = this.rooms.get(roomId);
    const isNewRoom = !room;
    if (!room) {
      room = /* @__PURE__ */ new Map();
      this.rooms.set(roomId, room);
      const sfuRoomCfg = await this.options.sfu?.onRoomCreated?.(roomId);
      if (sfuRoomCfg) {
        this.roomSfuConfigs.set(roomId, sfuRoomCfg);
      }
      this.options.onRoomCreated?.(roomId);
    }
    if (this.options.maxPeersPerRoom !== void 0 && !room.has(peerId) && room.size >= this.options.maxPeersPerRoom) {
      if (isNewRoom) {
        this.rooms.delete(roomId);
      }
      connection.send({
        type: "error",
        code: "ROOM_FULL",
        message: `Room "${roomId}" has reached capacity (${this.options.maxPeersPerRoom}).`
      });
      return;
    }
    const existingParticipants = Array.from(room.values()).filter((p) => p.id !== peerId).map(toParticipantInfo);
    const peer = {
      id: peerId,
      roomId,
      displayName,
      metadata,
      audioEnabled: true,
      videoEnabled: true,
      connection
    };
    room.set(peerId, peer);
    this.connectionToPeer.set(connection.id, { roomId, peerId });
    const iceServers = this.options.getIceServers ? await this.options.getIceServers(roomId, peerId) : void 0;
    const peerSfuCfg = await this.options.sfu?.onPeerJoined?.(roomId, peerId);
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
    if (room.size === 0) {
      this.rooms.delete(roomId);
      this.roomSfuConfigs.delete(roomId);
      await this.options.sfu?.onRoomClosed?.(roomId);
      this.options.onRoomEmpty?.(roomId);
    }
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
    const room = this.rooms.get(binding.roomId);
    const target = room?.get(message.to);
    if (!target) return;
    target.connection.send({
      ...message,
      from: binding.peerId
    });
  }
  handleMediaState(connection, message) {
    const binding = this.connectionToPeer.get(connection.id);
    if (!binding) return;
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
      to: message.to,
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
  constructor(options = {}) {
    this.engine = options.engine ?? new SignalingEngine(options);
    this.wss = new import_ws.WebSocketServer({
      port: options.server ? void 0 : options.port,
      host: options.server ? void 0 : options.host,
      server: options.server,
      path: options.path
    });
    this.wss.on("connection", (ws) => {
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
      ws.on("message", (data) => {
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