import type { IceServerConfig, RemoteParticipantInfo, SignalMessage } from './protocol';

/**
 * Transport-agnostic representation of a connected client socket/channel.
 */
export interface ClientConnection {
  readonly id: string;
  send(message: SignalMessage): void;
  close?(code?: number, reason?: string): void;
}

export interface RoomPeer {
  id: string;
  roomId: string;
  displayName?: string;
  metadata?: Record<string, unknown>;
  audioEnabled: boolean;
  videoEnabled: boolean;
  connection: ClientConnection;
}

export interface AuthContext {
  roomId: string;
  peerId: string;
  token?: string;
  displayName?: string;
  metadata?: Record<string, unknown>;
}

export type AuthResult = boolean | { allowed: boolean; reason?: string };

/**
 * Plug-in interface for server-side SFU orchestration (e.g. mediasoup, LiveKit, Janus).
 */
export interface SfuServerAdapter {
  onRoomCreated?(
    roomId: string
  ): Promise<Record<string, unknown> | void> | Record<string, unknown> | void;
  onRoomClosed?(roomId: string): Promise<void> | void;
  onPeerJoined?(
    roomId: string,
    peerId: string
  ): Promise<Record<string, unknown> | void> | Record<string, unknown> | void;
  onPeerLeft?(roomId: string, peerId: string): Promise<void> | void;
  onSfuSignal(params: {
    roomId: string;
    from: string;
    to?: string;
    action: string;
    payload: unknown;
    sendToPeer: (peerId: string, action: string, payload: unknown) => void;
    broadcastToRoom: (action: string, payload: unknown, excludePeerId?: string) => void;
  }): Promise<void> | void;
}

export interface SignalingEngineOptions {
  /** Optional auth validator called on every `join` request. */
  authenticate?: (ctx: AuthContext) => Promise<AuthResult> | AuthResult;
  /** Optional ICE/TURN server provider (can return dynamic TURN credentials per peer). */
  getIceServers?: (roomId: string, peerId: string) => Promise<IceServerConfig[]> | IceServerConfig[];
  /** Optional server-side SFU orchestrator. */
  sfu?: SfuServerAdapter;
  /** Maximum participants per room. Omit for unlimited. */
  maxPeersPerRoom?: number;
  /**
   * When `false` (default), a second connection cannot hijack an active `peerId` in the same room.
   * When `true`, the previous connection for that `peerId` is cleanly evicted and closed.
   */
  allowPeerIdTakeover?: boolean;
  /** Maximum length for `roomId` and `peerId`. Defaults to `128`. */
  maxIdLength?: number;
  /** Maximum length for `displayName`. Defaults to `128`. */
  maxDisplayNameLength?: number;
  /** Server-side error handler for logging unexpected exceptions in hooks/SFU adapters. */
  onError?: (error: Error, context: { connectionId: string; type?: string }) => void;
  /** Lifecycle hooks */
  onRoomCreated?: (roomId: string) => void;
  onRoomEmpty?: (roomId: string) => void;
  onPeerJoined?: (roomId: string, peer: RemoteParticipantInfo) => void;
  onPeerLeft?: (roomId: string, peerId: string) => void;
}

const VALID_ID_REGEX = /^[^\s\x00-\x1f\x7f]+$/;
const FORBIDDEN_KEYS = new Set(['__proto__', 'constructor', 'prototype']);

/**
 * Transport-agnostic WebRTC signaling & room state engine.
 * Use directly with Socket.IO, Fastify, uWebSockets, or via `WebSocketSignalingServer`.
 */
export class SignalingEngine {
  private rooms = new Map<string, Map<string, RoomPeer>>();
  private connectionToPeer = new Map<string, { roomId: string; peerId: string }>();
  private roomSfuConfigs = new Map<string, Record<string, unknown>>();
  /** Serializes async operations per connection so `join`, signals, and `disconnect` never race. */
  private connectionQueues = new Map<string, Promise<void>>();
  private disconnectedConnections = new Set<string>();
  private readonly maxIdLength: number;
  private readonly maxDisplayNameLength: number;

  constructor(private readonly options: SignalingEngineOptions = {}) {
    this.maxIdLength = options.maxIdLength ?? 128;
    this.maxDisplayNameLength = options.maxDisplayNameLength ?? 128;
  }

  getRoomIds(): string[] {
    return Array.from(this.rooms.keys());
  }

  getRoomPeers(roomId: string): RemoteParticipantInfo[] {
    const room = this.rooms.get(roomId);
    if (!room) return [];
    return Array.from(room.values()).map(toParticipantInfo);
  }

  handleMessage(connection: ClientConnection, message: unknown): Promise<void> {
    if (this.disconnectedConnections.has(connection.id)) {
      return Promise.resolve();
    }
    return this.enqueueForConnection(connection.id, () =>
      this.processMessage(connection, message)
    );
  }

  private async processMessage(connection: ClientConnection, message: unknown): Promise<void> {
    if (this.disconnectedConnections.has(connection.id)) return;

    if (!isPlainObject(message) || typeof message.type !== 'string') {
      connection.send({
        type: 'error',
        code: 'INVALID_MESSAGE',
        message: 'Signal message must be a JSON object with a string `type`.',
      });
      return;
    }

    const msg = message as SignalMessage;

    try {
      switch (msg.type) {
        case 'ping':
          connection.send({
            type: 'pong',
            timestamp: typeof msg.timestamp === 'number' ? msg.timestamp : Date.now(),
          });
          return;
        case 'pong':
          return;
        case 'join':
          await this.handleJoin(connection, msg);
          return;
        case 'leave':
          await this.handleLeave(connection);
          return;
        case 'offer':
        case 'answer':
        case 'ice-candidate':
          this.relayDirectMessage(connection, msg);
          return;
        case 'media-state':
          this.handleMediaState(connection, msg);
          return;
        case 'sfu-signal':
          await this.handleSfuSignal(connection, msg);
          return;
        default:
          connection.send({
            type: 'error',
            code: 'UNSUPPORTED_MESSAGE',
            message: 'Unsupported signal type.',
          });
      }
    } catch (err) {
      const error = err instanceof Error ? err : new Error(String(err));
      this.options.onError?.(error, { connectionId: connection.id, type: msg.type });
      // Never leak internal stack traces or error details to untrusted clients
      connection.send({
        type: 'error',
        code: 'INTERNAL_ERROR',
        message: 'An internal server error occurred while processing the signal.',
      });
    }
  }

  handleDisconnect(connection: ClientConnection): Promise<void> {
    this.disconnectedConnections.add(connection.id);
    return this.enqueueForConnection(connection.id, async () => {
      try {
        await this.handleLeave(connection);
      } catch (err) {
        const error = err instanceof Error ? err : new Error(String(err));
        this.options.onError?.(error, { connectionId: connection.id, type: 'disconnect' });
      } finally {
        this.disconnectedConnections.delete(connection.id);
      }
    });
  }

  private enqueueForConnection(connectionId: string, task: () => Promise<void>): Promise<void> {
    const prev = this.connectionQueues.get(connectionId) ?? Promise.resolve();
    const run = prev.then(task);
    const tracked = run.catch(() => {}).finally(() => {
      if (this.connectionQueues.get(connectionId) === tracked) {
        this.connectionQueues.delete(connectionId);
      }
    });
    this.connectionQueues.set(connectionId, tracked);
    return run;
  }

  private isValidIdentifier(value: unknown): value is string {
    return (
      typeof value === 'string' &&
      value.length > 0 &&
      value.length <= this.maxIdLength &&
      VALID_ID_REGEX.test(value) &&
      !FORBIDDEN_KEYS.has(value)
    );
  }

  private async handleJoin(
    connection: ClientConnection,
    message: Extract<SignalMessage, { type: 'join' }>
  ): Promise<void> {
    const { roomId, peerId, displayName, metadata, token } = message;

    if (!this.isValidIdentifier(roomId) || !this.isValidIdentifier(peerId)) {
      connection.send({
        type: 'error',
        code: 'INVALID_JOIN',
        message: `roomId and peerId must be non-empty strings (1-${this.maxIdLength} chars, no whitespace).`,
      });
      return;
    }

    if (
      displayName !== undefined &&
      (typeof displayName !== 'string' || displayName.length > this.maxDisplayNameLength)
    ) {
      connection.send({
        type: 'error',
        code: 'INVALID_JOIN',
        message: `displayName must be a string up to ${this.maxDisplayNameLength} characters.`,
      });
      return;
    }

    if (metadata !== undefined && !isPlainObject(metadata)) {
      connection.send({
        type: 'error',
        code: 'INVALID_JOIN',
        message: 'metadata must be a plain object.',
      });
      return;
    }

    if (token !== undefined && typeof token !== 'string') {
      connection.send({
        type: 'error',
        code: 'INVALID_JOIN',
        message: 'token must be a string.',
      });
      return;
    }

    if (this.options.authenticate) {
      const result = await this.options.authenticate({
        roomId,
        peerId,
        token,
        displayName,
        metadata,
      });
      if (this.disconnectedConnections.has(connection.id)) return;
      const allowed = typeof result === 'boolean' ? result : result.allowed;
      if (!allowed) {
        const reason =
          typeof result === 'object' && result.reason ? result.reason : 'Authentication failed.';
        connection.send({ type: 'error', code: 'UNAUTHORIZED', message: reason });
        return;
      }
    }

    // If this connection was already in another room, remove it first.
    if (this.connectionToPeer.has(connection.id)) {
      await this.handleLeave(connection);
      if (this.disconnectedConnections.has(connection.id)) return;
    }

    // Fetch ICE servers before mutating room state so failures or disconnects leave no ghost peer.
    const iceServers = this.options.getIceServers
      ? await this.options.getIceServers(roomId, peerId)
      : undefined;
    if (this.disconnectedConnections.has(connection.id)) return;

    let room = this.rooms.get(roomId);
    const existingPeer = room?.get(peerId);

    // Prevent peerId hijacking unless explicitly enabled
    if (existingPeer && existingPeer.connection.id !== connection.id) {
      if (!this.options.allowPeerIdTakeover) {
        connection.send({
          type: 'error',
          code: 'PEER_ID_IN_USE',
          message: `Peer "${peerId}" is already connected in room "${roomId}".`,
        });
        return;
      }
      // Evict the previous connection cleanly
      this.connectionToPeer.delete(existingPeer.connection.id);
      room?.delete(peerId);
      existingPeer.connection.send({
        type: 'error',
        code: 'SESSION_REPLACED',
        message: 'Your session was replaced by a newer connection.',
      });
      existingPeer.connection.close?.(4001, 'Session replaced');
      await this.options.sfu?.onPeerLeft?.(roomId, peerId);
      this.options.onPeerLeft?.(roomId, peerId);
      if (this.disconnectedConnections.has(connection.id)) {
        await this.cleanupRoomIfEmpty(roomId);
        return;
      }
      // Re-fetch room reference in case another disconnect cleaned it up during await
      room = this.rooms.get(roomId);
    }

    const currentSize = room ? room.size : 0;
    const isReplacingSelf = Boolean(room?.has(peerId));
    if (
      this.options.maxPeersPerRoom !== undefined &&
      !isReplacingSelf &&
      currentSize >= this.options.maxPeersPerRoom
    ) {
      connection.send({
        type: 'error',
        code: 'ROOM_FULL',
        message: `Room "${roomId}" has reached capacity (${this.options.maxPeersPerRoom}).`,
      });
      return;
    }

    const isNewRoom = !room;
    if (!room) {
      room = new Map();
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

    let peerSfuCfg: Record<string, unknown> | void;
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

    // Re-check room capacity and peerId uniqueness after async SFU hooks
    const activeRoom = this.rooms.get(roomId) ?? room;
    if (!this.rooms.has(roomId)) {
      this.rooms.set(roomId, activeRoom);
    }
    const racedPeer = activeRoom.get(peerId);
    if (racedPeer && racedPeer.connection.id !== connection.id && !this.options.allowPeerIdTakeover) {
      await this.options.sfu?.onPeerLeft?.(roomId, peerId);
      connection.send({
        type: 'error',
        code: 'PEER_ID_IN_USE',
        message: `Peer "${peerId}" is already connected in room "${roomId}".`,
      });
      return;
    }
    if (
      this.options.maxPeersPerRoom !== undefined &&
      !activeRoom.has(peerId) &&
      activeRoom.size >= this.options.maxPeersPerRoom
    ) {
      await this.options.sfu?.onPeerLeft?.(roomId, peerId);
      connection.send({
        type: 'error',
        code: 'ROOM_FULL',
        message: `Room "${roomId}" has reached capacity (${this.options.maxPeersPerRoom}).`,
      });
      return;
    }

    const existingParticipants = Array.from(activeRoom.values())
      .filter((p) => p.id !== peerId)
      .map(toParticipantInfo);

    const peer: RoomPeer = {
      id: peerId,
      roomId,
      displayName,
      metadata: metadata ? sanitizeMetadata(metadata) : undefined,
      audioEnabled: true,
      videoEnabled: true,
      connection,
    };

    activeRoom.set(peerId, peer);
    this.connectionToPeer.set(connection.id, { roomId, peerId });

    const mergedSfuConfig =
      this.roomSfuConfigs.has(roomId) || peerSfuCfg
        ? { ...(this.roomSfuConfigs.get(roomId) ?? {}), ...(peerSfuCfg ?? {}) }
        : undefined;

    connection.send({
      type: 'joined',
      roomId,
      peerId,
      participants: existingParticipants,
      iceServers,
      sfuConfig: mergedSfuConfig,
    });

    const participantInfo = toParticipantInfo(peer);
    this.broadcastToRoom(
      roomId,
      {
        type: 'peer-joined',
        roomId,
        participant: participantInfo,
      },
      peerId
    );

    this.options.onPeerJoined?.(roomId, participantInfo);
  }

  private async handleLeave(connection: ClientConnection): Promise<void> {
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
        type: 'peer-left',
        roomId,
        peerId,
      });

      this.options.onPeerLeft?.(roomId, peerId);
    }

    await this.cleanupRoomIfEmpty(roomId);
  }

  private async cleanupRoomIfEmpty(roomId: string): Promise<void> {
    const room = this.rooms.get(roomId);
    if (!room || room.size > 0) return;
    this.rooms.delete(roomId);
    this.roomSfuConfigs.delete(roomId);
    await this.options.sfu?.onRoomClosed?.(roomId);
    this.options.onRoomEmpty?.(roomId);
  }

  private relayDirectMessage(
    connection: ClientConnection,
    message: Extract<SignalMessage, { type: 'offer' | 'answer' | 'ice-candidate' }>
  ): void {
    const binding = this.connectionToPeer.get(connection.id);
    if (!binding || binding.roomId !== message.roomId) {
      connection.send({
        type: 'error',
        code: 'NOT_IN_ROOM',
        message: 'Join a room before sending peer signals.',
      });
      return;
    }

    if (!this.isValidIdentifier(message.to)) {
      connection.send({
        type: 'error',
        code: 'INVALID_SIGNAL',
        message: 'Target peer ID `to` is invalid.',
      });
      return;
    }

    if (
      (message.type === 'offer' || message.type === 'answer') &&
      (!isPlainObject(message.sdp) || typeof message.sdp.type !== 'string')
    ) {
      connection.send({
        type: 'error',
        code: 'INVALID_SIGNAL',
        message: 'Session description `sdp` is invalid.',
      });
      return;
    }

    if (message.type === 'ice-candidate' && !isPlainObject(message.candidate)) {
      connection.send({
        type: 'error',
        code: 'INVALID_SIGNAL',
        message: 'ICE candidate payload is invalid.',
      });
      return;
    }

    const room = this.rooms.get(binding.roomId);
    const target = room?.get(message.to);
    if (!target) return;

    // Enforce authenticated sender ID & roomId
    target.connection.send({
      ...message,
      roomId: binding.roomId,
      from: binding.peerId,
    });
  }

  private handleMediaState(
    connection: ClientConnection,
    message: Extract<SignalMessage, { type: 'media-state' }>
  ): void {
    const binding = this.connectionToPeer.get(connection.id);
    if (!binding) return;

    if (typeof message.audioEnabled !== 'boolean' || typeof message.videoEnabled !== 'boolean') {
      connection.send({
        type: 'error',
        code: 'INVALID_SIGNAL',
        message: 'audioEnabled and videoEnabled must be booleans.',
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
        type: 'media-state',
        roomId: binding.roomId,
        peerId: binding.peerId,
        audioEnabled: message.audioEnabled,
        videoEnabled: message.videoEnabled,
      },
      binding.peerId
    );
  }

  private async handleSfuSignal(
    connection: ClientConnection,
    message: Extract<SignalMessage, { type: 'sfu-signal' }>
  ): Promise<void> {
    const binding = this.connectionToPeer.get(connection.id);
    if (!binding) {
      connection.send({
        type: 'error',
        code: 'NOT_IN_ROOM',
        message: 'Join a room before sending SFU signals.',
      });
      return;
    }

    if (typeof message.action !== 'string' || message.action.length === 0 || message.action.length > 128) {
      connection.send({
        type: 'error',
        code: 'INVALID_SIGNAL',
        message: 'SFU signal action must be a non-empty string.',
      });
      return;
    }

    if (!this.options.sfu) {
      connection.send({
        type: 'error',
        code: 'SFU_NOT_CONFIGURED',
        message: 'This signaling server does not have an SFU adapter configured.',
      });
      return;
    }

    const { roomId, peerId } = binding;

    await this.options.sfu.onSfuSignal({
      roomId,
      from: peerId,
      to: typeof message.to === 'string' ? message.to : undefined,
      action: message.action,
      payload: message.payload,
      sendToPeer: (targetPeerId, action, payload) => {
        const target = this.rooms.get(roomId)?.get(targetPeerId);
        target?.connection.send({
          type: 'sfu-signal',
          roomId,
          from: 'server',
          to: targetPeerId,
          action,
          payload,
        });
      },
      broadcastToRoom: (action, payload, excludePeerId) => {
        this.broadcastToRoom(
          roomId,
          {
            type: 'sfu-signal',
            roomId,
            from: 'server',
            action,
            payload,
          },
          excludePeerId
        );
      },
    });
  }

  private broadcastToRoom(roomId: string, message: SignalMessage, excludePeerId?: string): void {
    const room = this.rooms.get(roomId);
    if (!room) return;
    for (const peer of room.values()) {
      if (excludePeerId && peer.id === excludePeerId) continue;
      peer.connection.send(message);
    }
  }
}

function isPlainObject(value: unknown): value is Record<string, unknown> {
  if (typeof value !== 'object' || value === null || Array.isArray(value)) return false;
  const proto = Object.getPrototypeOf(value);
  return proto === Object.prototype || proto === null;
}

function sanitizeMetadata(
  input: Record<string, unknown>,
  depth = 0
): Record<string, unknown> {
  if (depth > 8) return {};
  const clean: Record<string, unknown> = {};
  for (const [key, val] of Object.entries(input)) {
    if (FORBIDDEN_KEYS.has(key)) continue;
    if (isPlainObject(val)) {
      clean[key] = sanitizeMetadata(val, depth + 1);
    } else if (Array.isArray(val)) {
      clean[key] = val.map((item) =>
        isPlainObject(item) ? sanitizeMetadata(item, depth + 1) : item
      );
    } else {
      clean[key] = val;
    }
  }
  return clean;
}

function toParticipantInfo(peer: RoomPeer): RemoteParticipantInfo {
  return {
    id: peer.id,
    displayName: peer.displayName,
    metadata: peer.metadata,
    audioEnabled: peer.audioEnabled,
    videoEnabled: peer.videoEnabled,
  };
}
