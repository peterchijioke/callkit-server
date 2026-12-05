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
  onRoomCreated?(roomId: string): Promise<Record<string, unknown> | void> | Record<string, unknown> | void;
  onRoomClosed?(roomId: string): Promise<void> | void;
  onPeerJoined?(roomId: string, peerId: string): Promise<Record<string, unknown> | void> | Record<string, unknown> | void;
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
  /** Lifecycle hooks */
  onRoomCreated?: (roomId: string) => void;
  onRoomEmpty?: (roomId: string) => void;
  onPeerJoined?: (roomId: string, peer: RemoteParticipantInfo) => void;
  onPeerLeft?: (roomId: string, peerId: string) => void;
}

/**
 * Transport-agnostic WebRTC signaling & room state engine.
 * Use directly with Socket.IO, Fastify, uWebSockets, or via `WebSocketSignalingServer`.
 */
export class SignalingEngine {
  private rooms = new Map<string, Map<string, RoomPeer>>();
  private connectionToPeer = new Map<string, { roomId: string; peerId: string }>();
  private roomSfuConfigs = new Map<string, Record<string, unknown>>();

  constructor(private readonly options: SignalingEngineOptions = {}) {}

  getRoomIds(): string[] {
    return Array.from(this.rooms.keys());
  }

  getRoomPeers(roomId: string): RemoteParticipantInfo[] {
    const room = this.rooms.get(roomId);
    if (!room) return [];
    return Array.from(room.values()).map(toParticipantInfo);
  }

  async handleMessage(connection: ClientConnection, message: SignalMessage): Promise<void> {
    switch (message.type) {
      case 'ping':
        connection.send({ type: 'pong', timestamp: message.timestamp ?? Date.now() });
        return;
      case 'pong':
        return;
      case 'join':
        await this.handleJoin(connection, message);
        return;
      case 'leave':
        await this.handleLeave(connection);
        return;
      case 'offer':
      case 'answer':
      case 'ice-candidate':
        this.relayDirectMessage(connection, message);
        return;
      case 'media-state':
        this.handleMediaState(connection, message);
        return;
      case 'sfu-signal':
        await this.handleSfuSignal(connection, message);
        return;
      default:
        connection.send({
          type: 'error',
          code: 'UNSUPPORTED_MESSAGE',
          message: `Unsupported signal type.`,
        });
    }
  }

  async handleDisconnect(connection: ClientConnection): Promise<void> {
    await this.handleLeave(connection);
  }

  private async handleJoin(
    connection: ClientConnection,
    message: Extract<SignalMessage, { type: 'join' }>
  ): Promise<void> {
    const { roomId, peerId, displayName, metadata, token } = message;

    if (!roomId || !peerId) {
      connection.send({
        type: 'error',
        code: 'INVALID_JOIN',
        message: 'Both roomId and peerId are required.',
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
    }

    let room = this.rooms.get(roomId);
    const isNewRoom = !room;
    if (!room) {
      room = new Map();
      this.rooms.set(roomId, room);
      const sfuRoomCfg = await this.options.sfu?.onRoomCreated?.(roomId);
      if (sfuRoomCfg) {
        this.roomSfuConfigs.set(roomId, sfuRoomCfg);
      }
      this.options.onRoomCreated?.(roomId);
    }

    if (
      this.options.maxPeersPerRoom !== undefined &&
      !room.has(peerId) &&
      room.size >= this.options.maxPeersPerRoom
    ) {
      if (isNewRoom) {
        this.rooms.delete(roomId);
      }
      connection.send({
        type: 'error',
        code: 'ROOM_FULL',
        message: `Room "${roomId}" has reached capacity (${this.options.maxPeersPerRoom}).`,
      });
      return;
    }

    const existingParticipants = Array.from(room.values())
      .filter((p) => p.id !== peerId)
      .map(toParticipantInfo);

    const peer: RoomPeer = {
      id: peerId,
      roomId,
      displayName,
      metadata,
      audioEnabled: true,
      videoEnabled: true,
      connection,
    };

    room.set(peerId, peer);
    this.connectionToPeer.set(connection.id, { roomId, peerId });

    const iceServers = this.options.getIceServers
      ? await this.options.getIceServers(roomId, peerId)
      : undefined;

    const peerSfuCfg = await this.options.sfu?.onPeerJoined?.(roomId, peerId);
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

    if (room.size === 0) {
      this.rooms.delete(roomId);
      this.roomSfuConfigs.delete(roomId);
      await this.options.sfu?.onRoomClosed?.(roomId);
      this.options.onRoomEmpty?.(roomId);
    }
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

    const room = this.rooms.get(binding.roomId);
    const target = room?.get(message.to);
    if (!target) return;

    // Enforce authenticated sender ID
    target.connection.send({
      ...message,
      from: binding.peerId,
    });
  }

  private handleMediaState(
    connection: ClientConnection,
    message: Extract<SignalMessage, { type: 'media-state' }>
  ): void {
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
      to: message.to,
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

function toParticipantInfo(peer: RoomPeer): RemoteParticipantInfo {
  return {
    id: peer.id,
    displayName: peer.displayName,
    metadata: peer.metadata,
    audioEnabled: peer.audioEnabled,
    videoEnabled: peer.videoEnabled,
  };
}
