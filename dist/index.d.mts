import { Server } from 'node:http';
import { Server as Server$1 } from 'node:https';
import { WebSocketServer, WebSocket } from 'ws';

interface IceServerConfig {
    urls: string | string[];
    username?: string;
    credential?: string;
}
interface RemoteParticipantInfo {
    id: string;
    displayName?: string;
    metadata?: Record<string, unknown>;
    audioEnabled?: boolean;
    videoEnabled?: boolean;
}
interface SessionDescriptionInitLike {
    type: 'offer' | 'answer' | 'pranswer' | 'rollback';
    sdp?: string;
}
interface IceCandidateInitLike {
    candidate?: string;
    sdpMid?: string | null;
    sdpMLineIndex?: number | null;
    usernameFragment?: string | null;
}
type SignalMessage = {
    type: 'join';
    roomId: string;
    peerId: string;
    displayName?: string;
    metadata?: Record<string, unknown>;
    token?: string;
} | {
    type: 'joined';
    roomId: string;
    peerId: string;
    participants: RemoteParticipantInfo[];
    iceServers?: IceServerConfig[];
    sfuConfig?: Record<string, unknown>;
} | {
    type: 'leave';
    roomId: string;
    peerId: string;
} | {
    type: 'peer-joined';
    roomId: string;
    participant: RemoteParticipantInfo;
} | {
    type: 'peer-left';
    roomId: string;
    peerId: string;
} | {
    type: 'offer';
    roomId: string;
    from: string;
    to: string;
    sdp: SessionDescriptionInitLike;
} | {
    type: 'answer';
    roomId: string;
    from: string;
    to: string;
    sdp: SessionDescriptionInitLike;
} | {
    type: 'ice-candidate';
    roomId: string;
    from: string;
    to: string;
    candidate: IceCandidateInitLike;
} | {
    type: 'media-state';
    roomId: string;
    peerId: string;
    audioEnabled: boolean;
    videoEnabled: boolean;
} | {
    type: 'sfu-signal';
    roomId: string;
    from: string;
    to?: string;
    action: string;
    payload: unknown;
} | {
    type: 'ping';
    timestamp?: number;
} | {
    type: 'pong';
    timestamp?: number;
} | {
    type: 'error';
    code: string;
    message: string;
};

/**
 * Transport-agnostic representation of a connected client socket/channel.
 */
interface ClientConnection {
    readonly id: string;
    send(message: SignalMessage): void;
    close?(code?: number, reason?: string): void;
}
interface RoomPeer {
    id: string;
    roomId: string;
    displayName?: string;
    metadata?: Record<string, unknown>;
    audioEnabled: boolean;
    videoEnabled: boolean;
    connection: ClientConnection;
}
interface AuthContext {
    roomId: string;
    peerId: string;
    token?: string;
    displayName?: string;
    metadata?: Record<string, unknown>;
}
type AuthResult = boolean | {
    allowed: boolean;
    reason?: string;
};
/**
 * Plug-in interface for server-side SFU orchestration (e.g. mediasoup, LiveKit, Janus).
 */
interface SfuServerAdapter {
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
interface SignalingEngineOptions {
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
declare class SignalingEngine {
    private readonly options;
    private rooms;
    private connectionToPeer;
    private roomSfuConfigs;
    constructor(options?: SignalingEngineOptions);
    getRoomIds(): string[];
    getRoomPeers(roomId: string): RemoteParticipantInfo[];
    handleMessage(connection: ClientConnection, message: SignalMessage): Promise<void>;
    handleDisconnect(connection: ClientConnection): Promise<void>;
    private handleJoin;
    private handleLeave;
    private relayDirectMessage;
    private handleMediaState;
    private handleSfuSignal;
    private broadcastToRoom;
}

interface WebSocketSignalingServerOptions extends SignalingEngineOptions {
    /** Standalone port to listen on (omit if attaching to an existing `server`). */
    port?: number;
    /** Host to bind when running standalone. */
    host?: string;
    /** Existing Node HTTP/HTTPS server (Express, Fastify, Next.js custom server, etc.). */
    server?: Server | Server$1;
    /** WebSocket upgrade path, e.g. `/ws`. */
    path?: string;
    /** Optional custom SignalingEngine instance. */
    engine?: SignalingEngine;
}
declare class WebSocketSignalingServer {
    readonly engine: SignalingEngine;
    readonly wss: WebSocketServer;
    constructor(options?: WebSocketSignalingServerOptions);
    get address(): string | WebSocket.AddressInfo | null;
    close(): Promise<void>;
}

export { type AuthContext, type AuthResult, type ClientConnection, type IceCandidateInitLike, type IceServerConfig, type RemoteParticipantInfo, type RoomPeer, type SessionDescriptionInitLike, type SfuServerAdapter, type SignalMessage, SignalingEngine, type SignalingEngineOptions, WebSocketSignalingServer, type WebSocketSignalingServerOptions };
