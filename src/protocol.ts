export interface IceServerConfig {
  urls: string | string[];
  username?: string;
  credential?: string;
}

export interface RemoteParticipantInfo {
  id: string;
  displayName?: string;
  metadata?: Record<string, unknown>;
  audioEnabled?: boolean;
  videoEnabled?: boolean;
}

export interface SessionDescriptionInitLike {
  type: 'offer' | 'answer' | 'pranswer' | 'rollback';
  sdp?: string;
}

export interface IceCandidateInitLike {
  candidate?: string;
  sdpMid?: string | null;
  sdpMLineIndex?: number | null;
  usernameFragment?: string | null;
}

export type SignalMessage =
  | {
      type: 'join';
      roomId: string;
      peerId: string;
      displayName?: string;
      metadata?: Record<string, unknown>;
      token?: string;
    }
  | {
      type: 'joined';
      roomId: string;
      peerId: string;
      participants: RemoteParticipantInfo[];
      iceServers?: IceServerConfig[];
      sfuConfig?: Record<string, unknown>;
    }
  | {
      type: 'leave';
      roomId: string;
      peerId: string;
    }
  | {
      type: 'peer-joined';
      roomId: string;
      participant: RemoteParticipantInfo;
    }
  | {
      type: 'peer-left';
      roomId: string;
      peerId: string;
    }
  | {
      type: 'offer';
      roomId: string;
      from: string;
      to: string;
      sdp: SessionDescriptionInitLike;
    }
  | {
      type: 'answer';
      roomId: string;
      from: string;
      to: string;
      sdp: SessionDescriptionInitLike;
    }
  | {
      type: 'ice-candidate';
      roomId: string;
      from: string;
      to: string;
      candidate: IceCandidateInitLike;
    }
  | {
      type: 'media-state';
      roomId: string;
      peerId: string;
      audioEnabled: boolean;
      videoEnabled: boolean;
    }
  | {
      type: 'sfu-signal';
      roomId: string;
      from: string;
      to?: string;
      action: string;
      payload: unknown;
    }
  | {
      type: 'ping';
      timestamp?: number;
    }
  | {
      type: 'pong';
      timestamp?: number;
    }
  | {
      type: 'error';
      code: string;
      message: string;
    };
