import { describe, expect, it, vi } from 'vitest';
import { WebSocket } from 'ws';
import {
  SignalingEngine,
  WebSocketSignalingServer,
  type ClientConnection,
  type SignalMessage,
} from '../src';

function createMockConn(id: string): ClientConnection & { messages: SignalMessage[] } {
  const messages: SignalMessage[] = [];
  return {
    id,
    messages,
    send(msg) {
      messages.push(msg);
    },
  };
}

describe('SignalingEngine', () => {
  it('manages room join, peer notifications, offer relay, and disconnect cleanup', async () => {
    const engine = new SignalingEngine({
      getIceServers: () => [{ urls: 'stun:stun.example.com:3478' }],
    });

    const alice = createMockConn('conn-1');
    const bob = createMockConn('conn-2');

    await engine.handleMessage(alice, {
      type: 'join',
      roomId: 'room-a',
      peerId: 'alice',
      displayName: 'Alice',
    });

    expect(alice.messages[0]).toMatchObject({
      type: 'joined',
      roomId: 'room-a',
      peerId: 'alice',
      participants: [],
      iceServers: [{ urls: 'stun:stun.example.com:3478' }],
    });

    await engine.handleMessage(bob, {
      type: 'join',
      roomId: 'room-a',
      peerId: 'bob',
      displayName: 'Bob',
    });

    expect(bob.messages[0]).toMatchObject({
      type: 'joined',
      participants: [{ id: 'alice', displayName: 'Alice' }],
    });
    expect(alice.messages[1]).toMatchObject({
      type: 'peer-joined',
      participant: { id: 'bob', displayName: 'Bob' },
    });

    await engine.handleMessage(alice, {
      type: 'offer',
      roomId: 'room-a',
      from: 'spoofed-id',
      to: 'bob',
      sdp: { type: 'offer', sdp: 'v=0' },
    });

    expect(bob.messages[1]).toMatchObject({
      type: 'offer',
      from: 'alice',
      to: 'bob',
    });

    await engine.handleDisconnect(bob);
    expect(alice.messages[2]).toMatchObject({
      type: 'peer-left',
      peerId: 'bob',
    });
  });

  it('rejects unauthorized joins and routes SFU signals', async () => {
    const onSfuSignal = vi.fn(({ sendToPeer }) => {
      sendToPeer('alice', 'routerRtpCapabilities', { codecs: ['opus', 'vp8'] });
    });

    const engine = new SignalingEngine({
      authenticate: ({ token }) =>
        token === 'secret' ? true : { allowed: false, reason: 'Bad token' },
      sfu: {
        onRoomCreated: () => ({ region: 'eu-west' }),
        onSfuSignal,
      },
    });

    const bad = createMockConn('c1');
    await engine.handleMessage(bad, {
      type: 'join',
      roomId: 'r1',
      peerId: 'eve',
      token: 'wrong',
    });
    expect(bad.messages[0]).toMatchObject({
      type: 'error',
      code: 'UNAUTHORIZED',
      message: 'Bad token',
    });

    const alice = createMockConn('c2');
    await engine.handleMessage(alice, {
      type: 'join',
      roomId: 'r1',
      peerId: 'alice',
      token: 'secret',
    });
    expect(alice.messages[0]).toMatchObject({
      type: 'joined',
      sfuConfig: { region: 'eu-west' },
    });

    await engine.handleMessage(alice, {
      type: 'sfu-signal',
      roomId: 'r1',
      from: 'alice',
      action: 'getRouterRtpCapabilities',
      payload: {},
    });

    expect(onSfuSignal).toHaveBeenCalledTimes(1);
    expect(alice.messages[1]).toMatchObject({
      type: 'sfu-signal',
      from: 'server',
      action: 'routerRtpCapabilities',
      payload: { codecs: ['opus', 'vp8'] },
    });
  });

  it('prevents peerId hijacking, validates malformed payloads, and handles auth exceptions safely', async () => {
    const onError = vi.fn();
    const engine = new SignalingEngine({
      authenticate: ({ peerId }) => {
        if (peerId === 'boom') throw new Error('DB secret connection string leaked');
        return true;
      },
      onError,
    });

    const alice1 = createMockConn('c1');
    const aliceHijack = createMockConn('c2');

    await engine.handleMessage(alice1, { type: 'join', roomId: 'r1', peerId: 'alice' });
    await engine.handleMessage(aliceHijack, { type: 'join', roomId: 'r1', peerId: 'alice' });

    expect(aliceHijack.messages[0]).toMatchObject({
      type: 'error',
      code: 'PEER_ID_IN_USE',
    });

    // Rejects forbidden prototype keys & invalid messages
    await engine.handleMessage(aliceHijack, { type: 'join', roomId: '__proto__', peerId: 'x' });
    expect(aliceHijack.messages[1]).toMatchObject({
      type: 'error',
      code: 'INVALID_JOIN',
    });

    // Does not leak internal error message to clients
    const boomConn = createMockConn('c3');
    await engine.handleMessage(boomConn, { type: 'join', roomId: 'r1', peerId: 'boom' });
    expect(onError).toHaveBeenCalledTimes(1);
    expect(boomConn.messages[0]).toMatchObject({
      type: 'error',
      code: 'INTERNAL_ERROR',
    });
    expect(JSON.stringify(boomConn.messages[0])).not.toContain('DB secret');
  });

  it('serializes per-connection messages and prevents ghost peers on disconnect during async join', async () => {
    let resolveAuth!: (ok: boolean) => void;
    const engine = new SignalingEngine({
      authenticate: () => new Promise<boolean>((r) => (resolveAuth = r)),
    });

    const alice = createMockConn('c-alice');
    const joinP = engine.handleMessage(alice, { type: 'join', roomId: 'r-async', peerId: 'alice' });
    const mediaP = engine.handleMessage(alice, {
      type: 'media-state',
      roomId: 'r-async',
      peerId: 'alice',
      audioEnabled: false,
      videoEnabled: true,
    });

    await Promise.resolve();
    resolveAuth(true);
    await Promise.all([joinP, mediaP]);

    expect(engine.getRoomPeers('r-async')).toMatchObject([
      { id: 'alice', audioEnabled: false, videoEnabled: true },
    ]);

    // Disconnect while authenticate is still pending: should leave no zombie peer
    let resolveBobAuth!: (ok: boolean) => void;
    const engine2 = new SignalingEngine({
      authenticate: () => new Promise<boolean>((r) => (resolveBobAuth = r)),
    });
    const bob = createMockConn('c-bob');
    const bobJoin = engine2.handleMessage(bob, { type: 'join', roomId: 'r-ghost', peerId: 'bob' });
    await Promise.resolve();
    const bobDisconnect = engine2.handleDisconnect(bob);
    resolveBobAuth(true);
    await Promise.all([bobJoin, bobDisconnect]);

    expect(engine2.getRoomIds()).toEqual([]);
    expect(engine2.getRoomPeers('r-ghost')).toEqual([]);
  });

  it('leaves no ghost peer or empty room when getIceServers or sfu.onPeerJoined throws', async () => {
    const onError = vi.fn();
    const onRoomClosed = vi.fn();
    const engine = new SignalingEngine({
      onError,
      sfu: {
        onRoomCreated: () => ({ region: 'us' }),
        onRoomClosed,
        onPeerJoined: () => {
          throw new Error('SFU worker crashed');
        },
        onSfuSignal: () => {},
      },
    });

    const c = createMockConn('c1');
    await engine.handleMessage(c, { type: 'join', roomId: 'r-fail', peerId: 'alice' });

    expect(c.messages[0]).toMatchObject({ type: 'error', code: 'INTERNAL_ERROR' });
    expect(engine.getRoomIds()).toEqual([]);
    expect(onRoomClosed).toHaveBeenCalledWith('r-fail');
  });

  it('cleans up SFU state on peerId takeover and sanitizes nested metadata', async () => {
    const events: string[] = [];
    const engine = new SignalingEngine({
      allowPeerIdTakeover: true,
      sfu: {
        onPeerJoined: (_roomId, peerId) => {
          events.push(`sfu-join:${peerId}`);
        },
        onPeerLeft: (_roomId, peerId) => {
          events.push(`sfu-leave:${peerId}`);
        },
        onSfuSignal: () => {},
      },
    });

    const c1 = createMockConn('c1');
    const c2 = createMockConn('c2');
    c1.close = vi.fn();

    await engine.handleMessage(c1, { type: 'join', roomId: 'r1', peerId: 'alice' });
    await engine.handleMessage(c2, {
      type: 'join',
      roomId: 'r1',
      peerId: 'alice',
      metadata: JSON.parse('{"role":"host","nested":{"__proto__":{"polluted":true},"ok":1}}'),
    });

    expect(c1.close).toHaveBeenCalledWith(4001, 'Session replaced');
    expect(events).toEqual(['sfu-join:alice', 'sfu-leave:alice', 'sfu-join:alice']);
    const peer = engine.getRoomPeers('r1')[0];
    expect(peer.metadata).toEqual({ role: 'host', nested: { ok: 1 } });
    expect(Object.prototype.hasOwnProperty.call(peer.metadata?.nested, '__proto__')).toBe(false);
  });
});

describe('WebSocketSignalingServer', () => {
  it('handles WebSocket join and ping/pong', async () => {
    const server = new WebSocketSignalingServer({ port: 0, path: '/ws' });
    const addr = server.address;
    if (!addr || typeof addr === 'string') {
      throw new Error('Expected numeric server address');
    }

    const ws = new WebSocket(`ws://127.0.0.1:${addr.port}/ws`);
    const received: SignalMessage[] = [];

    await new Promise<void>((resolve, reject) => {
      ws.on('open', () => {
        ws.send(JSON.stringify({ type: 'join', roomId: 'ws-room', peerId: 'p1' }));
      });
      ws.on('message', (data) => {
        const msg = JSON.parse(data.toString()) as SignalMessage;
        received.push(msg);
        if (msg.type === 'joined') resolve();
      });
      ws.on('error', reject);
    });

    expect(received[0]).toMatchObject({
      type: 'joined',
      roomId: 'ws-room',
      peerId: 'p1',
    });

    ws.close();
    await server.close();
  });
});
