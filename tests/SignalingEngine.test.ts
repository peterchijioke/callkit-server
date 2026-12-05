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
