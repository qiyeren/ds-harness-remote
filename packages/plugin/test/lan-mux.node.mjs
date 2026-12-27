import { test } from 'node:test';
import assert from 'node:assert/strict';
import { duplexPair } from 'node:stream';
import { randomBytes } from 'node:crypto';
import { constants, inflateRawSync } from 'node:zlib';
import { HostPluginRuntime, resolveConfig } from '../dist/index.js';
import { createGoBridge } from '../go-lan/bridge.mjs';

// Like the phone, request a virtual login and then negotiate the socket.
// Keep even HTTP entirely in memory. No account, listeners or real sessions.
async function setup(t) {
  const cfg = resolveConfig({}, {});
  delete cfg.serverUrl;
  const text = '手机快照'.repeat(80000);
  const metrics = [];
  const gateway = { supportsCarrier: true, createPeer() {
    return { supportsCarrier: true, peer: { signal: new AbortController().signal, principal: { kind: 'owner' }, interactions: 'answer' },
      async *open() {
        yield { type: 'snapshot', cursor: 1, records: [], text };
        yield { type: 'assistant-stream', frame: { type: 'chunk', revision: 1, index: 0, chunk: { text: '第一帧' } } };
      }, failure() { return { code: 'FAILED' }; }, async dispose() {} };
  } };
  const host = new HostPluginRuntime(cfg, {}, { info: (...a) => metrics.push(a), debug() {}, warn() {} }, gateway);
  host.identity = { deviceId: 'host', publicKey: 'test', name: 'Synthetic' };
  let bridge;
  const token = randomBytes(24).toString('hex');
  host.attachGoLan(async () => ({ createGoBridge, createGoManager: options => ({
    start() { bridge = options.createBridge({ device: { id: 'phone' }, token }); },
    close: () => bridge.close()
  }) }));
  await host.goLan.start();
  t.after(() => host.close());
  function open(service, path, headers) {
    const [client, server] = duplexPair();
    client.on('error', () => {});
    server.on('error', () => {});
    bridge.accept(service, server);
    client.write([`GET ${path} HTTP/1.1`, 'Host: 127.0.0.1:43127', ...headers, '', ''].join('\r\n'));
    return client;
  }
  async function request(...args) {
    const chunks = [];
    for await (const piece of open(...args)) chunks.push(piece);
    return Buffer.concat(chunks).toString().split('\r\n\r\n');
  }
  const [, body] = await request('agents', '/dsh-go/v1/dsh', [`Authorization: Bearer ${token}`, 'Connection: close']);
  const [headers] = await request('dsh', '/?token=' + JSON.parse(body).token, ['Connection: close']);
  const cookie = /Set-Cookie: ([^;]+)/i.exec(headers)[1];
  return { open, cookie, text, metrics };
}

async function receive({open, cookie}, compress) {
  const socket = open('dsh', '/api/remote.mux', [
    `Cookie: ${cookie}`, 'Connection: Upgrade', 'Upgrade: websocket', 'Sec-WebSocket-Version: 13',
    `Sec-WebSocket-Key: ${randomBytes(16).toString('base64')}`,
    ...(compress ? ['Sec-WebSocket-Extensions: permessage-deflate; client_max_window_bits'] : [])
  ]);
  let received = Buffer.alloc(0), header;
  const frames = [];
  for await (const chunk of socket) {
    received = Buffer.concat([received, chunk]);
    if (!header) {
      const at = received.indexOf('\r\n\r\n');
      if (at < 0) continue;
      header = received.subarray(0, at).toString();
      assert.match(header, /^HTTP\/1.1 101 /);
      received = received.subarray(at + 4);
      const message = Buffer.from(JSON.stringify({ type: 'open', streamId: 's', endpoint: 'session/follow', payload: { args: { request: { assistantStream: true } } } }));
      assert.ok(message.length < 126);
      const mask = randomBytes(4);
      socket.write(Buffer.concat([Buffer.from([0x81, message.length | 128]), mask, message.map((v,i) => v ^ mask[i%4])]));
    }
    while (received.length >= 2) {
      const compressed = Boolean(received[0] & 64);
      const len = received[1] & 127;
      const offset = len === 127 ? 10 : len === 126 ? 4 : 2;
      if (received.length < offset) break;
      const bytes = len === 127 ? Number(received.readBigUInt64BE(2)) : len === 126 ? received.readUInt16BE(2) : len;
      if (received.length < offset + bytes) break;
      const payload = received.subarray(offset, offset + bytes);
      const data = compressed ? inflateRawSync(Buffer.concat([payload, Buffer.from([0,0,255,255])]), { finishFlush: constants.Z_SYNC_FLUSH }) : payload;
      const frame = JSON.parse(data);
      if (frame.type === 'end') return { frames, header };
      assert.equal(frame.type, 'item');
      frames.push({ compressed, bytes, value: frame.value });
      received = received.subarray(offset + bytes);
    }
  }
  throw new Error('missing mux end');
}

test('only negotiated large messages use isolated compression, small live frames remain immediate and intact', { timeout: 5000 }, async t => {
  const session = await setup(t);
  const raw = await receive(session, false);
  const negotiated = await receive(session, true);
  assert.equal(raw.frames.length, 2);
  assert.equal(raw.frames[0].value.text === session.text, true);
  assert.ok(raw.frames.every(frame => !frame.compressed));
  assert.deepEqual(negotiated.frames.map(f => f.value), raw.frames.map(f => f.value));
  assert.equal(negotiated.frames[1].value.frame.chunk.text, '第一帧');
  t.diagnostic(`snapshot plain ${raw.frames[0].bytes} B; negotiated ${negotiated.frames[0].bytes} B`);
  assert.match(negotiated.header, /server_no_context_takeover/);
  assert.match(negotiated.header, /client_no_context_takeover/);
  assert.ok(negotiated.frames[0].compressed && negotiated.frames[0].bytes < raw.frames[0].bytes / 5);
  assert.equal(negotiated.frames[1].compressed, false);
});

test('transport diagnostics expose only aggregate flow data, not identities, cookie or chat content', { timeout: 5000 }, async t => {
  const session = await setup(t);
  await receive(session, true);
  const reports = session.metrics.filter(([msg]) => msg === 'Go LAN mux').map(([, values]) => values);
  assert.equal(reports.length, 1);
  assert.equal(reports[0].deflate, true);
  assert.equal(reports[0].live, true);
  assert.ok(reports[0].frameBytes > 900000);
  assert.ok(reports[0].maxSendMs >= 0);
  assert.ok(Object.values(reports[0]).every(x => typeof x === 'boolean' || Number.isFinite(x)));
  assert.doesNotMatch(JSON.stringify(session.metrics), /快照|第一帧|phone|dsh-auth/);
});
