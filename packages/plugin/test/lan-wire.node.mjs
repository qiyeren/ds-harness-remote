import { test, after } from 'node:test';
import assert from 'node:assert/strict';
import net from 'node:net';
import http from 'node:http';
import { EventEmitter, once } from 'node:events';
import { generateKeyPairSync, randomBytes as nodeRandomBytes } from 'node:crypto';
import { mkdtemp, writeFile, readFile, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { pathToFileURL } from 'node:url';
import { setTimeout as delay } from 'node:timers/promises';
import { acceptGoSocket } from '../go-lan/wire.mjs';

// The production bundle contains the Noise IK implementation. Load that exact
// code from the bundle (with an export list appended in a temporary copy), so
// the tests exercise the library the plugin actually ships rather than a
// second test-only crypto implementation.
const bundle = await readFile(new URL('../dist/index.js', import.meta.url), 'utf8');
const start = bundle.indexOf('// node_modules/@noble/ciphers/esm/cryptoNode.js');
const end = bundle.indexOf('// packages/crypto/dist/node-chacha-poly.js');
assert.ok(start >= 0 && end > start, 'Noise implementation not found in dist/index.js');
const temp = await mkdtemp(join(tmpdir(), 'dsh-go-wire-test-'));
const libFile = join(temp, 'noise.mjs');
await writeFile(libFile, `${bundle.slice(start, end)}\nexport { NqHandshake, noiseIk, chachaPoly, sha256H, randomBytes };\n`);
const noise = await import(pathToFileURL(libFile).href);
after(() => rm(temp, { recursive: true, force: true }));

const PROLOGUE = Buffer.from('dsh-go-gateway/1');
const EMPTY = Buffer.alloc(0);
const OPEN = 0, DATA = 1, END = 2, RESET = 3, CREDIT = 4, PING = 5, PONG = 6;
const WINDOW = 256 * 1024, CHUNK = 16 * 1024;
const HELLO = { v: 1, name: 'loopback test phone', platform: 'test', kind: 'app', note: 'hello-check' };
const DEVICE = { id: 'phone-test-1', name: 'loopback test phone' };

function keypair() {
  const { privateKey, publicKey } = generateKeyPairSync('x25519');
  return {
    secretKey: new Uint8Array(privateKey.export({ format: 'der', type: 'pkcs8' }).subarray(-32)),
    publicKey: new Uint8Array(publicKey.export({ format: 'der', type: 'spki' }).subarray(-32))
  };
}
const hostKeys = keypair();
const phoneKeys = keypair();
const strangerHost = keypair();
const config = keys => ({
  cipher: noise.chachaPoly,
  hash: noise.sha256H,
  rng: nodeRandomBytes
});
function hostNoise() {
  return new noise.NqHandshake(noise.noiseIk(), {
    ...config(), prologue: PROLOGUE, initiator: false, s: hostKeys
  });
}
function phoneNoise(hostPublicKey = hostKeys.publicKey, phone = phoneKeys) {
  return new noise.NqHandshake(noise.noiseIk(), {
    ...config(), prologue: PROLOGUE, initiator: true, s: phone, rs: hostPublicKey
  });
}
const u32 = n => { const b = Buffer.allocUnsafe(4); b.writeUInt32BE(n >>> 0); return b; };

function waitFor(emitter, predicate, label, ms = 4000) {
  return new Promise((resolve, reject) => {
    let timer, poll;
    const cleanup = () => { clearTimeout(timer); clearInterval(poll); emitter.off('change', check); };
    const check = () => {
      let value;
      try { value = predicate(); } catch (error) { cleanup(); reject(error); return; }
      if (value) { cleanup(); resolve(value); }
    };
    timer = setTimeout(() => { cleanup(); reject(new Error(`Timed out waiting for ${label}`)); }, ms);
    poll = setInterval(check, 10);
    emitter.on('change', check);
    check();
  });
}

async function until(predicate, label, ms = 2000) {
  const deadline = Date.now() + ms;
  while (Date.now() < deadline) {
    if (predicate()) return;
    await delay(10);
  }
  assert.fail(`Timed out waiting for ${label}`);
}

// Independent protocol peer: Noise IK initiator + mux client, written from the
// public wire format. It intentionally lives only in this test file.
class GoPeer extends EventEmitter {
  #buffer = Buffer.alloc(0);
  #phase = 'handshake';
  #hs = null;
  #transport = null;
  #replySealed = null;
  #replyResolve = null;
  #replyReject = null;
  #streams = new Map();

  static async connect(port, options) {
    const socket = net.createConnection({ host: '127.0.0.1', port });
    await once(socket, 'connect');
    return new GoPeer(socket, options);
  }

  constructor(socket, { phone = phoneKeys, hostPublicKey = hostKeys.publicKey, autoPong = true, autoCredit = true, hello = HELLO } = {}) {
    super();
    this.socket = socket;
    this.phone = phone;
    this.hostPublicKey = hostPublicKey;
    this.autoPong = autoPong;
    this.autoCredit = autoCredit;
    this.hello = hello;
    this.closed = false;
    this.pings = 0;
    this.pongs = 0;
    this.body = undefined;
    this.frameError = undefined;
    socket.on('error', error => { this.socketError = error; });
    socket.on('close', () => {
      this.closed = true;
      this.#replyReject?.(new Error('closed before handshake reply'));
      this.#replyReject = null;
      this.#replyResolve = null;
      this.emit('change');
      this.emit('close');
    });
    socket.on('data', chunk => this.#onData(chunk));
  }

  start(hello = this.hello) {
    this.#hs = phoneNoise(this.hostPublicKey, this.phone);
    const payload = Buffer.from(typeof hello === 'string' ? hello : JSON.stringify(hello));
    const out = new Uint8Array(payload.length + this.#hs.getNextMessageOverhead());
    const written = this.#hs.writeMessage(payload, out);
    const frame = Buffer.allocUnsafe(2 + written);
    frame.writeUInt16BE(written, 0);
    Buffer.from(out.buffer, out.byteOffset, written).copy(frame, 2);
    this.socket.write(frame);
  }

  async handshake() {
    const sealed = this.#replySealed ?? await new Promise((resolve, reject) => {
      if (this.closed) return reject(new Error('closed before handshake reply'));
      this.#replyResolve = resolve;
      this.#replyReject = reject;
    });
    const out = new Uint8Array(sealed.length);
    const written = this.#hs.readMessage(new Uint8Array(sealed), out);
    this.body = JSON.parse(Buffer.from(out.buffer, out.byteOffset, written).toString('utf8'));
    this.#transport = this.#hs.finalize();
    this.#phase = 'transport';
    this.#parse();
    this.emit('change');
    return this.body;
  }

  #onData(chunk) {
    this.#buffer = this.#buffer.length ? Buffer.concat([this.#buffer, chunk]) : chunk;
    this.#parse();
  }

  #parse() {
    while (this.#phase === 'handshake' || this.#phase === 'transport') {
      if (this.#buffer.length < 2) return;
      const size = this.#buffer.readUInt16BE(0);
      if (size === 0) { this.frameError = 'zero length frame'; this.emit('change'); return; }
      if (this.#buffer.length < 2 + size) return;
      const sealed = Buffer.from(this.#buffer.subarray(2, 2 + size));
      this.#buffer = this.#buffer.subarray(2 + size);
      if (this.#phase === 'handshake') {
        this.#phase = 'reply-received';
        this.#replySealed = sealed;
        const resolve = this.#replyResolve;
        this.#replyResolve = null;
        this.#replyReject = null;
        resolve?.(sealed);
        return;
      }
      this.#receive(sealed);
    }
  }

  #receive(sealed) {
    let plain;
    try { plain = this.#transport.receiveVec(new Uint8Array(sealed)); }
    catch (error) { this.frameError = error.message; this.socket.destroy(); this.emit('change'); return; }
    if (plain.length < 5) { this.frameError = 'short message'; this.socket.destroy(); this.emit('change'); return; }
    const message = Buffer.from(plain.buffer, plain.byteOffset, plain.length);
    const type = message[0], id = message.readUInt32BE(1), content = message.subarray(5);
    if (type === PING) {
      this.pings++;
      if (this.autoPong) this.#send(PONG, 0, EMPTY);
    } else if (type === PONG) {
      this.pongs++;
    } else if (type === OPEN) {
      this.serverOpens = [...(this.serverOpens ?? []), { id, content: content.toString('utf8') }];
    } else if (type === DATA) {
      const s = this.#stream(id);
      s.received += content.length;
      s.bytes += content.length;
      s.chunks.push(Buffer.from(content));
      if (s.received - s.returned > WINDOW) s.windowViolation = s.received - s.returned;
      else if (s.autoCredit) this.#grant(s, content.length);
    } else if (type === END) {
      this.#stream(id).ended = true;
    } else if (type === RESET) {
      const s = this.#stream(id);
      s.reset = content.toString('utf8');
      s.ended = true;
    } else if (type === CREDIT && content.length === 4) {
      const s = this.#stream(id);
      s.sendCredit = Math.min(WINDOW, s.sendCredit + content.readUInt32BE(0));
    }
    this.emit('change');
  }

  #stream(id) {
    let s = this.#streams.get(id);
    if (!s) {
      s = { id, chunks: [], bytes: 0, received: 0, returned: 0, sendCredit: WINDOW,
            ended: false, reset: null, autoCredit: this.autoCredit, windowViolation: 0 };
      this.#streams.set(id, s);
    }
    return s;
  }

  #grant(s, amount) {
    s.returned += amount;
    this.#send(CREDIT, s.id, u32(amount));
  }

  #send(type, id, content = EMPTY) {
    if (!this.#transport) throw new Error('transport is not ready');
    const message = Buffer.allocUnsafe(5 + content.length);
    message.writeUInt8(type, 0);
    message.writeUInt32BE(id >>> 0, 1);
    content.copy(message, 5);
    const sealed = this.#transport.sendVec(message);
    const frame = Buffer.allocUnsafe(2 + sealed.length);
    frame.writeUInt16BE(sealed.length, 0);
    Buffer.from(sealed.buffer, sealed.byteOffset, sealed.length).copy(frame, 2);
    return this.socket.write(frame);
  }

  async #sendRespectingSocket(type, id, content) {
    if (!this.#send(type, id, content)) {
      await new Promise(resolve => {
        const done = () => { this.socket.off('drain', done); this.socket.off('close', done); resolve(); };
        this.socket.once('drain', done);
        this.socket.once('close', done);
      });
    }
  }

  ping() { this.#send(PING, 0, EMPTY); }
  pong() { this.#send(PONG, 0, EMPTY); }
  open(id, service) { this.#send(OPEN, id, Buffer.from(JSON.stringify({ service }))); }
  openRaw(id, content) { this.#send(OPEN, id, Buffer.from(content)); }
  endStream(id) { this.#send(END, id, EMPTY); }
  resetStream(id, reason = 'cancel') { this.#send(RESET, id, Buffer.from(reason)); }
  credit(id, amount) { this.#grant(this.#stream(id), amount); }

  stream(id) { return this.#stream(id); }
  bytes(id) { return Buffer.concat(this.#stream(id).chunks); }

  resumeCredit(id) {
    const s = this.#stream(id);
    s.autoCredit = true;
    const owed = s.received - s.returned;
    if (owed > 0) this.#grant(s, owed);
  }

  async sendData(id, data, { respectCredit = true } = {}) {
    const s = this.#stream(id);
    for (let at = 0; at < data.length;) {
      if (respectCredit && s.sendCredit <= 0) {
        await waitFor(this, () => s.sendCredit > 0 || s.reset !== null || this.closed, `credit for stream ${id}`);
      }
      if (this.closed || s.reset !== null) throw new Error('stream closed while sending');
      const size = Math.min(CHUNK, data.length - at, respectCredit ? s.sendCredit : CHUNK);
      if (respectCredit) s.sendCredit -= size;
      await this.#sendRespectingSocket(DATA, id, data.subarray(at, at + size));
      at += size;
    }
  }

  // Deliberately breaks the protocol for negative tests (bad ciphertext, a
  // DATA frame over the receive window, a frame beyond the phase limit).
  rawFrame(bytes) {
    const frame = Buffer.allocUnsafe(2 + bytes.length);
    frame.writeUInt16BE(bytes.length, 0);
    Buffer.from(bytes).copy(frame, 2);
    this.socket.write(frame);
  }

  destroy() { this.socket.destroy(); }
}

async function connectPeer(port, options = {}) {
  const peer = await GoPeer.connect(port, options);
  peer.start(options.hello ?? HELLO);
  const body = await peer.handshake();
  return { peer, body };
}

async function makeGateway(t, options = {}) {
  const sockets = new Set();
  const server = net.createServer(socket => {
    sockets.add(socket);
    socket.on('close', () => sockets.delete(socket));
    acceptGoSocket(socket, {
      createNoise: options.createNoise ?? hostNoise,
      admit: options.admit ?? (() => ({ body: { v: 1, name: 'host' }, device: DEVICE })),
      onReady: options.onReady ?? (() => () => {}),
      pingMs: options.pingMs ?? 4000,
      handshakeMs: options.handshakeMs ?? 8000
    });
  });
  const port = await new Promise((resolve, reject) => {
    server.once('error', reject);
    server.listen(0, '127.0.0.1', () => resolve(server.address().port));
  });
  t.after(async () => {
    for (const socket of sockets) socket.destroy();
    await new Promise(resolve => server.close(resolve));
  });
  return { port, server, sockets };
}

async function rawConnect(port) {
  const socket = net.createConnection({ host: '127.0.0.1', port });
  socket.on('error', () => {});
  await once(socket, 'connect');
  const closed = new Promise(resolve => socket.once('close', resolve));
  return { socket, closed };
}

async function assertNoReply(peer, label) {
  await assert.rejects(peer.handshake(), undefined, label);
  await waitFor(peer, () => peer.closed, `${label}: socket close`);
}

test('a rejected hello gets one encrypted JSON reply, then closes without a business stream', async t => {
  const admitted = [];
  let ready = 0;
  const gateway = await makeGateway(t, {
    admit: ({ hello, publicKey }) => {
      admitted.push({ hello, publicKey });
      return { body: { v: 1, error: 'expired' } };
    },
    onReady: () => { ready++; return () => {}; },
    handshakeMs: 400
  });
  const { peer, body } = await connectPeer(gateway.port);
  assert.deepEqual(body, { v: 1, error: 'expired' });
  await waitFor(peer, () => peer.closed, 'server closes rejected client');
  assert.equal(ready, 0);
  assert.equal(admitted.length, 1);
  assert.deepEqual(admitted[0].hello, HELLO);
  assert.ok(Buffer.isBuffer(admitted[0].publicKey));
  assert.equal(admitted[0].publicKey.length, 32);
  assert.deepEqual([...admitted[0].publicKey], [...phoneKeys.publicKey]);
  await until(() => gateway.sockets.size === 0, 'rejected server socket released');
});

test('invalid Noise messages and malformed hello payloads are closed before admission', async t => {
  let admitted = 0, ready = 0;
  const gateway = await makeGateway(t, {
    admit: () => { admitted++; return { body: { v: 1, error: 'unexpected' } }; },
    onReady: () => { ready++; return () => {}; },
    handshakeMs: 250
  });

  // Random bytes that are not a Noise message.
  const a = await rawConnect(gateway.port);
  a.socket.write(Buffer.from([0, 5, 1, 2, 3, 4, 5]));
  await Promise.race([a.closed, delay(1000).then(() => assert.fail('garbage frame was not closed'))]);

  // Length prefix above the handshake limit, only the prefix sent.
  const b = await rawConnect(gateway.port);
  b.socket.write(Buffer.from([0x04, 0x01]));
  await Promise.race([b.closed, delay(1000).then(() => assert.fail('oversize frame was not closed'))]);

  // Valid Noise to a different host identity: authentication must fail.
  const wrongHost = await GoPeer.connect(gateway.port, { hostPublicKey: strangerHost.publicKey });
  wrongHost.start();
  await assertNoReply(wrongHost, 'wrong host key');

  // Valid Noise handshake by the right phone, but the payload is not a hello object.
  const malformed = await GoPeer.connect(gateway.port);
  malformed.start('not json');
  await assertNoReply(malformed, 'malformed hello');

  const notObject = await GoPeer.connect(gateway.port);
  notObject.start('null');
  await assertNoReply(notObject, 'null hello');

  assert.equal(admitted, 0);
  assert.equal(ready, 0);
});

test('onReady waits for the first authenticated transport frame and is called synchronously', async t => {
  const readyCalls = [];
  const gateway = await makeGateway(t, {
    admit: ({ hello, publicKey }) => ({
      body: { v: 1, name: 'loopback host', id: 'host-1', mark: 42 },
      device: DEVICE
    }),
    onReady: (device, body) => { readyCalls.push({ device, body }); return () => {}; },
    handshakeMs: 900, pingMs: 5000
  });
  const { peer, body } = await connectPeer(gateway.port);
  assert.deepEqual(body, { v: 1, name: 'loopback host', id: 'host-1', mark: 42 });
  await delay(90);
  assert.equal(readyCalls.length, 0, 'the encrypted hello reply alone must not trigger onReady');
  peer.ping();
  await waitFor(peer, () => peer.pongs >= 1, 'PONG after first transport frame');
  assert.equal(readyCalls.length, 1);
  assert.deepEqual(readyCalls[0], { device: DEVICE, body });
  // A second transport frame does not call onReady again.
  peer.ping();
  await waitFor(peer, () => peer.pongs >= 2, 'second PONG');
  assert.equal(readyCalls.length, 1);
});

test('onReady returning null or throwing refuses the connection after the handshake reply', async t => {
  for (const [label, onReady] of [
    ['refusal', () => null],
    ['not a function', () => ({})],
    ['throw', () => { throw new Error('adapter failed'); }]
  ]) {
    let calls = 0;
    const gateway = await makeGateway(t, { onReady: () => { calls++; return onReady(); }, handshakeMs: 700 });
    const { peer, body } = await connectPeer(gateway.port);
    assert.equal(body.v, 1, label);
    peer.ping();
    await waitFor(peer, () => peer.closed, `${label}: server destroyed connection`);
    assert.equal(calls, 1, label);
    await until(() => gateway.sockets.size === 0, `${label}: server socket released`);
  }
});

test('only well-formed OPEN frames for agents/dsh are accepted, other streams are refused with RESET', async t => {
  const opened = [];
  const failed = [];
  const gateway = await makeGateway(t, {
    onReady: () => (service, duplex) => {
      opened.push({ service, duplex });
      duplex.on('close', () => failed.push(duplex));
      if (service === 'agents') throw new Error('service handler failed');
    }
  });
  const { peer } = await connectPeer(gateway.port);
  peer.ping();
  await waitFor(peer, () => peer.pongs >= 1, 'server ready');

  peer.open(2, 'agents');              // even id: responder must only accept initiator parity
  peer.open(0, 'agents');              // stream 0 is reserved for control frames
  peer.open(1, 'relay');               // not one of the two allowed services
  peer.open(3, '');                    // empty service
  peer.openRaw(5, 'not-json');         // malformed OPEN payload
  peer.openRaw(7, JSON.stringify({ service: 42 }));
  peer.openRaw(9, JSON.stringify({ service: 'agents', extra: true })); // accepted, handler throws

  await waitFor(peer, () => peer.stream(2).reset && peer.stream(0).reset && peer.stream(1).reset
    && peer.stream(3).reset && peer.stream(5).reset && peer.stream(7).reset, 'refused streams');
  for (const id of [2, 0, 1, 3, 5, 7]) assert.equal(peer.stream(id).reset, 'refused', `stream ${id}`);
  await waitFor(peer, () => peer.stream(9).reset, 'throwing handler reset');
  assert.equal(peer.stream(9).reset, 'closed');
  assert.deepEqual(opened.map(o => o.service), ['agents']);
  await waitFor(peer, () => failed.length === 1, 'server stream closed');

  // A handler's exception must not take down the connection.
  peer.ping();
  await waitFor(peer, () => peer.pongs >= 2, 'PONG after a stream handler failure');
  assert.equal(peer.closed, false);

  // A duplicate OPEN of a live stream is refused too.
  peer.open(11, 'dsh');
  await waitFor(peer, () => opened.length === 2, 'dsh stream accepted');
  peer.open(11, 'dsh');
  await waitFor(peer, () => peer.stream(11).reset === 'refused', 'duplicate open refused');
  assert.equal(peer.closed, false);
});

test('multiplexed streams are independent byte pipes with half-close and credit-based backpressure', async t => {
  const records = [];
  const gateway = await makeGateway(t, {
    pingMs: 5000,
    onReady: () => (service, duplex) => {
      const record = { service, duplex, closed: false };
      records.push(record);
      duplex.on('error', () => {});
      duplex.on('data', chunk => {
        if (!duplex.write(chunk)) duplex.pause();
      });
      duplex.on('drain', () => duplex.resume());
      duplex.on('end', () => duplex.end());
      duplex.on('close', () => { record.closed = true; });
    }
  });
  const { peer } = await connectPeer(gateway.port);
  peer.ping();
  await waitFor(peer, () => peer.pongs >= 1, 'server ready');
  peer.open(1, 'agents');
  peer.open(3, 'dsh');
  await waitFor(peer, () => records.length === 2, 'both streams opened');
  assert.deepEqual(records.map(r => r.service), ['agents', 'dsh']);

  // Both payloads exceed the 256 KiB window, so they need genuine credit
  // returns in both directions. Their frames interleave on one Noise socket.
  const dataA = Buffer.alloc(310 * 1024), dataB = Buffer.alloc(286 * 1024);
  for (let i = 0; i < dataA.length; i++) dataA[i] = (i * 31 + 7) & 0xff;
  for (let i = 0; i < dataB.length; i++) dataB[i] = (i * 17 + 3) & 0xff;
  await Promise.all([peer.sendData(1, dataA), peer.sendData(3, dataB)]);
  peer.endStream(1);
  peer.endStream(3);
  await waitFor(peer, () => peer.bytes(1).length === dataA.length && peer.bytes(3).length === dataB.length
    && peer.stream(1).ended && peer.stream(3).ended, 'both echoes complete');
  assert.ok(peer.bytes(1).equals(dataA));
  assert.ok(peer.bytes(3).equals(dataB));
  assert.equal(peer.stream(1).windowViolation, 0);
  assert.equal(peer.stream(3).windowViolation, 0);
  await waitFor(peer, () => records.every(r => r.closed), 'both server streams closed after END exchange');

  // RESET from the peer terminates its server-side stream without echoing one.
  peer.open(5, 'agents');
  await waitFor(peer, () => records.length === 3, 'third stream opened');
  peer.resetStream(5, 'phone cancelled');
  await waitFor(peer, () => records[2].closed, 'peer RESET closes server stream');
  await delay(30);
  assert.equal(peer.stream(5).reset, null, 'peer RESET must not be echoed back');
  peer.ping();
  await waitFor(peer, () => peer.pongs >= 2, 'connection still alive after RESET');
  assert.equal(peer.closed, false);
});

test('http.Server runs natively on an accepted Duplex: keep-alive, large response and close', async t => {
  const bigData = Buffer.alloc(600 * 1024);
  for (let i = 0; i < bigData.length; i++) bigData[i] = (i * 13 + 5) & 0xff;
  const requests = [];
  const httpServer = http.createServer((req, res) => {
    requests.push({ url: req.url, remoteAddress: req.socket.remoteAddress });
    if (req.url === '/echo') {
      const chunks = [];
      req.on('data', c => chunks.push(c));
      req.on('end', () => {
        const body = Buffer.concat(chunks);
        res.statusCode = 201;
        res.setHeader('Content-Length', String(body.length));
        res.setHeader('X-Path', '/echo');
        res.end(body);
      });
    } else if (req.url === '/big') {
      res.statusCode = 200;
      res.setHeader('Content-Length', String(bigData.length));
      let at = 0;
      const write = () => {
        while (at < bigData.length) {
          const size = Math.min(CHUNK, bigData.length - at);
          const ok = res.write(bigData.subarray(at, at + size));
          at += size;
          if (!ok) { res.once('drain', write); return; }
        }
        res.end();
      };
      write();
    } else {
      res.statusCode = 404;
      res.end('missing');
    }
  });
  httpServer.on('clientError', (_error, socket) => socket.destroy());
  t.after(() => new Promise(resolve => { httpServer.closeAllConnections?.(); httpServer.close(() => resolve()); }));

  let stream;
  const gateway = await makeGateway(t, {
    pingMs: 5000,
    onReady: () => (service, duplex) => {
      assert.equal(service, 'dsh');
      stream = duplex;
      httpServer.emit('connection', duplex);
    }
  });
  const { peer } = await connectPeer(gateway.port);
  peer.ping();
  await waitFor(peer, () => peer.pongs >= 1, 'server ready');
  peer.open(1, 'dsh');
  await waitFor(peer, () => stream !== undefined, 'http server connection emitted');
  assert.equal(stream.remoteAddress, '127.0.0.1');
  assert.ok(stream.remotePort > 0);
  assert.equal(stream.connecting, false);

  // Request one is split between two DATA frames.
  const first = Buffer.from('POST /echo HTTP/1.1\r\nHost: go.test\r\nContent-Length: 10\r\n\r\nhello-http');
  await peer.sendData(1, first.subarray(0, 30));
  await peer.sendData(1, first.subarray(30));
  await waitFor(peer, () => httpResponses(peer.bytes(1)).length === 1, 'first HTTP response');
  let responses = httpResponses(peer.bytes(1));
  assert.match(responses[0].statusLine, /^HTTP\/1\.1 201 /);
  assert.equal(responses[0].headers['x-path'], '/echo');
  assert.equal(responses[0].body.toString(), 'hello-http');

  // Reuse the same virtual socket for a second request; its 600 KiB response
  // must flow through the mux's credit window without corruption.
  const second = Buffer.from('GET /big HTTP/1.1\r\nHost: go.test\r\nConnection: close\r\n\r\n');
  await peer.sendData(1, second);
  await waitFor(peer, () => httpResponses(peer.bytes(1)).length === 2, 'second HTTP response', 8000);
  responses = httpResponses(peer.bytes(1));
  assert.match(responses[1].statusLine, /^HTTP\/1\.1 200 /);
  assert.equal(Number(responses[1].headers['content-length']), bigData.length);
  assert.ok(responses[1].body.equals(bigData));
  assert.deepEqual(requests.map(r => r.url), ['/echo', '/big']);
  assert.ok(requests.every(r => r.remoteAddress === '127.0.0.1'));

  // Connection: close makes the HTTP server call destroySoon/end on our Duplex.
  await waitFor(peer, () => peer.stream(1).ended || peer.stream(1).reset !== null, 'http stream closed', 8000);
  await waitFor(peer, () => stream.destroyed, 'virtual socket destroyed after close');
  assert.equal(peer.stream(1).windowViolation, 0);
});

function httpResponses(buffer) {
  const responses = [];
  let at = 0;
  for (;;) {
    const headerEnd = buffer.indexOf('\r\n\r\n', at);
    if (headerEnd < 0) break;
    const lines = buffer.subarray(at, headerEnd).toString('latin1').split('\r\n');
    const headers = {};
    for (const line of lines.slice(1)) {
      const colon = line.indexOf(':');
      headers[line.slice(0, colon).trim().toLowerCase()] = line.slice(colon + 1).trim();
    }
    const length = Number(headers['content-length'] ?? 0);
    const bodyStart = headerEnd + 4;
    if (buffer.length < bodyStart + length) break;
    responses.push({
      statusLine: lines[0],
      headers,
      body: Buffer.from(buffer.subarray(bodyStart, bodyStart + length))
    });
    at = bodyStart + length;
  }
  return responses;
}

test('PONG answers peer PING and silence triggers PING then a timeout close with stream cleanup', async t => {
  const opened = [];
  const gateway = await makeGateway(t, {
    pingMs: 90,
    onReady: () => (service, duplex) => {
      const record = { duplex, closed: false };
      opened.push(record);
      duplex.on('error', () => {});
      duplex.on('data', () => {});
      duplex.on('close', () => { record.closed = true; });
    }
  });
  const { peer } = await connectPeer(gateway.port);
  peer.ping();
  await waitFor(peer, () => peer.pongs >= 1, 'PONG to client PING');
  peer.open(1, 'agents');
  await waitFor(peer, () => opened.length === 1, 'stream opened');
  // The client answers the server's heartbeats automatically for a while.
  await waitFor(peer, () => peer.pings >= 2, 'two server PINGs answered', 1500);
  assert.equal(peer.closed, false);
  const pongsBefore = peer.pongs;
  peer.ping();
  await waitFor(peer, () => peer.pongs > pongsBefore, 'still alive while peer answers PING');

  // Now stop answering. The next heartbeat cycle must destroy the socket and
  // close the virtual stream owned by it.
  peer.autoPong = false;
  await waitFor(peer, () => peer.closed, 'server drops silent client', 1500);
  await waitFor(peer, () => opened.every(r => r.closed), 'streams closed on heartbeat timeout');
  await until(() => gateway.sockets.size === 0, 'server socket released after heartbeat timeout');
});

test('handshake timeouts, bad transport ciphertext, disconnect cleanup and reconnect', async t => {
  const records = [];
  const gateway = await makeGateway(t, {
    handshakeMs: 90, pingMs: 5000,
    onReady: () => (service, duplex) => {
      const record = { service, duplex, closed: false };
      records.push(record);
      duplex.on('error', () => {});
      duplex.on('data', chunk => { if (!duplex.write(chunk)) duplex.pause(); });
      duplex.on('drain', () => duplex.resume());
      duplex.on('end', () => duplex.end());
      duplex.on('close', () => { record.closed = true; });
    }
  });

  // Nothing sent at all.
  const idle = await rawConnect(gateway.port);
  await Promise.race([idle.closed, delay(1000).then(() => assert.fail('idle handshake was not timed out'))]);
  // A partial frame prefix is no better.
  const partial = await rawConnect(gateway.port);
  partial.socket.write(Buffer.from([0, 20, 1, 2]));
  await Promise.race([partial.closed, delay(1000).then(() => assert.fail('partial handshake was not timed out'))]);
  // A valid Noise hello reply without the first authenticated transport frame
  // is still only a pending handshake.
  const pending = await connectPeer(gateway.port);
  await waitFor(pending.peer, () => pending.peer.closed, 'pending accepted handshake timed out');
  assert.equal(records.length, 0);

  // First real connection: stream over authenticated transport, then break
  // the ciphertext; the socket and its stream must be torn down.
  const first = (await connectPeer(gateway.port)).peer;
  first.ping();
  await waitFor(first, () => first.pongs >= 1, 'first connection ready');
  first.open(1, 'agents');
  await waitFor(first, () => records.length === 1, 'first stream opened');
  first.rawFrame(Buffer.alloc(40, 0x5a));
  await waitFor(first, () => first.closed, 'tampered transport frame closes connection');
  await waitFor(first, () => records[0].closed, 'stream torn down after bad ciphertext');

  // Second connection: disconnect cleanly from the client side.
  const secondPeer = await connectPeer(gateway.port);
  const second = secondPeer.peer;
  second.ping();
  await waitFor(second, () => second.pongs >= 1, 'second connection ready');
  second.open(1, 'agents');
  await waitFor(second, () => records.length === 2, 'second stream opened');
  second.destroy();
  await waitFor(second, () => second.closed, 'client socket closed');
  await waitFor(second, () => records[1].closed, 'server stream cleaned up after disconnect');

  // Third connection on the same gateway works and echoes bytes.
  const { peer: third } = await connectPeer(gateway.port);
  third.ping();
  await waitFor(third, () => third.pongs >= 1, 'reconnected client ready');
  third.open(1, 'agents');
  await waitFor(third, () => records.length === 3, 'reconnected stream opened');
  const echo = Buffer.from('after reconnect');
  await third.sendData(1, echo);
  third.endStream(1);
  await waitFor(third, () => third.bytes(1).length === echo.length && third.stream(1).ended, 'reconnected echo');
  assert.deepEqual(third.bytes(1), echo);
  await waitFor(third, () => records[2].closed, 'echo stream closed');
  assert.equal(third.closed, false);
});

test('a slow reader stalls the sender at the 256 KiB window; inbound overrun resets only that stream', async t => {
  const records = [];
  const gateway = await makeGateway(t, {
    pingMs: 5000,
    onReady: () => (service, duplex) => {
      records.push(duplex);
      duplex.on('error', () => {});
      duplex.on('close', () => { duplex.closedByTest = true; });
    }
  });

  // Server -> client backpressure.
  const { peer } = await connectPeer(gateway.port, { autoCredit: false });
  peer.ping();
  await waitFor(peer, () => peer.pongs >= 1, 'server ready');
  peer.open(1, 'agents');
  await waitFor(peer, () => records.length === 1, 'stream opened');
  const total = 400 * 1024;
  const outgoing = Buffer.alloc(total);
  for (let i = 0; i < total; i++) outgoing[i] = (i * 7 + 11) & 0xff;
  const serverStream = records[0];
  let writesDone = 0, lastWriteCallback = false;
  // The writer honors write() backpressure, like a real HTTP response body.
  const writing = (async () => {
    for (let at = 0; at < total; at += 32 * 1024) {
      const piece = outgoing.subarray(at, Math.min(total, at + 32 * 1024));
      writesDone += piece.length;
      if (!serverStream.write(piece, () => { if (writesDone === total) lastWriteCallback = true; })) {
        await once(serverStream, 'drain');
      }
    }
    serverStream.end();
  })().catch(() => {});
  // 16 KiB DATA frames: the host sends its whole 256 KiB credit, then waits.
  await waitFor(peer, () => peer.stream(1).bytes >= WINDOW, 'server uses initial credit window');
  await delay(180);
  assert.equal(peer.stream(1).bytes, WINDOW, 'server must not exceed the peer window before CREDIT');
  assert.equal(peer.stream(1).ended, false);
  assert.equal(peer.stream(1).windowViolation, 0);
  peer.credit(1, 64 * 1024);
  await waitFor(peer, () => peer.stream(1).bytes >= WINDOW + 64 * 1024, 'credit unblocks more data');
  peer.resumeCredit(1);
  await waitFor(peer, () => peer.stream(1).bytes === total && peer.stream(1).ended, 'all data after credits', 8000);
  await writing;
  await delay(20);
  assert.ok(peer.bytes(1).equals(outgoing));
  assert.equal(peer.stream(1).windowViolation, 0);

  // Client -> server backpressure: this stream is accepted but never read.
  peer.open(3, 'agents');
  await waitFor(peer, () => records.length === 2, 'second stream opened');
  const fill = Buffer.alloc(WINDOW, 0x33);
  for (let at = 0; at < fill.length; at += CHUNK) {
    await peer.sendData(3, fill.subarray(at, at + CHUNK), { respectCredit: false });
  }
  // Exactly one window is allowed; one more byte is a protocol violation.
  await peer.sendData(3, Buffer.from([0x44]), { respectCredit: false });
  await waitFor(peer, () => peer.stream(3).reset !== null, 'over-window stream reset');
  assert.match(peer.stream(3).reset, /credit exceeded/);
  await waitFor(peer, () => records[1].closedByTest, 'over-window server stream destroyed');
  // The socket survives a single stream's violation.
  peer.ping();
  await waitFor(peer, () => peer.pongs >= 2, 'socket still alive after stream reset');
  assert.equal(peer.closed, false);
});

test('disconnect releases an in-flight write that is waiting for phone credit', async t => {
  const results = [];
  let stream;
  const gateway = await makeGateway(t, {
    onReady: () => (_, pipe) => {
      stream = pipe;
      pipe.write(Buffer.alloc(WINDOW + 100), err => results.push(err));
    }
  });
  const { peer } = await connectPeer(gateway.port, { autoCredit: false });
  peer.ping();
  peer.open(1, 'dsh');
  await waitFor(peer, () => peer.stream(1).bytes === WINDOW, 'pending write');
  assert.equal(results.length, 0);
  peer.socket.destroy();
  await until(() => stream.closed, 'stream closed');
  assert.equal(results.length, 1);
  assert.ok(results[0] instanceof Error);
});

test('virtual streams provide socket-style helpers and a cancellable idle timeout without dropping the connection', async t => {
  let serverStream;
  const gateway = await makeGateway(t, {
    onReady: () => (_service, duplex) => {
      serverStream = duplex;
      duplex.on('error', () => {});
      duplex.resume();
    }
  });
  const { peer } = await connectPeer(gateway.port);
  peer.ping();
  await waitFor(peer, () => peer.pongs >= 1, 'server ready');
  peer.open(1, 'agents');
  await waitFor(peer, () => serverStream !== undefined, 'stream opened');

  assert.equal(serverStream.connecting, false);
  assert.equal(serverStream.remoteAddress, '127.0.0.1');
  assert.equal(serverStream.remoteFamily, 'IPv4');
  assert.ok(serverStream.remotePort > 0);
  assert.ok(serverStream.localPort > 0);
  assert.equal(serverStream.address().address, serverStream.localAddress);
  assert.equal(serverStream.setNoDelay(true), serverStream);
  assert.equal(serverStream.setKeepAlive(false), serverStream);
  assert.equal(serverStream.ref(), serverStream);
  assert.equal(serverStream.unref(), serverStream);
  assert.equal(typeof serverStream._unrefTimer, 'function');

  let timeouts = 0;
  assert.equal(serverStream.setTimeout(35, () => { timeouts++; }), serverStream);
  await until(() => timeouts === 1, 'idle timeout event', 500);
  await delay(55);
  assert.equal(timeouts, 1, 'idle timeout fires once until activity or re-arming');
  assert.equal(serverStream.destroyed, false, 'timeout is only an event; upper layers decide whether to close');

  // Disable before it fires; the connection and the stream stay usable.
  serverStream.on('timeout', () => { timeouts++; });
  serverStream.setTimeout(0);
  peer.sendData(1, Buffer.from('still here'));
  await delay(60);
  assert.equal(timeouts, 1);
  assert.equal(peer.closed, false);
  peer.ping();
  await waitFor(peer, () => peer.pongs >= 2, 'connection still healthy');
});
