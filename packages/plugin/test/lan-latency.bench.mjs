import { test, after } from 'node:test';
import assert from 'node:assert/strict';
import { Duplex } from 'node:stream';
import { EventEmitter } from 'node:events';
import http from 'node:http';
import { generateKeyPairSync, randomBytes as nodeRandomBytes, createHash } from 'node:crypto';
import { mkdtemp, writeFile, readFile, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { pathToFileURL } from 'node:url';
import { performance } from 'node:perf_hooks';
import { setTimeout as delay } from 'node:timers/promises';
import { acceptGoSocket } from '../go-lan/wire.mjs';
import { createGoBridge } from '../go-lan/bridge.mjs';

// Run manually: node --test test/lan-latency.bench.mjs, then repeat with
// LAN_BENCH_DEFLATE=1. No real device, account, credential, session,
// log, or network listener is involved:
//   real bundled ws server/client <-> real Go Noise/mux wire <-> real bridge,
// all over an in-memory duplex pair with a deliberately bounded phone reader.
// Assertions cover protocol correctness (order, completeness, flow control).
// Timing is diagnostic only: it is logged, never asserted, so this test does
// not turn one machine's scheduling or throughput into a product guarantee.

const PROLOGUE = Buffer.from('dsh-go-gateway/1');
const EMPTY = Buffer.alloc(0);
const OPEN = 0, DATA = 1, END = 2, RESET = 3, CREDIT = 4, PING = 5, PONG = 6;
const WINDOW = 256 * 1024, CHUNK = 16 * 1024;
const TOKEN = 'synthetic-lan-benchmark-token-7f3a';
const VERSION = '9.9.9-latency-benchmark';
const NAME = 'Synthetic LAN benchmark host';
const DSH_HOST = '127.0.0.1:43127';
const AGENTS_COOKIE = 'dsh-go-agents-auth';
const HELLO = { v: 1, name: 'synthetic phone', platform: 'test', kind: 'app', note: 'lan-latency' };

const LIVE_FRAME_COUNT = 90;
const LIVE_INTERVAL_MS = 30;
const LARGE_OPEN_DELAY_MS = 220;
const CONTROL_FRAME_COUNT = 10;
const CONTROL_INTERVAL_MS = 250;
const LARGE_SNAPSHOT_BYTES = 8 * 1024 * 1024;
const OTHER_SNAPSHOT_BYTES = 4 * 1024 * 1024;
// The simulated phone drains one bounded batch, then stops reading briefly.
// This is a synthetic slow phone, not a measurement of this host's LAN or of
// any user's environment.
const PHONE_READ_PAUSE_MS = 4;
const PHONE_READ_BATCH_BYTES = 64 * 1024;
const RAW_SOCKET_BUFFER_BYTES = 64 * 1024;
const STALL_REPORT_MS = 500;
const CLIENT_DEFLATE = process.env.LAN_BENCH_DEFLATE === '1';
const SNAPSHOT_WORDS = (
  'plan step check tool result assistant session message context revision snapshot history event record target source ' +
  'patch apply build test verify final response synthetic preview running completed pending project buffer window limit ' +
  'stream read write next chapter explanation change summary timeline request answer fragment pending status'
).split(' ');

// ---------------------------------------------------------------------------
// Load the production Noise and ws implementations from the shipped bundle.
// The checkout has no node_modules, so extract the exact bundled modules into
// a temporary directory (same approach as lan-wire.test.mjs for Noise).
// ---------------------------------------------------------------------------

const bundle = await readFile(new URL('../dist/index.js', import.meta.url), 'utf8');
const noiseStart = bundle.indexOf('// node_modules/@noble/ciphers/esm/cryptoNode.js');
const noiseEnd = bundle.indexOf('// packages/crypto/dist/node-chacha-poly.js');
assert.ok(noiseStart >= 0 && noiseEnd > noiseStart, 'Noise implementation not found in dist/index.js');

const wsHelpersStart = bundle.indexOf('import { createRequire as __dshCreateRequire }');
const wsCoreStart = bundle.indexOf('// node_modules/ws/lib/constants.js');
const wsServerStart = bundle.indexOf('// node_modules/ws/lib/websocket-server.js');
const wsCoreEnd = bundle.indexOf('\n// ', wsServerStart + 1);
const wsWrapperStart = bundle.indexOf('// node_modules/ws/wrapper.mjs');
const wsWrapperEnd = bundle.indexOf('\n// ', wsWrapperStart + 1);
assert.ok(
  wsHelpersStart === 0 && wsCoreStart > 0 && wsServerStart > wsCoreStart &&
    wsCoreEnd > wsServerStart && wsWrapperStart > wsCoreEnd && wsWrapperEnd > wsWrapperStart,
  'ws implementation not found in dist/index.js'
);

const temp = await mkdtemp(join(tmpdir(), 'dsh-lan-latency-'));
const noiseFile = join(temp, 'noise.mjs');
const wsFile = join(temp, 'ws.mjs');
after(() => rm(temp, { recursive: true, force: true }));
await writeFile(noiseFile,
  `${bundle.slice(noiseStart, noiseEnd)}\nexport { NqHandshake, noiseIk, chachaPoly, sha256H, randomBytes };\n`);
await writeFile(wsFile,
  bundle.slice(wsHelpersStart, wsCoreStart) +
  bundle.slice(wsCoreStart, wsCoreEnd) + '\n' +
  bundle.slice(wsWrapperStart, wsWrapperEnd) +
  '\nexport const WebSocketServer = import_websocket_server.default;\n' +
  'export const WebSocket = import_websocket.default;\n');
const noise = await import(pathToFileURL(noiseFile).href);
const bundledWs = await import(pathToFileURL(wsFile).href);

function keypair() {
  const { privateKey, publicKey } = generateKeyPairSync('x25519');
  return {
    secretKey: new Uint8Array(privateKey.export({ format: 'der', type: 'pkcs8' }).subarray(-32)),
    publicKey: new Uint8Array(publicKey.export({ format: 'der', type: 'spki' }).subarray(-32))
  };
}
const hostKeys = keypair();
const phoneKeys = keypair();
const noiseConfig = {
  cipher: noise.chachaPoly,
  hash: noise.sha256H,
  rng: nodeRandomBytes
};
function hostNoise() {
  return new noise.NqHandshake(noise.noiseIk(), {
    ...noiseConfig, prologue: PROLOGUE, initiator: false, s: hostKeys
  });
}
function phoneNoise() {
  return new noise.NqHandshake(noise.noiseIk(), {
    ...noiseConfig, prologue: PROLOGUE, initiator: true, s: phoneKeys, rs: hostKeys.publicKey
  });
}
const u32 = n => { const b = Buffer.allocUnsafe(4); b.writeUInt32BE(n >>> 0); return b; };

// ---------------------------------------------------------------------------
// In-memory transport with genuine readable/writable backpressure.  A write
// blocks on the peer's readable highWaterMark until the peer consumes, just as
// a bounded socket would.  Calling pause() on the client endpoint therefore
// models a phone that temporarily cannot read; Go wire credits then exhaust
// and the server's write callbacks stall.
// ---------------------------------------------------------------------------

class MemoryEndpoint extends Duplex {
  constructor(bufferBytes) {
    super({
      allowHalfOpen: true,
      highWaterMark: bufferBytes,
      readableHighWaterMark: bufferBytes,
      writableHighWaterMark: bufferBytes
    });
    this.peer = null;
    this.pendingWrite = null;
  }

  _read() {
    const pending = this.pendingWrite;
    this.pendingWrite = null;
    if (pending) pending();
  }

  _write(chunk, encoding, callback) {
    const peer = this.peer;
    if (!peer || peer.destroyed) { callback(new Error('peer closed')); return; }
    if (peer.push(chunk)) callback();
    else peer.pendingWrite = callback;
  }

  _final(callback) {
    const peer = this.peer;
    if (peer && !peer.destroyed) peer.push(null);
    callback();
  }

  _destroy(error, callback) {
    this.pendingWrite = null;
    const peer = this.peer;
    if (peer && !peer.destroyed) {
      peer.peer = null;
      peer.destroy(error ?? new Error('peer destroyed'));
    }
    callback(error);
  }
}

function makeMemoryPair(bufferBytes) {
  const serverSide = new MemoryEndpoint(bufferBytes);
  const clientSide = new MemoryEndpoint(bufferBytes);
  serverSide.peer = clientSide;
  clientSide.peer = serverSide;
  return { serverSide, clientSide, destroy() {
    if (!serverSide.destroyed) serverSide.destroy();
    if (!clientSide.destroyed) clientSide.destroy();
  } };
}

// Models a bounded phone reader: after draining one bounded batch, stop
// reading briefly.  It never drops protocol bytes: it only removes read
// opportunities, so TCP-like backpressure propagates through the real stack.
function attachBoundedReader(socket, pauseMs, batchBytes) {
  let paused = false;
  let active = true;
  let timer = null;
  let sincePause = 0;
  const stats = { chunks: 0, bytes: 0, pauses: 0, batches: 0 };
  const onData = chunk => {
    if (!active) return;
    stats.chunks++;
    stats.bytes += chunk.length;
    if (paused || pauseMs <= 0) return;
    sincePause += chunk.length;
    if (sincePause < batchBytes) return;
    sincePause = 0;
    paused = true;
    stats.pauses++;
    stats.batches++;
    socket.pause();
    timer = setTimeout(() => {
      timer = null;
      paused = false;
      if (active && !socket.destroyed) socket.resume();
    }, pauseMs);
  };
  socket.on('data', onData);
  return {
    stats,
    stop() {
      active = false;
      if (timer) { clearTimeout(timer); timer = null; }
      paused = false;
      socket.off('data', onData);
    }
  };
}

// ---------------------------------------------------------------------------
// Independent gateway peer: Noise IK initiator plus the public Go wire format.
// Adapted from lan-wire.test.mjs for a caller-supplied in-memory socket.  DATA
// for a bound stream is handed to its consumer (a Duplex for the HTTP tunnel);
// credits are returned as soon as the raw socket delivers a frame, which is
// what makes pausing the raw socket a faithful end-to-end bound.
// ---------------------------------------------------------------------------

class GoPeer extends EventEmitter {
  #buffer = Buffer.alloc(0);
  #phase = 'handshake';
  #handshake = null;
  #transport = null;
  #replySealed = null;
  #replyResolve = null;
  #replyReject = null;
  #streams = new Map();

  constructor(socket) {
    super();
    this.socket = socket;
    this.closed = false;
    this.frameError = undefined;
    this.pings = 0;
    this.pongs = 0;
    socket.on('error', error => { this.socketError = error; });
    socket.on('close', () => {
      this.closed = true;
      this.#replyReject?.(new Error('closed before handshake reply'));
      this.#replyReject = null;
      this.#replyResolve = null;
      for (const stream of this.#streams.values()) stream.consumer?.closed?.();
      this.emit('change');
      this.emit('close');
    });
    socket.on('data', chunk => this.#onData(chunk));
  }

  start() {
    this.#handshake = phoneNoise();
    const payload = Buffer.from(JSON.stringify(HELLO));
    const out = new Uint8Array(payload.length + this.#handshake.getNextMessageOverhead());
    const written = this.#handshake.writeMessage(payload, out);
    const frame = Buffer.allocUnsafe(2 + written);
    frame.writeUInt16BE(written, 0);
    Buffer.from(out.buffer, out.byteOffset, written).copy(frame, 2);
    this.socket.write(frame);
  }

  async handshake() {
    const sealed = this.#replySealed ?? await new Promise((resolve, reject) => {
      if (this.closed) { reject(new Error('closed before handshake reply')); return; }
      this.#replyResolve = resolve;
      this.#replyReject = reject;
    });
    const out = new Uint8Array(sealed.length);
    const written = this.#handshake.readMessage(new Uint8Array(sealed), out);
    const body = JSON.parse(Buffer.from(out.buffer, out.byteOffset, written).toString('utf8'));
    this.#transport = this.#handshake.finalize();
    this.#phase = 'transport';
    this.#parse();
    this.emit('change');
    return body;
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
    catch (error) {
      this.frameError = error.message;
      this.socket.destroy();
      this.emit('change');
      return;
    }
    if (plain.length < 5) {
      this.frameError = 'short message';
      this.socket.destroy();
      this.emit('change');
      return;
    }
    const message = Buffer.from(plain.buffer, plain.byteOffset, plain.length);
    const type = message[0], id = message.readUInt32BE(1), content = message.subarray(5);
    if (type === PING) {
      this.pings++;
      this.#send(PONG, 0, EMPTY);
    } else if (type === PONG) {
      this.pongs++;
    } else if (type === OPEN) {
      this.serverOpens = [...(this.serverOpens ?? []), { id, content: content.toString('utf8') }];
    } else if (type === DATA) {
      const stream = this.#stream(id);
      stream.received += content.length;
      if (stream.received - stream.returned > WINDOW) stream.windowViolation = stream.received - stream.returned;
      else this.#grant(stream, content.length);
      if (stream.consumer) stream.consumer.data(Buffer.from(content));
      else stream.chunks.push(Buffer.from(content));
    } else if (type === END) {
      const stream = this.#stream(id);
      stream.ended = true;
      stream.consumer?.end();
    } else if (type === RESET) {
      const stream = this.#stream(id);
      stream.reset = content.toString('utf8');
      stream.ended = true;
      stream.consumer?.reset(stream.reset);
    } else if (type === CREDIT && content.length === 4) {
      const stream = this.#stream(id);
      stream.sendCredit = Math.min(WINDOW, stream.sendCredit + content.readUInt32BE(0));
    }
    this.emit('change');
  }

  #stream(id) {
    let stream = this.#streams.get(id);
    if (!stream) {
      stream = {
        id, chunks: [], consumer: null, bytes: 0, received: 0, returned: 0,
        sendCredit: WINDOW, ended: false, reset: null, windowViolation: 0
      };
      this.#streams.set(id, stream);
    }
    return stream;
  }

  #grant(stream, amount) {
    stream.returned += amount;
    this.#send(CREDIT, stream.id, u32(amount));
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
    if (this.#send(type, id, content)) return;
    if (this.closed) throw new Error('closed while sending');
    await new Promise((resolve, reject) => {
      const done = () => {
        this.socket.off('drain', onDrain);
        this.socket.off('close', onClose);
      };
      const onDrain = () => { done(); resolve(); };
      const onClose = () => { done(); reject(new Error('closed while sending')); };
      this.socket.once('drain', onDrain);
      this.socket.once('close', onClose);
    });
  }

  open(id, service) { this.#send(OPEN, id, Buffer.from(JSON.stringify({ service }))); }
  endStream(id) { this.#send(END, id, EMPTY); }
  resetStream(id) { this.#send(RESET, id, EMPTY); }
  bindStream(id, consumer) { this.#stream(id).consumer = consumer; }

  async sendData(id, data) {
    const stream = this.#stream(id);
    for (let at = 0; at < data.length;) {
      if (this.closed || stream.reset !== null) throw new Error('stream closed while sending');
      const size = Math.min(CHUNK, data.length - at, stream.sendCredit);
      if (size <= 0) {
        await new Promise(resolve => {
          const finish = () => { this.off('change', check); this.off('close', check); resolve(); };
          const check = () => {
            if (stream.sendCredit > 0 || stream.reset !== null || this.closed) finish();
          };
          this.on('change', check);
          this.once('close', check);
        });
        continue;
      }
      stream.sendCredit -= size;
      await this.#sendRespectingSocket(DATA, id, data.subarray(at, at + size));
      at += size;
    }
  }

  destroy() { this.socket.destroy(); }
  streams() { return [...this.#streams.values()]; }
}

// A Duplex that carries the bytes of one Go stream.  The real ws client sees
// this as its TCP connection; its writes become client->server Go DATA frames
// and server DATA frames become readable bytes (HTTP and WebSocket framing).
class GoStreamSocket extends Duplex {
  constructor(peer, id) {
    super({ allowHalfOpen: true });
    this.peer = peer;
    this.id = id;
    peer.bindStream(id, {
      data: chunk => { if (!this.destroyed) this.push(chunk); },
      end: () => { if (!this.destroyed) this.push(null); },
      reset: reason => { if (!this.destroyed) this.destroy(new Error(`Go stream reset: ${reason}`)); },
      closed: () => { if (!this.destroyed) this.destroy(new Error('Go peer closed')); }
    });
  }

  _read() {}
  _write(chunk, encoding, callback) {
    this.peer.sendData(this.id, Buffer.from(chunk)).then(() => callback(), callback);
  }
  _final(callback) {
    try { if (!this.peer.closed) this.peer.endStream(this.id); } catch { /* closed */ }
    callback();
  }
  _destroy(error, callback) {
    try {
      if (!this.peer.closed && !this.peer.socket.destroyed) this.peer.resetStream(this.id);
    } catch { /* already gone */ }
    callback(error);
  }
  setTimeout() { return this; }
  setNoDelay() { return this; }
  setKeepAlive() { return this; }
}

function openGoStream(peer, id, service) {
  const socket = new GoStreamSocket(peer, id);
  peer.open(id, service);
  return socket;
}

function augmentSocket(socket) {
  for (const name of ['setTimeout', 'setNoDelay', 'setKeepAlive', 'ref', 'unref']) {
    if (typeof socket[name] !== 'function') socket[name] = function stub() { return this; };
  }
  return socket;
}

function httpOverStream(socket, { method = 'GET', path = '/', headers = {}, body } = {}) {
  augmentSocket(socket);
  return new Promise((resolve, reject) => {
    const agent = new http.Agent({ keepAlive: false });
    agent.createConnection = () => socket;
    const req = http.request({
      host: '127.0.0.1', port: 43127, method, path, headers, agent
    }, res => {
      const chunks = [];
      res.on('data', chunk => chunks.push(chunk));
      res.on('end', () => {
        const text = Buffer.concat(chunks).toString('utf8');
        resolve({ status: res.statusCode, headers: res.headers, text, json: () => JSON.parse(text) });
      });
      res.on('error', reject);
    });
    req.on('error', reject);
    if (body !== undefined) req.write(body);
    req.end();
  });
}

async function handshakeDshLogin(peer) {
  const agents = openGoStream(peer, 1, 'agents');
  const infoResponse = await httpOverStream(agents, {
    path: '/dsh-go/v1/dsh',
    headers: { Cookie: `${AGENTS_COOKIE}=${TOKEN}` }
  });
  assert.equal(infoResponse.status, 200, 'synthetic dsh discovery');
  const info = infoResponse.json();
  // Client-initiated Go stream ids are odd; even ids are refused by wire.mjs.
  const loginSocket = openGoStream(peer, 3, 'dsh');
  const login = await httpOverStream(loginSocket, {
    path: `/?token=${encodeURIComponent(info.token)}`,
    headers: { Host: DSH_HOST }
  });
  assert.equal(login.status, 303, 'synthetic LAN login');
  return login.headers['set-cookie'][0].split(';', 1)[0];
}

function openBundledWebSocket(socket, cookie) {
  const ws = new bundledWs.WebSocket(`ws://${DSH_HOST}/api/remote.mux`, {
    createConnection: () => socket,
    headers: { Cookie: cookie },
    // Baseline stays uncompressed.  LAN_BENCH_DEFLATE=1 is only a client-side
    // switch for exercising a future server that allows compression; it does
    // not enable anything on the host.
    perMessageDeflate: CLIENT_DEFLATE
  });
  let upgradeExtensionHeader = '';
  ws.on('upgrade', response => {
    upgradeExtensionHeader = response.headers['sec-websocket-extensions'] ?? '';
  });
  return new Promise((resolve, reject) => {
    const cleanup = () => { ws.off('open', onOpen); ws.off('error', onError); ws.off('close', onClose); };
    const onOpen = () => {
      cleanup();
      resolve({
        ws,
        perMessageDeflateOffered: CLIENT_DEFLATE,
        negotiatedExtensions: ws.extensions || '(none)',
        upgradeExtensionHeader: upgradeExtensionHeader || '(none)'
      });
    };
    const onError = error => { cleanup(); reject(error); };
    const onClose = (code, reason) => { cleanup(); reject(new Error(`WebSocket closed during handshake (${code} ${reason})`)); };
    ws.once('open', onOpen);
    ws.once('error', onError);
    ws.once('close', onClose);
  });
}

// ---------------------------------------------------------------------------
// Deterministic synthetic workload + mux server.
// ---------------------------------------------------------------------------

function asyncQueue() {
  const items = [];
  const waiters = [];
  let closed = false;
  return {
    push(item) {
      if (closed) return;
      if (waiters.length) waiters.shift().resolve({ value: item, done: false });
      else items.push(item);
    },
    close() {
      if (closed) return;
      closed = true;
      while (waiters.length) waiters.shift().resolve({ value: undefined, done: true });
    },
    [Symbol.asyncIterator]() {
      return {
        next() {
          if (items.length) return Promise.resolve({ value: items.shift(), done: false });
          if (closed) return Promise.resolve({ value: undefined, done: true });
          return new Promise(resolve => waiters.push({ resolve }));
        },
        return() {
          closed = true;
          items.length = 0;
          while (waiters.length) waiters.shift().resolve({ value: undefined, done: true });
          return Promise.resolve({ value: undefined, done: true });
        }
      };
    }
  };
}

function snapshotPayload(label, bytes) {
  // Session-like records with fixed JSON scaffolding and varied text.  They
  // are deterministic but compress only ~3-4x at level 1, unlike a repeated
  // filler character (which would make a compression regression meaningless).
  let state = 0x9e3779b9;
  for (let i = 0; i < label.length; i++) state = Math.imul(state ^ label.charCodeAt(i), 0x85ebca6b) >>> 0;
  if (state === 0) state = 0x12345678;
  const next = () => {
    state ^= state << 13;
    state ^= state >>> 17;
    state ^= state << 5;
    return state >>> 0;
  };
  const chunks = [];
  let length = 0;
  let seq = 0;
  while (length < bytes) {
    let text = '';
    for (let word = 0; word < 8; word++) text += `${SNAPSHOT_WORDS[next() % SNAPSHOT_WORDS.length]} `;
    const record = `{"seq":${seq++},"type":"tool/result","role":"assistant","id":"${next().toString(36)}${next().toString(36)}","text":"${text.trim()}"}\n`;
    chunks.push(record);
    length += record.length;
  }
  const data = chunks.join('').slice(0, bytes);
  const digest = createHash('sha256').update(data).digest('hex');
  return { data, digest };
}

function makeScenario() {
  const scope = new AbortController();
  const liveQueue = asyncQueue();
  const controlQueue = asyncQueue();
  const large = snapshotPayload('large-session', LARGE_SNAPSHOT_BYTES);
  const other = snapshotPayload('other-session', OTHER_SNAPSHOT_BYTES);
  const records = {
    liveEmitted: new Map(),
    controlEmitted: new Map(),
    liveReceived: [],
    controlReceived: [],
    snapshots: {
      large: { label: 'large', data: large.data, digest: large.digest, startedAt: null, receivedAt: null, parsedAt: null, tailAt: null },
      other: { label: 'other', data: other.data, digest: other.digest, startedAt: null, receivedAt: null, parsedAt: null, tailAt: null }
    },
    errors: [],
    ended: new Set(),
    firstStreamsOpenedAt: null,
    liveProducerStartedAt: null
  };

  const remember = (target, key, value) => {
    target.set(key, value);
  };
  async function waitUntil(origin, seq, interval, signal) {
    const wait = origin + seq * interval - performance.now();
    if (wait > 0) await delay(wait, undefined, { signal });
  }

  async function runLiveProducer() {
    const origin = performance.now();
    records.liveProducerStartedAt = origin;
    try {
      for (let seq = 1; seq <= LIVE_FRAME_COUNT; seq++) {
        await waitUntil(origin, seq - 1, LIVE_INTERVAL_MS, scope.signal);
        if (scope.signal.aborted) return;
        const emittedAt = performance.now();
        remember(records.liveEmitted, seq, emittedAt);
        liveQueue.push({
          type: 'assistant-stream',
          frame: {
            type: 'chunk', attemptId: 'synthetic-attempt', revision: seq, index: seq,
            chunk: { type: seq % 4 === 0 ? 'reasoning-delta' : 'text-delta', text: `synthetic-${seq}`, index: 0 }
          }
        });
      }
      liveQueue.close();
    } catch {
      // Abort is cleanup, not a test failure.
    }
  }

  async function runControlProducer() {
    const origin = performance.now();
    try {
      for (let seq = 1; seq <= CONTROL_FRAME_COUNT; seq++) {
        await waitUntil(origin, seq - 1, CONTROL_INTERVAL_MS, scope.signal);
        if (scope.signal.aborted) return;
        const emittedAt = performance.now();
        remember(records.controlEmitted, seq, emittedAt);
        controlQueue.push({
          type: 'control',
          control: seq === 1 ? 'baseline' : 'flush',
          seq,
          value: { projections: { revision: seq, values: { title: 'synthetic' } } }
        });
      }
      controlQueue.close();
    } catch {
      // Abort is cleanup.
    }
  }

  async function* drain(queue) {
    try {
      for await (const item of queue) yield item;
    } finally {
      // Returning early (abort) must not hold a pending queue waiter.
    }
  }

  async function* snapshotStream(label) {
    const snapshot = records.snapshots[label];
    snapshot.startedAt = performance.now();
    yield {
      type: 'snapshot',
      session: { id: label === 'large' ? 'large-session' : 'other-session' },
      revision: 1,
      value: snapshot.data
    };
    yield { type: 'snapshot-tail', sessionId: label };
  }

  const dispatch = async () => ({ ok: false, error: { code: 'NOT_IMPLEMENTED', message: 'benchmark uses streams only' } });
  const openStream = (endpoint, payload) => {
    const kind = payload?.args?.kind;
    if (records.firstStreamsOpenedAt === null) records.firstStreamsOpenedAt = performance.now();
    if (endpoint === 'session/follow' && kind === 'live') return drain(liveQueue);
    if (endpoint === 'session/control') return drain(controlQueue);
    if (endpoint === 'session/follow' && kind === 'large') return snapshotStream('large');
    if (endpoint === 'session/follow' && kind === 'other') return snapshotStream('other');
    throw Object.assign(new Error('Unsupported benchmark stream.'), { code: 'METHOD_NOT_ALLOWED' });
  };

  return {
    records, scope, dispatch, openStream, runLiveProducer, runControlProducer,
    stop() {
      scope.abort();
      liveQueue.close();
      controlQueue.close();
    }
  };
}

function quantile(sorted, fraction) {
  if (sorted.length === 0) return 0;
  return sorted[Math.min(sorted.length - 1, Math.max(0, Math.ceil(fraction * sorted.length) - 1))];
}

function round(value) {
  return Math.round(value * 10) / 10;
}

function latencyReport(samples) {
  const sorted = samples.map(sample => sample.latencyMs).sort((a, b) => a - b);
  const arrived = samples.map(sample => sample.receivedAt).sort((a, b) => a - b);
  const gaps = [];
  for (let i = 1; i < arrived.length; i++) gaps.push(arrived[i] - arrived[i - 1]);
  return {
    count: sorted.length,
    maxMs: round(sorted.at(-1) ?? 0),
    p95Ms: round(quantile(sorted, 0.95)),
    p50Ms: round(quantile(sorted, 0.5)),
    minMs: round(sorted[0] ?? 0),
    over500ms: samples.filter(sample => sample.latencyMs >= STALL_REPORT_MS).length,
    maxArrivalGapMs: round(Math.max(0, ...gaps))
  };
}

test('synthetic LAN mux keeps 30 ms assistant frames ordered and complete while large snapshots saturate a bounded phone reader',
  { timeout: 45_000 }, async t => {
    const scenario = makeScenario();
    const pair = makeMemoryPair(RAW_SOCKET_BUFFER_BYTES);
    let reader;
    let peer;
    let ws;
    let bridge;
    let negotiation;

    t.after(async () => {
      scenario.stop();
      reader?.stop();
      try { ws?.terminate(); } catch { /* already closed */ }
      try { peer?.destroy(); } catch { /* already closed */ }
      try { pair.destroy(); } catch { /* already closed */ }
      try { bridge?.close(); } catch { /* already closed */ }
    });

    bridge = createGoBridge({
      token: TOKEN, version: VERSION, name: NAME,
      dispatch: scenario.dispatch,
      openStream: scenario.openStream,
      WebSocketServer: bundledWs.WebSocketServer
    });

    const hostReady = new Promise(resolve => {
      acceptGoSocket(pair.serverSide, {
        createNoise: hostNoise,
        admit: () => ({ device: { id: 'synthetic-phone-1', name: HELLO.name }, body: { v: 1, name: NAME } }),
        onReady: (_device, _body) => {
          return (service, duplex) => {
            if (service !== 'dsh' && service !== 'agents') return null;
            bridge.accept(service, duplex);
            if (service === 'dsh') resolve();
            return duplex;
          };
        },
        pingMs: 4000,
        handshakeMs: 8000
      });
    });

    peer = new GoPeer(pair.clientSide);
    const established = (async () => {
      peer.start();
      const body = await peer.handshake();
      assert.equal(body.v, 1);
      const cookie = await handshakeDshLogin(peer);
      await hostReady;
      const muxSocket = openGoStream(peer, 5, 'dsh');
      negotiation = await openBundledWebSocket(muxSocket, cookie);
      ws = negotiation.ws;
    })();
    await established;
    assert.equal(negotiation.perMessageDeflateOffered, CLIENT_DEFLATE);
    assert.equal(negotiation.negotiatedExtensions === 'permessage-deflate', CLIENT_DEFLATE);

    const waitFor = (name, minimum) => new Promise(resolve => {
      const check = () => {
        if (recordsArrived(name) >= minimum) {
          clearInterval(timer);
          resolve();
        }
      };
      const timer = setInterval(check, 5);
      timer.unref?.();
      check();
    });
    const recordsArrived = name => ({
      live: scenario.records.liveReceived.length,
      control: scenario.records.controlReceived.length,
      snapshots: Number(scenario.records.snapshots.large.receivedAt !== null) +
        Number(scenario.records.snapshots.other.receivedAt !== null),
      ends: scenario.records.ended.size
    }[name] ?? 0);

    ws.on('message', (data, isBinary) => {
      const arrivedAt = performance.now();
      if (isBinary) { scenario.records.errors.push('unexpected binary frame'); return; }
      let frame;
      try {
        frame = JSON.parse(Buffer.isBuffer(data) ? data.toString('utf8') : String(data));
      } catch (error) {
        scenario.records.errors.push(`invalid JSON: ${error.message}`);
        return;
      }
      if (frame.type === 'item') {
        const value = frame.value;
        if (value?.type === 'assistant-stream') {
          const seq = value.frame.index;
          const emittedAt = scenario.records.liveEmitted.get(seq);
          const sample = { seq, emittedAt, receivedAt: arrivedAt, latencyMs: arrivedAt - emittedAt };
          scenario.records.liveReceived.push(sample);
        } else if (value?.type === 'control') {
          const seq = value.seq;
          const emittedAt = scenario.records.controlEmitted.get(seq);
          const sample = { seq, emittedAt, receivedAt: arrivedAt, latencyMs: arrivedAt - emittedAt };
          scenario.records.controlReceived.push(sample);
        } else if (value?.type === 'snapshot') {
          const label = value.session.id === 'large-session' ? 'large' : 'other';
          const snapshot = scenario.records.snapshots[label];
          assert.equal(value.value.length, snapshot.data.length, `${label} snapshot length`);
          const digest = createHash('sha256').update(value.value).digest('hex');
          assert.equal(digest, snapshot.digest, `${label} snapshot digest`);
          snapshot.receivedAt = arrivedAt;
          snapshot.parsedAt = performance.now();
          snapshot.value = undefined;
        } else if (value?.type === 'snapshot-tail') {
          const label = value.sessionId;
          scenario.records.snapshots[label].tailAt = arrivedAt;
        }
      } else if (frame.type === 'end') {
        scenario.records.ended.add(frame.streamId);
      } else if (frame.type === 'error') {
        scenario.records.errors.push(`mux error on ${frame.streamId}: ${JSON.stringify(frame.error)}`);
      }
    });
    ws.on('error', error => scenario.records.errors.push(`WebSocket error: ${error.message}`));

    // Begin thin live traffic plus its control channel before injecting the
    // large snapshots.  The raw socket stays readable until the WebSocket is up
    // and then gets the bounded phone reader.
    reader = attachBoundedReader(pair.clientSide, PHONE_READ_PAUSE_MS, PHONE_READ_BATCH_BYTES);
    const sendOpen = (streamId, endpoint, args) => {
      ws.send(JSON.stringify({ type: 'open', streamId, endpoint, payload: { args } }));
    };

    const liveProducer = scenario.runLiveProducer();
    const controlProducer = scenario.runControlProducer();
    sendOpen('live', 'session/follow', { kind: 'live', sessionId: 'live-session', request: { assistantStream: true } });
    sendOpen('control', 'session/control', { kind: 'control', sessionId: 'live-session' });

    // Wait until a handful of live frames crossed the link so the initial
    // (pre-stall) baseline is visible in the report.
    await new Promise(resolve => {
      const check = () => { if (scenario.records.liveReceived.length >= 5) { clearInterval(timer); resolve(); } };
      const timer = setInterval(check, 5);
      check();
    });
    sendOpen('large', 'session/follow', { kind: 'large', sessionId: 'large-session' });
    sendOpen('other', 'session/follow', { kind: 'other', sessionId: 'other-session' });

    const expectedFrames = LIVE_FRAME_COUNT + CONTROL_FRAME_COUNT;
    await waitFor('live', LIVE_FRAME_COUNT);
    await waitFor('control', CONTROL_FRAME_COUNT);
    await waitFor('snapshots', 2);
    await liveProducer;
    await controlProducer;
    await delay(40);

    const records = scenario.records;
    assert.deepEqual(records.errors, []);
    assert.equal(peer.frameError, undefined);
    assert.equal(peer.closed, false, 'synthetic LAN connection stays open');
    assert.equal(ws.readyState, bundledWs.WebSocket.OPEN);
    assert.equal(records.liveReceived.length, LIVE_FRAME_COUNT, 'every assistant-stream frame delivered');
    assert.equal(records.controlReceived.length, CONTROL_FRAME_COUNT, 'every control frame delivered');
    assert.deepEqual(records.liveReceived.map(sample => sample.seq),
      Array.from({ length: LIVE_FRAME_COUNT }, (_, index) => index + 1), 'assistant-stream order has no gaps or duplicates');
    assert.deepEqual(records.controlReceived.map(sample => sample.seq),
      Array.from({ length: CONTROL_FRAME_COUNT }, (_, index) => index + 1), 'control order has no gaps or duplicates');
    for (const sample of [...records.liveReceived, ...records.controlReceived]) {
      assert.ok(Number.isFinite(sample.emittedAt), `frame seq ${sample.seq} was emitted before delivery`);
      assert.ok(sample.receivedAt >= sample.emittedAt, `frame seq ${sample.seq} arrived after it was emitted`);
    }
    assert.ok(records.snapshots.large.receivedAt !== null && records.snapshots.other.receivedAt !== null);
    assert.ok(records.snapshots.large.tailAt > records.snapshots.large.receivedAt);
    assert.ok(records.snapshots.other.tailAt > records.snapshots.other.receivedAt);
    assert.ok(records.ended.has('large') && records.ended.has('other'), 'large snapshots ended cleanly');
    assert.equal(records.liveReceived.length + records.controlReceived.length, expectedFrames);
    for (const stream of peer.streams()) {
      assert.equal(stream.windowViolation, 0, `Go receive window was never exceeded (stream ${stream.id})`);
    }

    const liveReport = latencyReport(records.liveReceived);
    const controlReport = latencyReport(records.controlReceived);
    const beforeSnapshot = records.liveReceived.filter(sample =>
      scenario.records.snapshots.large.startedAt === null ||
      sample.emittedAt < scenario.records.snapshots.large.startedAt);
    const afterSnapshotStarted = records.liveReceived.filter(sample =>
      scenario.records.snapshots.large.startedAt !== null &&
      sample.emittedAt >= scenario.records.snapshots.large.startedAt);
    const afterSnapshotCompleted = records.liveReceived.filter(sample =>
      records.snapshots.large.receivedAt !== null &&
      sample.receivedAt >= records.snapshots.large.receivedAt &&
      scenario.records.snapshots.large.startedAt !== null &&
      sample.emittedAt >= scenario.records.snapshots.large.startedAt);
    const large = records.snapshots.large;
    const other = records.snapshots.other;
    const summary = {
      scenario: {
        assistantFrames: LIVE_FRAME_COUNT,
        assistantPeriodMs: LIVE_INTERVAL_MS,
        controlFrames: CONTROL_FRAME_COUNT,
        snapshotsMiB: [LARGE_SNAPSHOT_BYTES / 1048576, OTHER_SNAPSHOT_BYTES / 1048576],
        simulatedPhoneReadPauseMs: PHONE_READ_PAUSE_MS,
        simulatedPhoneReadBatchKiB: PHONE_READ_BATCH_BYTES / 1024,
        rawSocketBufferKiB: RAW_SOCKET_BUFFER_BYTES / 1024,
        rawSocketBytesReadKiB: round(reader.stats.bytes / 1024),
        rawSocketPauses: reader.stats.pauses
      },
      websocket: {
        clientPerMessageDeflateOffered: negotiation.perMessageDeflateOffered,
        negotiatedExtensions: negotiation.negotiatedExtensions,
        upgradeSecWebSocketExtensionsHeader: negotiation.upgradeExtensionHeader
      },
      assistant: liveReport,
      control: controlReport,
      assistantBeforeLargeStarted: latencyReport(beforeSnapshot),
      assistantEmittedAfterLargeStarted: latencyReport(afterSnapshotStarted),
      assistantEmittedAfterLargeStartedAndReceivedAfterLarge: afterSnapshotCompleted.length,
      snapshots: {
        large: {
          bytes: LARGE_SNAPSHOT_BYTES,
          queuedToReceivedMs: round(large.receivedAt - large.startedAt),
          clientDecodeMs: round(large.parsedAt - large.receivedAt)
        },
        other: {
          bytes: OTHER_SNAPSHOT_BYTES,
          queuedToReceivedMs: round(other.receivedAt - other.startedAt),
          clientDecodeMs: round(other.parsedAt - other.receivedAt)
        }
      },
      order: {
        liveFramesReceivedBeforeLargeSnapshot: records.liveReceived.filter(sample =>
          sample.receivedAt < large.receivedAt).length,
        liveFramesReceivedAfterLargeSnapshot: records.liveReceived.filter(sample =>
          sample.receivedAt >= large.receivedAt).length,
        controlFramesReceivedAfterLargeSnapshot: records.controlReceived.filter(sample =>
          sample.receivedAt >= large.receivedAt).length
      }
    };
    t.diagnostic(`LAN mux synthetic benchmark ${JSON.stringify(summary)}`);
    const maxLive = liveReport.maxMs;
    t.diagnostic(
      `Small-frame stall: max assistant latency ${maxLive} ms (p95 ${liveReport.p95Ms} ms, ` +
      `${liveReport.over500ms}/${LIVE_FRAME_COUNT} frames >= ${STALL_REPORT_MS} ms, ` +
      `max arrival gap ${liveReport.maxArrivalGapMs} ms); ` +
      `control max ${controlReport.maxMs} ms; ` +
      `large snapshot ${summary.snapshots.large.queuedToReceivedMs} ms to receive + ` +
      `${summary.snapshots.large.clientDecodeMs} ms to decode.`
    );
  });
