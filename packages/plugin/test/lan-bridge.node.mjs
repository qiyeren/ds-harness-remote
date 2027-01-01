import test from 'node:test';
import assert from 'node:assert/strict';
import http from 'node:http';
import { EventEmitter } from 'node:events';
import { Duplex, PassThrough } from 'node:stream';
import { randomBytes, createHash } from 'node:crypto';
import { createGoBridge } from '../go-lan/bridge.mjs';

const TOKEN = 'test-handshake-token-7f3a';
const VERSION = '9.9.9-test.1';
const NAME = 'Test Desktop';
const DSH_HOST = '127.0.0.1:43127';
const AGENTS_COOKIE = 'dsh-go-agents-auth';

const delay = ms => new Promise(resolve => setTimeout(resolve, ms));

async function waitFor(predicate, label = 'condition', timeout = 2000) {
  const deadline = Date.now() + timeout;
  while (Date.now() < deadline) {
    if (predicate()) return;
    await delay(5);
  }
  assert.fail(`Timed out waiting for ${label}`);
}

function makePipe() {
  let clientSide;
  let serverSide;
  const toServer = new PassThrough();
  const toClient = new PassThrough();
  const wire = (incoming, outgoing, peer) => new Duplex({
    read() {},
    write(chunk, encoding, callback) {
      if (outgoing.destroyed) { callback(new Error('Pipe closed.')); return; }
      outgoing.write(chunk, encoding, callback);
    },
    final(callback) {
      if (!outgoing.destroyed) outgoing.end();
      callback();
    },
    destroy(error, callback) {
      incoming.destroy();
      outgoing.destroy();
      const other = peer();
      if (other && !other.destroyed) other.destroy();
      callback(error);
    },
  });
  serverSide = wire(toServer, toClient, () => clientSide);
  clientSide = wire(toClient, toServer, () => serverSide);
  const forward = (source, target) => {
    source.on('data', chunk => { if (!target.destroyed && !target.writableEnded) target.push(chunk); });
    source.on('end', () => { if (!target.destroyed && !target.writableEnded) target.push(null); });
  };
  forward(toServer, serverSide);
  forward(toClient, clientSide);
  serverSide.on('error', () => {});
  clientSide.on('error', () => {});
  return {
    serverSide,
    clientSide,
    destroy() {
      if (!serverSide.destroyed) serverSide.destroy();
      if (!clientSide.destroyed) clientSide.destroy();
    },
  };
}

function controlledQueue() {
  const queue = [];
  const waiters = [];
  let ended = false;
  return {
    push(value) {
      if (ended) return;
      if (waiters.length) waiters.shift().resolve({ done: false, value });
      else queue.push(value);
    },
    end() {
      if (ended) return;
      ended = true;
      while (waiters.length) waiters.shift().resolve({ done: true, value: undefined });
    },
    [Symbol.asyncIterator]() {
      return {
        next() {
          if (queue.length) return Promise.resolve({ done: false, value: queue.shift() });
          if (ended) return Promise.resolve({ done: true, value: undefined });
          return new Promise(resolve => waiters.push({ resolve }));
        },
        return() {
          ended = true;
          queue.length = 0;
          while (waiters.length) waiters.shift().resolve({ done: true, value: undefined });
          return Promise.resolve({ done: true, value: undefined });
        },
      };
    },
  };
}

function makeHarness({ token = TOKEN, version = VERSION, name = NAME } = {}) {
  const recorded = { dispatch: [], streams: [] };
  const dispatch = async (endpoint, payload, signal) => {
    recorded.dispatch.push({ endpoint, payload, signal });
    switch (endpoint) {
      case 'remoteUploads/upload':
        return {ok:true,value:{status:200,json:{ok:true,value:{name:payload.args.payload.name}}}};
      case 'session/list':
        return { ok: true, value: { sessions: [{ id: 's1', title: 'LAN chat' }, { id: 's2', title: 'Second' }] } };
      case 'session/prompt':
        return { ok: true, value: { messageId: 'm-from-prompt' } };
      case 'userQuestions/answer':
        return { ok: true, value: { accepted: true } };
      case '$events/result':
        return { ok: true, value: { applied: true } };
      case 'session/cancel':
        return { ok: true };
      case 'fail/structured':
        return { ok: false, error: { code: 'PERMISSION_DENIED', message: 'Not allowed here.', details: { scope: 'session' } } };
      case 'fail/throw':
        throw new Error('sensitive sample-private-marker.key');
      case 'fail/invalid':
        return null;
      default:
        return { ok: false, error: { code: 'NOT_FOUND', message: 'No such endpoint.', details: {} } };
    }
  };
  const openStream = async (endpoint, payload, uplink, signal) => {
    const call = { endpoint, payload, uplink, signal, cleaned: false };
    recorded.streams.push(call);
    if (endpoint === '$events') {
      const control = controlledQueue();
      call.control = control;
      const stop = () => control.end();
      signal.addEventListener('abort', stop, { once: true });
      return (async function* () {
        try {
          yield { type: 'ready', clientId: 'client-1', host: { home: 'example-home' } };
          for await (const item of control) yield item;
        } finally {
          signal.removeEventListener('abort', stop);
          call.cleaned = true;
        }
      })();
    }
    if (endpoint === 'session/follow') {
      const args = payload?.args ?? {};
      if (args.reject) throw Object.assign(new Error('Unavailable on this connection.'), { code: 'METHOD_NOT_ALLOWED' });
      return (async function* () {
        try {
          yield { type: 'snapshot', session: { id: args.sessionId ?? 's1' }, revision: 3 };
          if (typeof args.padding === 'number' && args.padding > 0) {
            yield { type: 'snapshot', padding: 'x'.repeat(args.padding) };
          }
          for await (const item of uplink) {
            if (item === 'finish') break;
            yield { type: 'uplinkEcho', value: item };
          }
          yield { type: 'done' };
        } finally {
          call.cleaned = true;
        }
      })();
    }
    if (endpoint === 'session/control') {
      return (async function* () {
        try {
          yield { type: 'controlReady' };
          await new Promise(resolve => {
            if (signal.aborted) resolve();
            else signal.addEventListener('abort', resolve, { once: true });
          });
        } finally {
          call.cleaned = true;
        }
      })();
    }
    if (endpoint === 'session/delayed') {
      const wait = payload?.args?.delayMs ?? 80;
      return (async function* () {
        try {
          await delay(wait);
          yield { type: 'delayedStart' };
          for await (const item of uplink) {
            yield { type: 'delayedEcho', value: item };
          }
          yield { type: 'delayedDrained' };
        } finally {
          call.cleaned = true;
        }
      })();
    }
    if (endpoint === 'session/huge') {
      return (async function* () {
        try {
          yield { type: 'snapshot', padding: 'x'.repeat(payload.args.padding) };
          yield { type: 'never' };
        } finally {
          call.cleaned = true;
        }
      })();
    }
    throw Object.assign(new Error('Unavailable on this connection.'), { code: 'METHOD_NOT_ALLOWED' });
  };

  const pipes = [];
  let wss;
  class InjectedWss extends TinyWebSocketServer {
    constructor(options) {
      super(options);
      wss = this;
    }
  }
  const bridge = createGoBridge({ token, version, name, dispatch, openStream, WebSocketServer: InjectedWss });
  return {
    bridge,
    get wss() { return wss; },
    token,
    version,
    name,
    recorded,
    pipes,
    acceptPair(service) {
      const pair = makePipe();
      pipes.push(pair);
      bridge.accept(service, pair.serverSide);
      return pair;
    },
    cleanup() {
      bridge.close();
      for (const pair of pipes) pair.destroy();
    },
  };
}

function setup(t) {
  const harness = makeHarness();
  t.after(() => harness.cleanup());
  return harness;
}

function augmentClientSocket(duplex) {
  for (const name of ['setTimeout', 'setNoDelay', 'setKeepAlive']) {
    if (typeof duplex[name] !== 'function') duplex[name] = function stub() { return this; };
  }
  if (typeof duplex.ref !== 'function') duplex.ref = function ref() { return this; };
  if (typeof duplex.unref !== 'function') duplex.unref = function unref() { return this; };
}

function sendHttp(pair, { method = 'GET', path = '/', headers = {}, body } = {}) {
  return new Promise((resolve, reject) => {
    augmentClientSocket(pair.clientSide);
    const agent = new http.Agent({ keepAlive: false });
    agent.createConnection = () => pair.clientSide;
    const req = http.request({ host: '127.0.0.1', port: 43127, method, path, headers, agent }, res => {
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

async function request(harness, service, options = {}, existingPair = null) {
  const pair = existingPair ?? harness.acceptPair(service);
  return await sendHttp(pair, options);
}

async function discover(harness) {
  const response = await request(harness, 'agents', {
    path: '/dsh-go/v1/dsh',
    headers: { Cookie: `${AGENTS_COOKIE}=${harness.token}` },
  });
  assert.equal(response.status, 200);
  return response.json();
}

async function loginDsh(harness, launchToken, headers = {}) {
  return await request(harness, 'dsh', {
    path: `/?token=${encodeURIComponent(launchToken)}`,
    headers: { Host: DSH_HOST, ...headers },
  });
}

async function connectDsh(harness) {
  const info = await discover(harness);
  const login = await loginDsh(harness, info.token);
  assert.equal(login.status, 303);
  return { info, cookie: login.headers['set-cookie'][0].split(';', 1)[0], setCookie: login.headers['set-cookie'][0] };
}

async function rpc(harness, cookie, endpoint, payload, options = {}) {
  const rpcId = options.rpcId ?? `rpc-${endpoint}-${Math.random().toString(16).slice(2)}`;
  return await request(harness, 'dsh', {
    method: 'POST',
    path: `/api/${endpoint}`,
    headers: { Host: DSH_HOST, Cookie: cookie, 'Content-Type': 'application/json', ...(options.headers ?? {}) },
    body: options.rawBody ?? JSON.stringify({ type: 'client-request', rpcId, method: endpoint, payload }),
  });
}

// ---------------------------------------------------------------------------
// Minimal RFC 6455 server/client used only to inject the WebSocketServer
// dependency.  It keeps the tests in-memory and dependency-free; production
// uses the real `ws` constructor via the same handleUpgrade(ws, req, cb) API.
// ---------------------------------------------------------------------------

const WS_GUID = '258EAFA5-E914-47DA-95CA-C5AB0DC85B11';

function encodeFrame(opcode, payload, masked) {
  const length = payload.length;
  let header;
  if (length < 126) {
    header = Buffer.from([0x80 | opcode, (masked ? 0x80 : 0) | length]);
  } else if (length < 65536) {
    header = Buffer.alloc(4);
    header[0] = 0x80 | opcode;
    header[1] = (masked ? 0x80 : 0) | 126;
    header.writeUInt16BE(length, 2);
  } else {
    header = Buffer.alloc(10);
    header[0] = 0x80 | opcode;
    header[1] = (masked ? 0x80 : 0) | 127;
    header.writeBigUInt64BE(BigInt(length), 2);
  }
  if (!masked) return Buffer.concat([header, payload]);
  const mask = randomBytes(4);
  const body = Buffer.from(payload);
  for (let i = 0; i < body.length; i++) body[i] ^= mask[i % 4];
  return Buffer.concat([header, mask, body]);
}

function parseFrames(state, chunk, expectMasked, onFrame) {
  state.buffer = state.buffer.length ? Buffer.concat([state.buffer, chunk]) : Buffer.from(chunk);
  for (;;) {
    const buffer = state.buffer;
    if (buffer.length < 2) return;
    const fin = (buffer[0] & 0x80) !== 0;
    const opcode = buffer[0] & 0x0f;
    const masked = (buffer[1] & 0x80) !== 0;
    let length = buffer[1] & 0x7f;
    let offset = 2;
    if (length === 126) {
      if (buffer.length < 4) return;
      length = buffer.readUInt16BE(2);
      offset = 4;
    } else if (length === 127) {
      if (buffer.length < 10) return;
      const big = buffer.readBigUInt64BE(2);
      if (big > BigInt(Number.MAX_SAFE_INTEGER)) { onFrame(null, opcode, Buffer.alloc(0)); return; }
      length = Number(big);
      offset = 10;
    }
    if (masked !== expectMasked) { onFrame(null, opcode, Buffer.alloc(0)); return; }
    let mask = null;
    if (masked) {
      if (buffer.length < offset + 4) return;
      mask = buffer.subarray(offset, offset + 4);
      offset += 4;
    }
    if (length > state.maxPayload) {
      if (state.onOversize) state.onOversize();
      return;
    }
    if (buffer.length < offset + length) return;
    const payload = Buffer.from(buffer.subarray(offset, offset + length));
    if (mask) for (let i = 0; i < payload.length; i++) payload[i] ^= mask[i % 4];
    state.buffer = buffer.subarray(offset + length);
    onFrame(fin, opcode, payload);
    if (state.dead) return;
  }
}

class TinyServerWs extends EventEmitter {
  constructor(socket, options = {}) {
    super();
    this.socket = socket;
    this.readyState = 1;
    this.maxPayload = options.maxPayload ?? 16 * 1024 * 1024;
    this.buffer = Buffer.alloc(0);
    this.fragments = null;
    this.fragmentOpcode = 0;
    this.closedEmitted = false;
    this.closeTimer = null;
    const onData = chunk => {
      parseFrames(this, chunk, true, (fin, opcode, payload) => {
        if (fin === null) { this.terminate(); return; }
        this._onFrame(fin, opcode, payload);
      });
    };
    socket.on('data', onData);
    socket.on('error', () => this._emitClose(1006, ''));
    socket.on('close', () => this._emitClose(1006, ''));
    socket.on('end', () => this._emitClose(1006, ''));
  }

  _write(opcode, payload) {
    if (this.socket.destroyed || this.socket.writableEnded) return false;
    try { this.socket.write(encodeFrame(opcode, payload, false)); return true; } catch { return false; }
  }

  _onFrame(fin, opcode, payload) {
    if (opcode === 0) {
      if (!this.fragments) { this.terminate(); return; }
      this.fragments.push(payload);
      if (fin) {
        const full = Buffer.concat(this.fragments);
        const op = this.fragmentOpcode;
        this.fragments = null;
        this.emit('message', full, op === 2);
      }
      return;
    }
    if (opcode === 1 || opcode === 2) {
      if (this.fragments) { this.terminate(); return; }
      if (!fin) { this.fragments = [payload]; this.fragmentOpcode = opcode; return; }
      this.emit('message', payload, opcode === 2);
      return;
    }
    if (opcode === 8) {
      let code = 1005;
      let reason = '';
      if (payload.length >= 2) { code = payload.readUInt16BE(0); reason = payload.subarray(2).toString('utf8'); }
      if (this.readyState === 1) this._write(8, payload.subarray(0, 2));
      this.readyState = 3;
      try { this.socket.end(); } catch { /* ignore */ }
      this._emitClose(code, reason);
      return;
    }
    if (opcode === 9) { if (this.readyState === 1) this._write(10, payload); return; }
    if (opcode === 10) return;
    this.terminate();
  }

  _emitClose(code, reason) {
    if (this.closedEmitted) return;
    this.closedEmitted = true;
    this.readyState = 3;
    if (this.closeTimer) clearTimeout(this.closeTimer);
    this.emit('close', code, reason);
  }

  send(data, callback) {
    if (this.readyState !== 1) {
      if (callback) callback(new Error('WebSocket is not open.'));
      return;
    }
    const payload = Buffer.isBuffer(data) ? data : Buffer.from(String(data), 'utf8');
    try {
      this.socket.write(encodeFrame(1, payload, false), error => { if (callback) callback(error || undefined); });
    } catch (error) {
      if (callback) callback(error);
    }
  }

  close(code = 1000, reason = '') {
    if (this.readyState !== 1) return;
    this.readyState = 2;
    const reasonBuffer = Buffer.from(String(reason), 'utf8').subarray(0, 123);
    const payload = Buffer.alloc(2 + reasonBuffer.length);
    payload.writeUInt16BE(code, 0);
    reasonBuffer.copy(payload, 2);
    this._write(8, payload);
    this.closeTimer = setTimeout(() => this.terminate(), 500);
    this.closeTimer.unref?.();
  }

  terminate() {
    if (!this.socket.destroyed) {
      try { this.socket.destroy(); } catch { /* ignore */ }
    }
    this._emitClose(1006, '');
  }
}

class TinyWebSocketServer extends EventEmitter {
  constructor(options = {}) {
    super();
    this.options = options;
    this.connections = new Set();
    this.closeCalls = 0;
  }

  handleUpgrade(req, socket, head, callback) {
    const key = req.headers['sec-websocket-key'];
    if (req.method !== 'GET' || typeof key !== 'string' || !key || String(req.headers.upgrade || '').toLowerCase() !== 'websocket' || String(req.headers['sec-websocket-version']) !== '13') {
      try { socket.end('HTTP/1.1 400 Bad Request\r\nConnection: close\r\nContent-Length: 0\r\n\r\n'); } catch { /* ignore */ }
      return;
    }
    const accept = createHash('sha1').update(`${key}${WS_GUID}`).digest('base64');
    socket.write(`HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: ${accept}\r\n\r\n`);
    const ws = new TinyServerWs(socket, this.options);
    this.connections.add(ws);
    ws.once('close', () => this.connections.delete(ws));
    callback(ws, req);
    if (head && head.length) socket.emit('data', head);
  }

  close(callback) {
    this.closeCalls++;
    for (const ws of [...this.connections]) ws.terminate();
    if (callback) callback();
  }
}

class RawWsClient extends EventEmitter {
  constructor(pair, leftover) {
    super();
    this.pair = pair;
    this.socket = pair.clientSide;
    this.buffer = Buffer.alloc(0);
    this.fragments = null;
    this.fragmentOpcode = 0;
    this.queue = [];
    this.waiters = [];
    this.readyState = 1;
    this.closeInfo = null;
    this.closed = new Promise(resolve => { this._resolveClosed = resolve; });
    this.maxPayload = 64 * 1024 * 1024;
    socketOnData(this.socket, chunk => {
      parseFrames(this, chunk, false, (fin, opcode, payload) => {
        if (fin === null) { this.terminate(); return; }
        this._onFrame(fin, opcode, payload);
      });
    });
    const onGone = () => this._finishClose(1006, '');
    this.socket.on('error', onGone);
    this.socket.on('close', onGone);
    this.socket.on('end', onGone);
    if (leftover && leftover.length) this.socket.emit('data', leftover);
  }

  static handshake(pair, headers = {}) {
    return new Promise((resolve, reject) => {
      const lower = Object.fromEntries(Object.entries(headers).map(([key, value]) => [key.toLowerCase(), value]));
      const host = lower.host ?? DSH_HOST;
      const cookie = lower.cookie;
      const key = randomBytes(16).toString('base64');
      const expectedAccept = createHash('sha1').update(`${key}${WS_GUID}`).digest('base64');
      const lines = [
        'GET /api/remote.mux HTTP/1.1',
        `Host: ${host}`,
        'Upgrade: websocket',
        'Connection: Upgrade',
        `Sec-WebSocket-Key: ${key}`,
        'Sec-WebSocket-Version: 13',
      ];
      if (cookie !== undefined) lines.push(`Cookie: ${cookie}`);
      if (lower.origin !== undefined) lines.push(`Origin: ${lower.origin}`);
      lines.push('', '');
      let buffer = Buffer.alloc(0);
      let settled = false;
      const cleanup = () => {
        pair.clientSide.off('data', onData);
        pair.clientSide.off('error', onError);
        pair.clientSide.off('close', onGone);
      };
      const fail = error => { if (settled) return; settled = true; cleanup(); reject(error); };
      const onError = () => fail(new Error('Connection failed during WebSocket handshake.'));
      const onGone = () => fail(new Error('Connection closed during WebSocket handshake.'));
      const onData = chunk => {
        buffer = Buffer.concat([buffer, chunk]);
        const end = buffer.indexOf('\r\n\r\n');
        if (end < 0) return;
        const head = buffer.subarray(0, end).toString('latin1');
        const linesOut = head.split('\r\n');
        const status = Number(linesOut[0].split(' ')[1]);
        if (status !== 101) {
          settled = true;
          cleanup();
          pair.destroy();
          const error = new Error(`WebSocket rejected with HTTP ${status}.`);
          error.status = status;
          reject(error);
          return;
        }
        const map = new Map();
        for (const line of linesOut.slice(1)) {
          const at = line.indexOf(':');
          if (at > 0) map.set(line.slice(0, at).trim().toLowerCase(), line.slice(at + 1).trim());
        }
        if (map.get('sec-websocket-accept') !== expectedAccept) {
          settled = true;
          cleanup();
          pair.destroy();
          reject(new Error('Bad Sec-WebSocket-Accept.'));
          return;
        }
        settled = true;
        cleanup();
        const leftover = buffer.subarray(end + 4);
        resolve(new RawWsClient(pair, leftover));
      };
      pair.clientSide.on('data', onData);
      pair.clientSide.on('error', onError);
      pair.clientSide.on('close', onGone);
      pair.clientSide.write(lines.join('\r\n'));
    });
  }

  _sendFrame(opcode, payload = Buffer.alloc(0)) {
    if (this.socket.destroyed) return false;
    try { this.socket.write(encodeFrame(opcode, payload, true)); return true; } catch { return false; }
  }

  sendRaw(text, binary = false) {
    if (this.readyState !== 1) throw new Error('WebSocket is not open.');
    const payload = Buffer.isBuffer(text) ? text : Buffer.from(String(text), 'utf8');
    return this._sendFrame(binary ? 2 : 1, payload);
  }

  sendJson(frame) {
    return this.sendRaw(JSON.stringify(frame));
  }

  _push(value) {
    if (this.waiters.length) this.waiters.shift().resolve(value);
    else this.queue.push(value);
  }

  nextFrame(timeout = 3000) {
    if (this.queue.length) return Promise.resolve(this.queue.shift());
    if (this.closeInfo) return Promise.reject(new Error('WebSocket is closed.'));
    return new Promise((resolve, reject) => {
      const waiter = { resolve: value => { clearTimeout(waiter.timer); resolve(value); }, reject: error => { clearTimeout(waiter.timer); reject(error); } };
      if (timeout > 0) {
        waiter.timer = setTimeout(() => {
          const index = this.waiters.indexOf(waiter);
          if (index >= 0) this.waiters.splice(index, 1);
          reject(new Error('Timed out waiting for a WebSocket frame.'));
        }, timeout);
        waiter.timer.unref?.();
      }
      this.waiters.push(waiter);
    });
  }

  _onFrame(fin, opcode, payload) {
    if (opcode === 0) {
      if (!this.fragments) { this.terminate(); return; }
      this.fragments.push(payload);
      if (fin) {
        const full = Buffer.concat(this.fragments);
        const op = this.fragmentOpcode;
        this.fragments = null;
        this._deliver(op, full);
      }
      return;
    }
    if (opcode === 1 || opcode === 2) {
      if (!fin) { this.fragments = [payload]; this.fragmentOpcode = opcode; return; }
      this._deliver(opcode, payload);
      return;
    }
    if (opcode === 8) {
      let code = 1005;
      let reason = '';
      if (payload.length >= 2) { code = payload.readUInt16BE(0); reason = payload.subarray(2).toString('utf8'); }
      if (this.readyState === 1) this._sendFrame(8, payload.subarray(0, Math.min(payload.length, 2 + 123)));
      this.readyState = 3;
      this._finishClose(code, reason);
      try { this.socket.end(); } catch { /* ignore */ }
      return;
    }
    if (opcode === 9) { this._sendFrame(10, payload); return; }
    if (opcode === 10) return;
    this.terminate();
  }

  _deliver(opcode, payload) {
    if (opcode === 2) {
      this._push({ binary: true, value: payload });
      return;
    }
    const text = payload.toString('utf8');
    let json;
    try { json = JSON.parse(text); } catch { json = undefined; }
    this._push({ text, json });
  }

  _finishClose(code, reason) {
    if (this.closeInfo) return;
    this.closeInfo = { code, reason };
    this.readyState = 3;
    this._resolveClosed(this.closeInfo);
    for (const waiter of this.waiters.splice(0)) waiter.reject(new Error('WebSocket is closed.'));
    this.emit('close', code, reason);
  }

  async close(code = 1000, reason = '') {
    if (this.readyState === 1) {
      this.readyState = 2;
      const reasonBuffer = Buffer.from(String(reason), 'utf8').subarray(0, 123);
      const payload = Buffer.alloc(2 + reasonBuffer.length);
      payload.writeUInt16BE(code, 0);
      reasonBuffer.copy(payload, 2);
      this._sendFrame(8, payload);
    }
    return await this.closed;
  }

  terminate() {
    this.pair.destroy();
    this._finishClose(1006, '');
  }
}

function socketOnData(socket, listener) {
  socket.on('data', listener);
}

async function openMux(harness, headers) {
  const pair = harness.acceptPair('dsh');
  return await RawWsClient.handshake(pair, headers);
}

async function expectMuxRejected(harness, headers, status) {
  const pair = harness.acceptPair('dsh');
  let error;
  try {
    await RawWsClient.handshake(pair, headers);
  } catch (caught) {
    error = caught;
  }
  assert.ok(error, 'expected WebSocket handshake rejection');
  assert.equal(error.status, status);
}

async function readyMux(harness) {
  const { cookie } = await connectDsh(harness);
  const ws = await openMux(harness, { Cookie: cookie, Host: DSH_HOST });
  ws.sendJson({ type: 'open', streamId: 'events', endpoint: '$events', payload: { args: {} } });
  const ready = await ws.nextFrame();
  assert.deepEqual(ready.json, {
    type: 'item',
    streamId: 'events',
    value: { type: 'ready', clientId: 'client-1', host: { home: 'example-home' } },
  });
  return { ws, cookie };
}

function isJsonResponse(response, status = 200) {
  assert.equal(response.status, status);
  assert.match(String(response.headers['content-type']), /^application\/json\b/);
}

// ---------------------------------------------------------------------------
// Gateway `agents` service: ping, discovery, original-credential checks.
// ---------------------------------------------------------------------------

test('agents service requires the original cookie or bearer and answers Go ping/discovery', async t => {
  const h = setup(t);

  for (const headers of [{}, { Cookie: `${AGENTS_COOKIE}=wrong` }, { Authorization: 'Bearer wrong' }, { Cookie: `${AGENTS_COOKIE}=${TOKEN}; other=1` }]) {
    const ping = await request(h, 'agents', { path: '/dsh-go/v1/agent-host?ping=1', headers });
    if (headers.Cookie === `${AGENTS_COOKIE}=${TOKEN}; other=1`) {
      isJsonResponse(ping);
      assert.equal(ping.json().v, 1);
    } else {
      isJsonResponse(ping, 401);
      assert.equal(ping.json().error.code, 'unauthorized');
    }
  }

  const wrong = await request(h, 'agents', { path: `/?token=not-${TOKEN}` });
  assert.equal(wrong.status, 401);
  assert.equal(wrong.headers['set-cookie'], undefined);
  const duplicate = await request(h, 'agents', { path: `/?token=${TOKEN}&token=${TOKEN}` });
  assert.equal(duplicate.status, 401);
  assert.equal(duplicate.headers['set-cookie'], undefined);

  const login = await request(h, 'agents', { path: `/?token=${TOKEN}` });
  assert.equal(login.status, 303);
  assert.equal(login.headers.location, '/');
  assert.ok(Array.isArray(login.headers['set-cookie']));
  const setCookie = login.headers['set-cookie'][0];
  assert.match(setCookie, new RegExp(`^${AGENTS_COOKIE}=${TOKEN};`));
  assert.match(setCookie, /HttpOnly/);
  assert.match(setCookie, /SameSite=Strict/);
  assert.match(setCookie, /Path=\//);
  const cookie = setCookie.split(';', 1)[0];

  const ping = await request(h, 'agents', { path: '/dsh-go/v1/agent-host?ping=1', headers: { Cookie: cookie } });
  isJsonResponse(ping);
  assert.deepEqual({ v: ping.json().v, version: ping.json().version, name: ping.json().name }, { v: 1, version: VERSION, name: NAME });
  assert.equal(Number.isInteger(ping.json().v), true);

  const bearer = await request(h, 'agents', { path: '/dsh-go/v1/agent-host?ping=1', headers: { Authorization: `Bearer ${TOKEN}` } });
  assert.equal(bearer.status, 200);
  assert.equal(bearer.json().v, 1);

  const service = await request(h, 'agents', { path: '/dsh-go/v1/agent-host', headers: { Cookie: cookie } });
  isJsonResponse(service);
  assert.equal(service.json().restarting, false);
  assert.equal(typeof service.json().autostart, 'object');

  const infoResponse = await request(h, 'agents', { path: '/dsh-go/v1/dsh', headers: { Cookie: cookie } });
  isJsonResponse(infoResponse);
  const info = infoResponse.json();
  assert.equal(info.installed, true);
  assert.equal(info.running, true);
  assert.equal(info.version, VERSION);
  assert.equal(Number.isInteger(info.port), true);
  assert.ok(info.port > 0 && info.port < 65536);
  assert.equal(typeof info.token, 'string');
  assert.ok(info.token.length >= 32);
  assert.notEqual(info.token, TOKEN);
  assert.notEqual(info.token, cookie);
  const again = await request(h, 'agents', { path: '/dsh-go/v1/dsh', headers: { Cookie: cookie } });
  assert.equal(again.json().token, info.token, 'launch token stays valid for this connection');
  assert.equal(again.json().port, info.port);

  const noAuthInfo = await request(h, 'agents', { path: '/dsh-go/v1/dsh' });
  assert.equal(noAuthInfo.status, 401);
  const management = await request(h, 'agents', { method: 'POST', path: '/dsh-go/v1/dsh', headers: { Cookie: cookie, 'Content-Type': 'application/json' }, body: '{"action":"stop"}' });
  assert.equal(management.status, 403);
  const hostManagement = await request(h, 'agents', { method: 'POST', path: '/dsh-go/v1/agent-host', headers: { Cookie: cookie }, body: '{"action":"restart"}' });
  assert.equal(hostManagement.status, 403);
  const unknown = await request(h, 'agents', { path: '/dsh-go/v1/other', headers: { Cookie: cookie } });
  assert.equal(unknown.status, 404);
  const badOrigin = await request(h, 'agents', { path: '/dsh-go/v1/agent-host?ping=1', headers: { Cookie: cookie, Host: 'lan.test', Origin: 'http://evil.test' } });
  assert.equal(badOrigin.status, 403);

  assert.equal(h.recorded.dispatch.length, 0);
  assert.equal(h.recorded.streams.length, 0);
});

// ---------------------------------------------------------------------------
// Virtual `dsh` service: launch-token login, Host fence, minimal boot graph.
// ---------------------------------------------------------------------------

test('dsh login issues its own scoped cookie and serves only a minimal boot graph', async t => {
  const h = setup(t);
  const info = await discover(h);

  const withoutHost = await request(h, 'dsh', { path: `/?token=${encodeURIComponent(info.token)}`, headers: { Host: '127.0.0.1:1' } });
  assert.equal(withoutHost.status, 403);
  assert.equal(withoutHost.headers['set-cookie'], undefined);
  const wrongOrigin = await loginDsh(h, info.token, { Origin: 'http://evil.test' });
  assert.equal(wrongOrigin.status, 403);
  assert.equal(wrongOrigin.headers['set-cookie'], undefined);
  const badToken = await loginDsh(h, 'wrong-launch-token');
  assert.equal(badToken.status, 401);
  assert.equal(badToken.headers['set-cookie'], undefined);
  const badTokenValue = await loginDsh(h, `${info.token}x`);
  assert.equal(badTokenValue.status, 401);
  const duplicateToken = await request(h, 'dsh', { path: `/?token=${encodeURIComponent(info.token)}&token=${encodeURIComponent(info.token)}`, headers: { Host: DSH_HOST } });
  assert.equal(duplicateToken.status, 401);
  assert.equal(duplicateToken.headers['set-cookie'], undefined);

  const login = await loginDsh(h, info.token);
  assert.equal(login.status, 303);
  assert.equal(login.headers.location, '/');
  const setCookie = login.headers['set-cookie'][0];
  assert.match(setCookie, /^dsh-auth-[A-Za-z0-9_-]+=v1\.[A-Za-z0-9_-]+;/);
  assert.match(setCookie, /HttpOnly/);
  assert.match(setCookie, /SameSite=Strict/);
  assert.match(setCookie, /Path=\//);
  assert.match(setCookie, /Max-Age=2592000/);
  const cookie = setCookie.split(';', 1)[0];
  assert.notEqual(cookie, TOKEN);
  assert.equal(cookie.includes(info.token), false);
  assert.equal(cookie.includes(TOKEN), false);

  // The launch token is reusable while this bridge is alive; a second login
  // issues an independent cookie and does not invalidate the first.
  const second = await loginDsh(h, info.token);
  assert.equal(second.status, 303);
  const secondSetCookie = second.headers['set-cookie'][0];
  assert.notEqual(secondSetCookie.split(';', 1)[0], cookie);

  const noCookie = await request(h, 'dsh', { path: '/', headers: { Host: DSH_HOST } });
  assert.equal(noCookie.status, 401);
  const wrongCookie = await request(h, 'dsh', { path: '/', headers: { Host: DSH_HOST, Cookie: 'dsh-auth-wrong=v1.wrong' } });
  assert.equal(wrongCookie.status, 401);
  const wrongHost = await request(h, 'dsh', { path: '/', headers: { Host: '127.0.0.1:9999', Cookie: cookie } });
  assert.equal(wrongHost.status, 403);
  const evilOrigin = await request(h, 'dsh', { path: '/', headers: { Host: DSH_HOST, Cookie: cookie, Origin: 'http://evil.test' } });
  assert.equal(evilOrigin.status, 403);
  const sameOrigin = await request(h, 'dsh', { path: '/', headers: { Host: DSH_HOST, Cookie: cookie, Origin: `http://${DSH_HOST}` } });
  assert.equal(sameOrigin.status, 200);

  for (const [label, activeCookie] of [['first', cookie], ['second', secondSetCookie.split(';', 1)[0]]]) {
    const boot = await request(h, 'dsh', { path: '/', headers: { Host: DSH_HOST, Cookie: activeCookie } });
    assert.equal(boot.status, 200, `${label} cookie remains valid`);
    assert.match(String(boot.headers['content-type']), /^text\/html\b/);
    const marker = 'globalThis["__DSH_BOOT__"] = ';
    const start = boot.text.indexOf(marker);
    assert.ok(start >= 0, 'boot graph assignment exists');
    const jsonStart = start + marker.length;
    const end = boot.text.indexOf(';</script>', jsonStart);
    assert.ok(end > jsonStart);
    const graph = JSON.parse(boot.text.slice(jsonStart, end));
    assert.equal(graph.release.version, VERSION);
    assert.equal(typeof graph.rev, 'string');
    assert.ok(graph.rev.length >= 8);
    assert.deepEqual(graph.entries, []);
    assert.equal(boot.text.includes('<script src'), false);
    assert.equal(boot.text.split('__DSH_BOOT__').length - 1, 1, 'only one boot graph is embedded');
  }

  assert.equal(h.recorded.dispatch.length, 0);
  assert.equal(h.recorded.streams.length, 0);
});

// ---------------------------------------------------------------------------
// HTTP RPC carrier: endpoint paths stay allowlist-checked by `dispatch`.
// ---------------------------------------------------------------------------

test('authenticated Go binary upload uses only the Remote upload route, preserving bytes and receipt', async t => {
  const h=setup(t);
  const {cookie}=await connectDsh(h);
  const bytes=Buffer.from([0,128,255]);
  const send=(Cookie,suffix='')=>request(h,'dsh',{method:'POST',path:'/api/session/uploadFileBinary?sessionId=demo&name=test.bin'+suffix,headers:{Host:DSH_HOST,Cookie,'Content-Type':'application/octet-stream'},body:bytes});
  assert.equal((await send('bad')).status,401);
  assert.equal((await send(cookie,'&sessionId=other')).status,400);
  const response=await send(cookie);
  assert.equal(response.status,200);
  assert.deepEqual(response.json(),{ok:true,value:{name:'test.bin'}});
  assert.equal(h.recorded.dispatch.length,1);
  assert.equal(h.recorded.dispatch[0].endpoint,'remoteUploads/upload');
  assert.deepEqual(h.recorded.dispatch[0].payload.args,{endpoint:'file',payload:{sessionId:'demo',name:'test.bin',data:bytes.toString('base64')}});
});

test('HTTP RPC forwards list, prompt and approval envelopes with exact endpoint and payload', async t => {
  const h = setup(t);
  const { cookie } = await connectDsh(h);

  const list = await rpc(h, cookie, 'session/list', { args: { limit: 20 } }, { rpcId: 'rpc-list-1' });
  isJsonResponse(list);
  assert.deepEqual(list.json(), {
    type: 'server-response',
    rpcId: 'rpc-list-1',
    result: { ok: true, value: { sessions: [{ id: 's1', title: 'LAN chat' }, { id: 's2', title: 'Second' }] } },
  });

  const prompt = await rpc(h, cookie, 'session/prompt', { args: { sessionId: 's1', text: 'hello from phone' } }, { rpcId: 'rpc-prompt-1' });
  isJsonResponse(prompt);
  assert.equal(prompt.json().rpcId, 'rpc-prompt-1');
  assert.deepEqual(prompt.json().result, { ok: true, value: { messageId: 'm-from-prompt' } });

  const approval = await rpc(h, cookie, '$events/result', { args: { clientId: 'client-1', requestId: 'approval-1', result: { decision: 'allow' } } }, { rpcId: 'rpc-approval-1' });
  isJsonResponse(approval);
  assert.equal(approval.json().rpcId, 'rpc-approval-1');
  assert.deepEqual(approval.json().result, { ok: true, value: { applied: true } });

  const answer = await rpc(h, cookie, 'userQuestions/answer', { args: { requestId: 'question-1', answers: [{ id: 'q1', value: 'yes' }] } });
  isJsonResponse(answer);
  assert.deepEqual(answer.json().result, { ok: true, value: { accepted: true } });

  const cancelled = await rpc(h, cookie, 'session/cancel', { args: { sessionId: 's1' } }, { rpcId: 'rpc-cancel-1' });
  assert.deepEqual(cancelled.json().result, { ok: true });
  assert.equal(Object.prototype.hasOwnProperty.call(cancelled.json().result, 'value'), false);

  assert.deepEqual(h.recorded.dispatch.map(entry => entry.endpoint), ['session/list', 'session/prompt', '$events/result', 'userQuestions/answer', 'session/cancel']);
  assert.deepEqual(h.recorded.dispatch[0].payload, { args: { limit: 20 } });
  assert.deepEqual(h.recorded.dispatch[1].payload, { args: { sessionId: 's1', text: 'hello from phone' } });
  assert.deepEqual(h.recorded.dispatch[2].payload, { args: { clientId: 'client-1', requestId: 'approval-1', result: { decision: 'allow' } } });
  for (const call of h.recorded.dispatch) {
    assert.equal(call.signal instanceof AbortSignal, true);
    assert.equal(call.signal.aborted, false);
  }
});

test('HTTP RPC preserves structured errors, hides thrown error details and rejects malformed calls without dispatch', async t => {
  const h = setup(t);
  const { cookie } = await connectDsh(h);

  const structured = await rpc(h, cookie, 'fail/structured', { args: {} }, { rpcId: 'rpc-fail-1' });
  isJsonResponse(structured);
  assert.deepEqual(structured.json().result, { ok: false, error: { code: 'PERMISSION_DENIED', message: 'Not allowed here.', details: { scope: 'session' } } });
  assert.equal(structured.json().rpcId, 'rpc-fail-1');

  const thrown = await rpc(h, cookie, 'fail/throw', { args: {} }, { rpcId: 'rpc-fail-2' });
  isJsonResponse(thrown);
  assert.deepEqual(thrown.json().result, { ok: false, error: { code: 'internal_error', message: 'Remote request failed.', details: {} } });
  assert.equal(thrown.text.includes('sample-private-marker'), false);

  const invalid = await rpc(h, cookie, 'fail/invalid', { args: {} }, { rpcId: 'rpc-fail-3' });
  isJsonResponse(invalid);
  assert.equal(invalid.json().result.ok, false);
  assert.equal(invalid.json().result.error.code, 'internal_error');

  const before = h.recorded.dispatch.length;
  const noCookie = await rpc(h, '', 'session/list', { args: {} });
  assert.equal(noCookie.status, 401);
  const badCookie = await rpc(h, 'dsh-auth-x=v1.nope', 'session/list', { args: {} });
  assert.equal(badCookie.status, 401);
  const badHost = await rpc(h, cookie, 'session/list', { args: {} }, { headers: { Host: '127.0.0.1:9999' } });
  assert.equal(badHost.status, 403);
  const badOrigin = await rpc(h, cookie, 'session/list', { args: {} }, { headers: { Origin: 'http://evil.test' } });
  assert.equal(badOrigin.status, 403);
  const notJson = await rpc(h, cookie, 'session/list', { args: {} }, { headers: { 'Content-Type': 'text/plain' } });
  assert.equal(notJson.status, 415);
  const getRpc = await request(h, 'dsh', { path: '/api/session/list', headers: { Host: DSH_HOST, Cookie: cookie } });
  assert.equal(getRpc.status, 405);
  const broken = await rpc(h, cookie, 'session/list', undefined, { rawBody: '{not json' });
  assert.equal(broken.status, 400);
  const missingType = await rpc(h, cookie, 'session/list', { args: {} }, { rawBody: JSON.stringify({ rpcId: 'x', method: 'session/list', payload: { args: {} } }) });
  isJsonResponse(missingType);
  assert.deepEqual(missingType.json().result.error.code, 'gateway/bad-request');
  assert.equal(missingType.json().rpcId, 'invalid-request');
  const mismatch = await rpc(h, cookie, 'session/list', { args: {} }, { rawBody: JSON.stringify({ type: 'client-request', rpcId: 'x', method: 'session/prompt', payload: { args: {} } }) });
  isJsonResponse(mismatch);
  assert.equal(mismatch.json().result.error.code, 'gateway/bad-request');
  const badPayload = await rpc(h, cookie, 'session/list', { args: {} }, { rawBody: JSON.stringify({ type: 'client-request', rpcId: 'x', method: 'session/list', payload: 'no' }) });
  isJsonResponse(badPayload);
  assert.equal(badPayload.json().result.error.code, 'gateway/bad-request');
  const traversal = await rpc(h, cookie, 'session/list/../session/prompt', { args: {} });
  assert.equal(traversal.status, 404);
  assert.equal(h.recorded.dispatch.length, before);
});

// ---------------------------------------------------------------------------
// WebSocket mux: original frames, list/prompt/approval, subscriptions, uplink.
// ---------------------------------------------------------------------------

test('mux rejects invalid credentials and origin before upgrading', async t => {
  const h = setup(t);
  const { cookie } = await connectDsh(h);

  await expectMuxRejected(h, { Host: DSH_HOST }, 401);
  await expectMuxRejected(h, { Host: DSH_HOST, Cookie: 'dsh-auth-wrong=v1.wrong' }, 401);
  const mixedCookies = await openMux(h, { Host: DSH_HOST, Cookie: `${cookie}; dsh-auth-wrong=v1.wrong` });
  await mixedCookies.close();
  await expectMuxRejected(h, { Host: '127.0.0.1:9999', Cookie: cookie }, 403);
  await expectMuxRejected(h, { Host: DSH_HOST, Cookie: cookie, Origin: 'http://evil.test' }, 403);
  await expectMuxRejected(h, { Host: DSH_HOST, Cookie: TOKEN }, 401);

  const wrongPair = h.acceptPair('agents');
  const wrong = await sendHttp(wrongPair, { path: '/api/remote.mux', headers: { Host: DSH_HOST, Cookie: cookie, Upgrade: 'websocket', Connection: 'Upgrade', 'Sec-WebSocket-Key': 'dGhlIHNhbXBsZSBub25jZQ==', 'Sec-WebSocket-Version': '13' } });
  assert.equal(wrong.status, 404);
  assert.equal(h.recorded.streams.length, 0);
});

test('mux $events subscription delivers ready and server events, and releases on cancel', async t => {
  const h = setup(t);
  const { ws } = await readyMux(h);
  const events = h.recorded.streams[0];
  assert.equal(events.endpoint, '$events');
  assert.deepEqual(events.payload, { args: {} });
  assert.equal(events.signal instanceof AbortSignal, true);
  assert.equal(typeof events.uplink?.[Symbol.asyncIterator], 'function');

  events.control.push({ type: 'emit', event: { type: 'session/created', sessionId: 's1' } });
  const first = await ws.nextFrame();
  assert.deepEqual(first.json, { type: 'item', streamId: 'events', value: { type: 'emit', event: { type: 'session/created', sessionId: 's1' } } });

  events.control.push({ type: 'emit', event: { type: 'session/permissionRequest', sessionId: 's1', requestId: 'approval-1' } });
  const approvalEvent = await ws.nextFrame();
  assert.equal(approvalEvent.json.value.event.type, 'session/permissionRequest');

  ws.sendJson({ type: 'cancel', streamId: 'events' });
  await waitFor(() => events.signal.aborted, 'events signal aborted');
  await waitFor(() => events.cleaned, 'events generator finally');
  await delay(20);
  assert.equal(ws.queue.length, 0, 'a cancelled stream must not emit trailing frames');

  // The socket remains usable for another channel after one stream is gone.
  ws.sendJson({ type: 'open', streamId: 'follow', endpoint: 'session/follow', payload: { args: { sessionId: 's1' } } });
  const snapshot = await ws.nextFrame();
  assert.deepEqual(snapshot.json, { type: 'item', streamId: 'follow', value: { type: 'snapshot', session: { id: 's1' }, revision: 3 } });
  ws.sendJson({ type: 'cancel', streamId: 'follow' });
  await waitFor(() => h.recorded.streams[1].cleaned, 'follow cleaned');
  await ws.close(1000, 'done');
});

test('mux session/follow forwards uplink items in order and ends after half-close', async t => {
  const h = setup(t);
  const { ws } = await readyMux(h);

  ws.sendJson({ type: 'open', streamId: 'follow-1', endpoint: 'session/follow', payload: { args: { sessionId: 's1', mode: 'follow' } } });
  const snapshot = await ws.nextFrame();
  assert.equal(snapshot.json.streamId, 'follow-1');
  assert.equal(snapshot.json.value.type, 'snapshot');
  await waitFor(() => h.recorded.streams.length === 2, 'follow stream registered');
  const follow = h.recorded.streams[1];
  assert.deepEqual(follow.payload, { args: { sessionId: 's1', mode: 'follow' } });
  assert.equal(follow.signal.aborted, false);

  ws.sendJson({ type: 'item', streamId: 'follow-1', value: { kind: 'answer', text: 'yes' } });
  ws.sendJson({ type: 'item', streamId: 'follow-1', value: { kind: 'answer', text: 'second' } });
  const echo1 = await ws.nextFrame();
  const echo2 = await ws.nextFrame();
  assert.deepEqual(echo1.json, { type: 'item', streamId: 'follow-1', value: { type: 'uplinkEcho', value: { kind: 'answer', text: 'yes' } } });
  assert.deepEqual(echo2.json, { type: 'item', streamId: 'follow-1', value: { type: 'uplinkEcho', value: { kind: 'answer', text: 'second' } } });
  assert.equal(follow.signal.aborted, false);

  ws.sendJson({ type: 'end', streamId: 'follow-1' });
  const done = await ws.nextFrame();
  assert.deepEqual(done.json, { type: 'item', streamId: 'follow-1', value: { type: 'done' } });
  const end = await ws.nextFrame();
  assert.deepEqual(end.json, { type: 'end', streamId: 'follow-1' });
  await waitFor(() => follow.cleaned, 'follow generator finished');
  assert.equal(follow.signal.aborted, false, 'natural stream completion is not a cancellation');
  await ws.close();
});

test('mux half-close keeps queued uplink items until the provider drains them', async t => {
  const h = setup(t);
  const { ws } = await readyMux(h);
  ws.sendJson({ type: 'open', streamId: 'delayed', endpoint: 'session/delayed', payload: { args: { delayMs: 80 } } });
  ws.sendJson({ type: 'item', streamId: 'delayed', value: { n: 1 } });
  ws.sendJson({ type: 'item', streamId: 'delayed', value: { n: 2 } });
  ws.sendJson({ type: 'item', streamId: 'delayed', value: { n: 3 } });
  ws.sendJson({ type: 'end', streamId: 'delayed' });

  const start = await ws.nextFrame(3000);
  assert.deepEqual(start.json, { type: 'item', streamId: 'delayed', value: { type: 'delayedStart' } });
  for (const n of [1, 2, 3]) {
    const echo = await ws.nextFrame(3000);
    assert.deepEqual(echo.json, { type: 'item', streamId: 'delayed', value: { type: 'delayedEcho', value: { n } } });
  }
  const drained = await ws.nextFrame(3000);
  assert.deepEqual(drained.json, { type: 'item', streamId: 'delayed', value: { type: 'delayedDrained' } });
  const end = await ws.nextFrame(3000);
  assert.deepEqual(end.json, { type: 'end', streamId: 'delayed' });
  await waitFor(() => h.recorded.streams[1].cleaned, 'delayed provider cleaned');
  assert.equal(h.recorded.streams[1].signal.aborted, false);
  await ws.close();
});

test('mux bounds outbound stream items and reports an isolated resource error', async t => {
  const h = setup(t);
  const { ws } = await readyMux(h);
  ws.sendJson({ type: 'open', streamId: 'huge', endpoint: 'session/huge', payload: { args: { padding: 16 * 1024 * 1024 + 1024 } } });
  const error = await ws.nextFrame(5000);
  assert.deepEqual(error.json, {
    type: 'error',
    streamId: 'huge',
    error: { code: 'RESOURCE_EXHAUSTED', message: 'Remote stream item is too large.', details: {} },
  });
  assert.equal(ws.closeInfo, null);
  await waitFor(() => h.recorded.streams[1].cleaned, 'oversized provider cleaned');
  assert.equal(h.recorded.streams[1].signal.aborted, true);
  await ws.close();
});

test('mux isolates stream ids per socket and aborts only the belonging channel', async t => {
  const h = setup(t);
  const { cookie } = await connectDsh(h);
  const wsA = await openMux(h, { Cookie: cookie, Host: DSH_HOST });
  const wsB = await openMux(h, { Cookie: cookie, Host: DSH_HOST });

  for (const [ws, probe] of [[wsA, 'A'], [wsB, 'B']]) {
    ws.sendJson({ type: 'open', streamId: 'shared', endpoint: 'session/control', payload: { args: { probe } } });
    const ready = await ws.nextFrame();
    assert.equal(ready.json.type, 'item');
    assert.equal(ready.json.streamId, 'shared');
    assert.deepEqual(ready.json.value, { type: 'controlReady' });
  }
  await waitFor(() => h.recorded.streams.length === 2, 'two control streams');
  const callA = h.recorded.streams.find(call => call.payload.args.probe === 'A');
  const callB = h.recorded.streams.find(call => call.payload.args.probe === 'B');
  assert.ok(callA && callB && callA !== callB);

  wsA.sendJson({ type: 'cancel', streamId: 'shared' });
  await waitFor(() => callA.signal.aborted, 'A aborted');
  await waitFor(() => callA.cleaned, 'A cleaned');
  assert.equal(callB.signal.aborted, false, 'same streamId on another socket stays alive');
  assert.equal(callB.cleaned, false);
  assert.equal(wsB.closeInfo, null);

  wsB.sendJson({ type: 'cancel', streamId: 'shared' });
  await waitFor(() => callB.signal.aborted, 'B aborted');
  await waitFor(() => callB.cleaned, 'B cleaned');
  await wsA.close();
  await wsB.close();
});

test('mux forwards a large follow snapshot above 4 MiB without truncation', async t => {
  const h = setup(t);
  const { ws } = await readyMux(h);
  const padding = 4.5 * 1024 * 1024;
  ws.sendJson({ type: 'open', streamId: 'big', endpoint: 'session/follow', payload: { args: { sessionId: 's1', padding } } });
  const snapshot = await ws.nextFrame(10000);
  assert.equal(snapshot.json.type, 'item');
  assert.equal(snapshot.json.streamId, 'big');
  assert.equal(snapshot.json.value.type, 'snapshot');
  assert.equal(snapshot.json.value.revision, 3);
  const large = await ws.nextFrame(15000);
  assert.equal(large.json.value.padding.length, padding);
  ws.sendJson({ type: 'end', streamId: 'big' });
  const done = await ws.nextFrame(10000);
  assert.deepEqual(done.json, { type: 'item', streamId: 'big', value: { type: 'done' } });
  const end = await ws.nextFrame();
  assert.deepEqual(end.json, { type: 'end', streamId: 'big' });
  await ws.close();
});

test('a second large snapshot waits behind a pending write, not ahead of live events; cancelled items never surface', async t => {
  const h = setup(t);
  const { ws } = await readyMux(h);
  const [server] = h.wss.connections;
  const send = server.send.bind(server);
  let resume;
  server.send = (text, cb) => {
    if (!resume && text.length > 65536) {
      send(text, () => { resume = cb; });
    } else send(text, cb);
  };
  const start = streamId => ws.sendJson({ type: 'open', streamId, endpoint: 'session/follow', payload: { args: { padding: 90000 } } });
  start('first');
  assert.equal((await ws.nextFrame()).json.streamId, 'first');
  assert.equal((await ws.nextFrame()).json.value.padding.length, 90000);
  await waitFor(() => resume, 'first write paused');
  for (const name of ['cancelled', 'second']) {
    start(name);
    const item = (await ws.nextFrame()).json;
    assert.equal(item.streamId, name);
    assert.equal(item.value.revision, 3);
  }
  ws.sendJson({ type: 'cancel', streamId: 'cancelled' });
  h.recorded.streams[0].control.push({ type: 'waterfall', event: 'permission/request' });
  assert.equal((await ws.nextFrame()).json.streamId, 'events');
  resume();
  const next = (await ws.nextFrame()).json;
  assert.equal(next.streamId, 'second');
  assert.equal(next.value.padding.length, 90000);
  await ws.close();
});

test('mux turns openStream rejection and protocol violations into isolated errors', async t => {
  const h = setup(t);
  const { ws } = await readyMux(h);

  ws.sendJson({ type: 'open', streamId: 'bad-open', endpoint: 'session/follow', payload: { args: { reject: true } } });
  const error = await ws.nextFrame();
  assert.deepEqual(error.json, {
    type: 'error',
    streamId: 'bad-open',
    error: { code: 'METHOD_NOT_ALLOWED', message: 'Unavailable on this connection.', details: {} },
  });
  assert.equal(ws.closeInfo, null, 'provider error does not close the mux');

  // A second open of an active id is a protocol violation on this socket.
  ws.sendJson({ type: 'open', streamId: 'dup', endpoint: 'session/control', payload: { args: {} } });
  const ready = await ws.nextFrame();
  assert.deepEqual(ready.json.value, { type: 'controlReady' });
  ws.sendJson({ type: 'open', streamId: 'dup', endpoint: 'session/control', payload: { args: {} } });
  const closed = await ws.closed;
  assert.equal(closed.code, 4002);
  await waitFor(() => h.recorded.streams.find(call => call.endpoint === 'session/control')?.cleaned, 'control cleaned after protocol close');
  assert.equal(h.recorded.streams.filter(call => call.endpoint === 'session/control').length, 1);

  const second = await openMux(h, { Cookie: (await connectDsh(h)).cookie, Host: DSH_HOST });
  second.sendRaw('not json');
  const closedSecond = await second.closed;
  assert.equal(closedSecond.code, 4002);
  assert.match(closedSecond.reason, /invalid Remote stream frame/);
});

test('closing one mux socket aborts its streams and close() releases every bridge handle', async t => {
  const h = setup(t);
  const { cookie } = await connectDsh(h);
  const ws1 = await openMux(h, { Cookie: cookie, Host: DSH_HOST });
  const ws2 = await openMux(h, { Cookie: cookie, Host: DSH_HOST });
  for (const [ws, probe] of [[ws1, 'one'], [ws2, 'two']]) {
    ws.sendJson({ type: 'open', streamId: 'events', endpoint: '$events', payload: { args: {} } });
    const ready = await ws.nextFrame();
    assert.equal(ready.json.value.type, 'ready');
  }
  await waitFor(() => h.recorded.streams.length === 2, 'two events subscriptions');
  const events1 = h.recorded.streams[0];

  await ws1.close(1000, 'bye');
  await waitFor(() => events1.signal.aborted, 'ws1 close aborts its events stream');
  await waitFor(() => events1.cleaned, 'ws1 events cleanup');
  assert.equal(h.recorded.streams[1].signal.aborted, false, 'ws2 remains isolated');

  // The second socket and all server-side pipes are released by bridge.close().
  h.bridge.close();
  await waitFor(() => h.recorded.streams[1].signal.aborted, 'bridge.close aborts ws2 stream');
  await waitFor(() => h.recorded.streams[1].cleaned, 'bridge.close runs stream finally');
  assert.equal(h.wss.closeCalls, 1);
  assert.equal(h.wss.connections.size, 0);
  assert.equal(h.pipes[0].serverSide.destroyed, true);
  for (const pair of h.pipes) assert.equal(pair.serverSide.destroyed, true);
  h.bridge.close();
  assert.equal(h.wss.closeCalls, 1, 'close is idempotent');

  // Accept after close destroys the offered duplex immediately.
  const late = makePipe();
  h.bridge.accept('dsh', late.serverSide);
  await waitFor(() => late.serverSide.destroyed, 'late duplex destroyed');
  late.destroy();
});

// ---------------------------------------------------------------------------
// Per-bridge isolation, validators and cancellation plumbing.
// ---------------------------------------------------------------------------

test('credentials and launch tokens are isolated per bridge connection', async t => {
  const a = makeHarness({ token: 'token-a-connection' });
  const b = makeHarness({ token: 'token-b-connection' });
  t.after(() => { a.cleanup(); b.cleanup(); });

  const infoA = await discover(a);
  const loginA = await loginDsh(a, infoA.token);
  const cookieA = loginA.headers['set-cookie'][0].split(';', 1)[0];

  const crossAgent = await request(b, 'agents', { path: '/dsh-go/v1/agent-host?ping=1', headers: { Cookie: `${AGENTS_COOKIE}=${a.token}` } });
  assert.equal(crossAgent.status, 401, 'same-looking token from another bridge is not accepted');
  const crossCookie = await request(b, 'dsh', { path: '/', headers: { Host: DSH_HOST, Cookie: cookieA } });
  assert.equal(crossCookie.status, 401, 'session cookie from A is not valid on B');
  const crossLaunch = await loginDsh(b, infoA.token);
  assert.equal(crossLaunch.status, 401, 'launch token from A is not valid on B');
  await expectMuxRejected(b, { Host: DSH_HOST, Cookie: cookieA }, 401);

  const infoB = await discover(b);
  assert.notEqual(infoB.token, infoA.token);
  const loginB = await loginDsh(b, infoB.token);
  assert.equal(loginB.status, 303);
});

test('createGoBridge validates required inputs and uses explicit WebSocketServer injection', () => {
  assert.throws(() => createGoBridge({ token: '', dispatch: () => {}, openStream: () => {} }), TypeError);
  assert.throws(() => createGoBridge({ token: 'x', dispatch: null, openStream: () => {} }), TypeError);
  assert.throws(() => createGoBridge({ token: 'x', dispatch: () => {}, openStream: null }), TypeError);
});

test('an aborted HTTP client request aborts its dispatch signal', async t => {
  let startedResolve;
  const started = new Promise(resolve => { startedResolve = resolve; });
  let capturedSignal;
  const bridge = createGoBridge({
    token: 'abort-token',
    version: '1.0.0',
    name: 'Abort Test',
    WebSocketServer: TinyWebSocketServer,
    dispatch: async (endpoint, payload, signal) => {
      capturedSignal = signal;
      startedResolve();
      return await new Promise(() => {});
    },
    openStream: async () => { throw new Error('not used'); },
  });
  // Login and RPC each need the dsh virtual service; they are independent
  // pipes, so authenticate on a dsh pair first.
  const authPair = makePipe();
  t.after(() => authPair.destroy());
  bridge.accept('dsh', authPair.serverSide);
  const discoveryPair = makePipe();
  t.after(() => discoveryPair.destroy());
  bridge.accept('agents', discoveryPair.serverSide);
  const discovery = await sendHttp(discoveryPair, { path: '/dsh-go/v1/dsh', headers: { Cookie: `${AGENTS_COOKIE}=abort-token` } });
  assert.equal(discovery.status, 200);
  const login = await sendHttp(authPair, { path: `/?token=${encodeURIComponent(discovery.json().token)}`, headers: { Host: DSH_HOST } });
  assert.equal(login.status, 303);
  const cookie = login.headers['set-cookie'][0].split(';', 1)[0];

  const rpcPair = makePipe();
  t.after(() => rpcPair.destroy());
  bridge.accept('dsh', rpcPair.serverSide);
  augmentClientSocket(rpcPair.clientSide);
  const agent = new http.Agent({ keepAlive: false });
  agent.createConnection = () => rpcPair.clientSide;
  const req = http.request({
    host: '127.0.0.1', port: 43127, method: 'POST', path: '/api/slow/wait',
    agent,
    headers: { Host: DSH_HOST, Cookie: cookie, 'Content-Type': 'application/json' },
  }, () => {});
  req.on('error', () => {});
  req.write(JSON.stringify({ type: 'client-request', rpcId: 'slow-1', method: 'slow/wait', payload: { args: { until: 'cancel' } } }));
  req.end();
  await started;
  assert.equal(capturedSignal instanceof AbortSignal, true);
  assert.equal(capturedSignal.aborted, false);
  rpcPair.destroy();
  await waitFor(() => capturedSignal.aborted, 'dispatch signal aborted after client disconnect');
  agent.destroy();
});
