import { Duplex } from 'node:stream';

// DSH Go Gateway v1 wire protocol: Noise IK handshake followed by a small
// encrypted multiplexer. This module is transport-only: authentication policy,
// service adapters and listening belong to the caller.
const FRAME_HEADER = 2;
const MESSAGE_HEADER = 5;
const MAX_FRAME = 65535;
const HANDSHAKE_FRAME = 1024;
const MAX_STREAMS = 256;
const CHUNK = 16 * 1024;
const WINDOW = 256 * 1024;
const MAX_INBOUND = 128 * 1024;
const HANDSHAKE_INBOUND = 8 * 1024;

const OPEN = 0;
const DATA = 1;
const END = 2;
const RESET = 3;
const CREDIT = 4;
const PING = 5;
const PONG = 6;
const EMPTY = Buffer.alloc(0);
const SERVICES = new Set(['agents', 'dsh']);
const utf8 = new TextDecoder('utf-8', { fatal: true });
const now = () => globalThis.performance?.now?.() ?? Date.now();

function u32(value) {
  const out = Buffer.allocUnsafe(4);
  out.writeUInt32BE(value >>> 0, 0);
  return out;
}

/**
 * A virtual stream created by this connection. The stream is a
 * native Node Duplex (allowHalfOpen) and can be handed directly to
 * http.Server / net consumers.
 */
class GoStream extends Duplex {
  #wire;
  #id;
  #service;
  #credit = WINDOW;
  #sentEnd = false;
  #peerClosed = false;
  #resetReason = null;
  #pending = [];
  #finalCallback = null;
  #ending = false;
  #flushing = false;
  #creditWaiters = [];
  #received = 0;
  #returned = 0;
  #creditScheduled = false;
  #gotEnd = false;
  #timeoutMs = 0;
  #timeoutTimer = null;

  constructor(wire, id, service) {
    super({ allowHalfOpen: true, autoDestroy: true });
    this.#wire = wire;
    this.#id = id;
    this.#service = service;
    // A peer reset or protocol failure is signalled through destroy(err).
    // Keep a listener of our own so that an upper layer which has not (yet)
    // attached an error handler cannot turn that into an uncaught exception.
    // Upper layers still observe the same 'error' event.
    this.on('error', () => {});
  }

  get id() { return this.#id; }
  get service() { return this.#service; }
  get resetReason() { return this.#resetReason; }
  get connecting() { return false; }
  get remoteAddress() { return this.#wire._socket.remoteAddress; }
  get remoteFamily() { return this.#wire._socket.remoteFamily; }
  get remotePort() { return this.#wire._socket.remotePort; }
  get localAddress() { return this.#wire._socket.localAddress; }
  get localPort() { return this.#wire._socket.localPort; }
  address() {
    return { address: this.localAddress, family: this.remoteFamily, port: this.localPort };
  }
  setTimeout(ms, callback) {
    if (typeof callback === 'function') this.once('timeout', callback);
    const value = Number(ms);
    this.#timeoutMs = Number.isFinite(value) && value > 0 ? value : 0;
    this.#armTimeout();
    return this;
  }
  _unrefTimer() {
    this.#timeoutTimer?.unref?.();
  }
  setNoDelay(noDelay = true) {
    try { this.#wire._socket.setNoDelay?.(noDelay); } catch { /* underlying socket is gone */ }
    return this;
  }
  setKeepAlive(enable = false, initialDelay) {
    try { this.#wire._socket.setKeepAlive?.(enable, initialDelay); } catch { /* underlying socket is gone */ }
    return this;
  }
  ref() {
    try { this.#wire._socket.ref?.(); } catch { /* underlying socket is gone */ }
    return this;
  }
  unref() {
    try { this.#wire._socket.unref?.(); } catch { /* underlying socket is gone */ }
    return this;
  }

  _read() {
    this.#giveCredit();
  }

  _write(chunk, encoding, callback) {
    if (this.destroyed || this.#peerClosed) {
      callback(new Error('stream closed'));
      return;
    }
    let data;
    try {
      data = Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk, typeof encoding === 'string' ? encoding : undefined);
    } catch (error) {
      callback(error);
      return;
    }
    if (data.length === 0) {
      callback();
      return;
    }
    this.#pending.push({ data, offset: 0, callback });
    this.#kick();
  }

  _final(callback) {
    if (this.destroyed || this.#peerClosed) {
      callback();
      return;
    }
    this.#ending = true;
    this.#finalCallback = callback;
    this.#kick();
  }

  // http.Server uses this half-close idiom when Connection: close is served.
  destroySoon() {
    if (this.destroyed) return;
    if (this.writableFinished) {
      this.destroy();
      return;
    }
    this.once('finish', () => this.destroy());
    if (!this.writableEnded) this.end();
  }

  _destroy(error, callback) {
    if (!this.#peerClosed && !this.#sentEnd) {
      const reason = error && typeof error.message === 'string' && error.message ? error.message : 'closed';
      this.#wire._sendReset(this.#id, reason);
    }
    this.#wire._dropStream(this.#id, this);
    // Node cannot complete the in-flight _write/_final on our behalf. If the
    // phone disappeared while out of credit, settle the HTTP or mux sender too.
    const failure = error || new Error('stream closed');
    const pending = this.#pending.splice(0);
    const final = this.#finalCallback;
    this.#finalCallback = null;
    this.#wakeCredit();
    if (this.#timeoutTimer) {
      clearTimeout(this.#timeoutTimer);
      this.#timeoutTimer = null;
    }
    for (const item of pending) item.callback(failure);
    final?.(failure);
    callback(error);
  }

  // --- calls from the wire (always on the connection's event loop) ---------

  _fromPeerData(content) {
    if (this.#peerClosed || this.destroyed) return true;
    this.#touchTimeout();
    if (content.length === 0) return true;
    this.#received += content.length;
    if (this.#received - this.#returned > WINDOW) return false;
    this.push(Buffer.from(content.buffer, content.byteOffset, content.length));
    this.#scheduleCredit();
    return true;
  }

  _fromPeerEnd() {
    if (this.#peerClosed || this.destroyed || this.#gotEnd) return;
    this.#touchTimeout();
    this.#gotEnd = true;
    this.push(null);
  }

  _fromPeerReset(reason) {
    this.#peerReset(reason);
  }

  _fromPeerCredit(amount) {
    if (this.#peerClosed || this.destroyed || !(amount > 0)) return;
    this.#touchTimeout();
    this.#credit = Math.min(WINDOW, this.#credit + amount);
    this.#wakeCredit();
    this.#kick();
  }

  _fromWireShutdown() {
    this.#peerReset('connection closed');
  }

  #peerReset(reason) {
    if (this.#peerClosed) return;
    this.#peerClosed = true;
    this.#resetReason = reason;
    this.#wakeCredit();
    if (!this.destroyed) this.destroy(new Error(String(reason || 'closed')));
  }

  #scheduleCredit() {
    if (this.#creditScheduled) return;
    this.#creditScheduled = true;
    setImmediate(() => {
      this.#creditScheduled = false;
      this.#giveCredit();
    });
  }

  // Return receive-window credit only for bytes the consumer has actually
  // taken out of the readable buffer.
  #giveCredit() {
    if (this.#peerClosed || this.destroyed) return;
    const consumed = this.#received - this.readableLength;
    const owed = consumed - this.#returned;
    if (owed > 0) {
      this.#returned += owed;
      this.#wire._sendCredit(this.#id, owed);
    }
  }

  #waitCredit() {
    if (this.#credit > 0 || this.destroyed || this.#peerClosed) return Promise.resolve();
    return new Promise(resolve => { this.#creditWaiters.push(resolve); });
  }

  #wakeCredit() {
    if (this.#creditWaiters.length === 0) return;
    const waiters = this.#creditWaiters;
    this.#creditWaiters = [];
    for (const resolve of waiters) resolve();
  }

  #kick() {
    if (this.#flushing || this.destroyed || this.#peerClosed) return;
    this.#flushing = true;
    this.#flush().catch(() => {}).finally(() => {
      this.#flushing = false;
      // Node may call the next _write in a nextTick before this finally runs;
      // that write saw #flushing true and could not start its own flush.
      if (!this.destroyed && !this.#peerClosed && !this.#wire._closed
          && (this.#pending.length > 0 || (this.#ending && !this.#sentEnd))) {
        this.#kick();
      }
    });
  }

  async #flush() {
    for (;;) {
      if (this.destroyed || this.#peerClosed) return;
      if (this.#pending.length === 0) break;
      if (this.#credit <= 0) {
        await this.#waitCredit();
        continue;
      }
      if (this.#wire._blocked) {
        try { await this.#wire._waitDrain(); } catch { return; }
        continue;
      }
      const item = this.#pending[0];
      const size = Math.min(CHUNK, this.#credit, item.data.length - item.offset);
      if (size <= 0) {
        this.destroy(new Error('invalid flow-control state'));
        return;
      }
      const sent = this.#wire._sendData(this.#id, item.data.subarray(item.offset, item.offset + size));
      if (!sent) return;
      this.#touchTimeout();
      this.#credit -= size;
      item.offset += size;
      if (item.offset === item.data.length) {
        this.#pending.shift();
        const callback = item.callback;
        try { callback(); } catch { /* Node owns callback semantics */ }
      }
    }
    if (this.destroyed || this.#peerClosed) return;
    if (!this.#ending || this.#sentEnd) return;
    if (this.#wire._blocked) {
      try { await this.#wire._waitDrain(); } catch { return; }
      if (this.destroyed || this.#peerClosed) return;
    }
    if (!this.#wire._sendEnd(this.#id)) return;
    this.#touchTimeout();
    this.#sentEnd = true;
    const callback = this.#finalCallback;
    this.#finalCallback = null;
    if (callback) {
      try { callback(); } catch { /* Node owns callback semantics */ }
    }
  }

  #armTimeout() {
    if (this.#timeoutTimer) {
      clearTimeout(this.#timeoutTimer);
      this.#timeoutTimer = null;
    }
    if (this.#timeoutMs <= 0 || this.destroyed) return;
    this.#timeoutTimer = setTimeout(() => {
      this.#timeoutTimer = null;
      if (!this.destroyed) this.emit('timeout');
    }, this.#timeoutMs);
    this.#timeoutTimer.unref?.();
  }

  #touchTimeout() {
    if (this.#timeoutMs > 0 && !this.destroyed) this.#armTimeout();
  }
}

class GoWire {
  constructor(socket, { createNoise, admit, onReady, pingMs, handshakeMs }) {
    this._socket = socket;
    this._createNoise = createNoise;
    this._admit = admit;
    this._onReadyCallback = onReady;
    const ping = Number(pingMs);
    const handshake = Number(handshakeMs);
    this._pingMs = Number.isFinite(ping) && ping > 0 ? ping : 4000;
    this._handshakeMs = Number.isFinite(handshake) && handshake > 0 ? handshake : 8000;

    this._phase = 'hello';
    this._closed = false;
    this._inbox = Buffer.alloc(0);
    this._paused = false;
    this._pumping = false;
    this._blocked = false;
    this._drainWaiters = [];
    this._noise = null;
    this._transport = null;
    this._handshakeTimer = null;
    this._heartbeatTimer = null;
    this._pinged = false;
    this._lastHeard = 0;
    this._device = undefined;
    this._body = undefined;
    this._streamHandler = null;
    this._streams = new Map();

    this._onData = chunk => this._handleData(chunk);
    this._onError = () => this._shutdown();
    this._onEnd = () => this._handleEnd();
    this._onClose = () => this._shutdown();
    this._onDrain = () => this._handleDrain();
    socket.on('data', this._onData);
    socket.on('error', this._onError);
    socket.on('end', this._onEnd);
    socket.on('close', this._onClose);
    socket.on('drain', this._onDrain);

    this._handshakeTimer = setTimeout(() => this._shutdown(), this._handshakeMs);
    this._handshakeTimer.unref?.();
    try {
      this._noise = this._createNoise();
      if (!this._noise || typeof this._noise.readMessage !== 'function'
          || typeof this._noise.writeMessage !== 'function'
          || typeof this._noise.finalize !== 'function'
          || typeof this._noise.getRemoteStatic !== 'function') {
        this._shutdown();
      }
    } catch {
      this._shutdown();
    }
  }

  // --- inbound socket pump ---------------------------------------------------

  _handleData(chunk) {
    if (this._closed) return;
    if (!(chunk instanceof Uint8Array)) {
      this._shutdown();
      return;
    }
    const bytes = Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk.buffer, chunk.byteOffset, chunk.byteLength);
    this._inbox = this._inbox.length === 0 ? bytes : Buffer.concat([this._inbox, bytes]);
    this._maybePause();
    this._pump();
  }

  _pump() {
    if (this._pumping || this._closed) return;
    this._pumping = true;
    try {
      for (;;) {
        if (this._closed || this._blocked) break;
        if (this._phase === 'reply-sent' || this._phase === 'closed') break;
        const frame = this._takeFrame();
        if (frame === null) break;
        if (this._phase === 'hello') this._onHello(frame);
        else if (this._phase === 'pending') this._onFirstAuthenticated(frame);
        else if (this._phase === 'open') this._onTransportFrame(frame);
        else break;
      }
    } catch {
      this._shutdown();
    } finally {
      this._pumping = false;
    }
    if (!this._closed && !this._blocked) this._maybeResume();
  }

  _takeFrame() {
    if (this._inbox.length < FRAME_HEADER) return null;
    const size = this._inbox.readUInt16BE(0);
    const limit = this._phase === 'open' ? MAX_FRAME : HANDSHAKE_FRAME;
    if (size === 0 || size > limit) throw new Error('invalid frame size');
    if (this._inbox.length < FRAME_HEADER + size) return null;
    const frame = this._inbox.subarray(FRAME_HEADER, FRAME_HEADER + size);
    this._inbox = this._inbox.subarray(FRAME_HEADER + size);
    return frame;
  }

  // A single TCP chunk can contain many frames; pause the socket if the
  // producer keeps sending while the pump is blocked on its own writes.
  _inboundLimit() {
    return this._phase === 'open' ? MAX_INBOUND : HANDSHAKE_INBOUND;
  }

  _maybePause() {
    if (this._paused || this._closed) return;
    if (this._inbox.length <= this._inboundLimit()) return;
    try {
      this._socket.pause?.();
      this._paused = true;
    } catch {
      this._shutdown();
    }
  }

  _maybeResume() {
    if (!this._paused || this._closed) return;
    if (this._inbox.length > this._inboundLimit() / 2) return;
    this._paused = false;
    try {
      this._socket.resume?.();
    } catch {
      this._shutdown();
    }
  }

  // --- handshake and transport ----------------------------------------------

  _decrypt(frame) {
    const out = new Uint8Array(frame.length);
    const input = new Uint8Array(frame.buffer, frame.byteOffset, frame.length);
    const written = this._noise.readMessage(input, out);
    if (!(written > 0) || written > out.length) throw new Error('invalid decrypted length');
    return out.subarray(0, written);
  }

  _remoteStatic() {
    let raw;
    try { raw = this._noise.getRemoteStatic(); } catch { return null; }
    if (!(raw instanceof Uint8Array) || raw.length !== 32) return null;
    return Buffer.from(raw);
  }

  _parseHello(plain) {
    let hello;
    try { hello = JSON.parse(utf8.decode(plain)); } catch { return null; }
    if (hello === null || typeof hello !== 'object' || Array.isArray(hello)) return null;
    return hello;
  }

  _sealHandshake(payload) {
    const out = new Uint8Array(payload.length + this._noise.getNextMessageOverhead());
    const written = this._noise.writeMessage(payload, out);
    if (!(written > 0) || written > out.length) throw new Error('handshake encryption failed');
    return out.subarray(0, written);
  }

  _onHello(frame) {
    let plain, remoteStatic;
    try {
      plain = this._decrypt(frame);
      remoteStatic = this._remoteStatic();
    } catch {
      this._shutdown();
      return;
    }
    if (!remoteStatic) {
      this._shutdown();
      return;
    }
    const hello = this._parseHello(plain);
    if (!hello) {
      this._shutdown();
      return;
    }
    let result;
    try {
      result = this._admit({ hello, publicKey: remoteStatic });
    } catch {
      this._shutdown();
      return;
    }
    if (result === null || typeof result !== 'object') {
      this._shutdown();
      return;
    }
    let bodyText;
    let body;
    try {
      bodyText = JSON.stringify(result.body);
      if (typeof bodyText !== 'string') throw new Error('body is not JSON');
      body = JSON.parse(bodyText);
    } catch {
      this._shutdown();
      return;
    }
    if (result.device === undefined || result.device === null) {
      this._rejectHandshake(bodyText);
      return;
    }
    let sealed;
    try {
      sealed = this._sealHandshake(Buffer.from(bodyText, 'utf8'));
    } catch {
      this._shutdown();
      return;
    }
    this._device = result.device;
    this._body = body;
    this._phase = 'pending';
    this._writeFrame(sealed);
  }

  _rejectHandshake(bodyText) {
    let sealed;
    try {
      sealed = this._sealHandshake(Buffer.from(bodyText, 'utf8'));
    } catch {
      this._shutdown();
      return;
    }
    this._phase = 'reply-sent';
    this._noise = null;
    if (!this._writeFrame(sealed)) return;
    try {
      this._socket.end();
    } catch {
      this._shutdown();
      return;
    }
    try { this._socket.pause?.(); } catch { /* closing */ }
  }

  _onFirstAuthenticated(frame) {
    let plain, transport;
    try {
      transport = this._noise.finalize();
      plain = transport.receiveVec(new Uint8Array(frame.buffer, frame.byteOffset, frame.length));
    } catch {
      this._shutdown();
      return;
    }
    if (!transport || typeof transport.sendVec !== 'function' || typeof transport.receiveVec !== 'function'
        || !(plain instanceof Uint8Array)) {
      this._shutdown();
      return;
    }
    this._transport = transport;
    this._noise = null;
    this._phase = 'open';
    this._lastHeard = now();
    this._pinged = false;
    this._clearHandshakeTimer();

    let handler;
    try {
      handler = this._onReadyCallback(this._device, this._body);
    } catch {
      handler = null;
    }
    if (typeof handler !== 'function') {
      this._shutdown();
      return;
    }
    this._streamHandler = handler;
    this._onReadyCallback = null;
    this._device = undefined;
    this._body = undefined;
    this._startHeartbeat();
    this._handlePlain(plain);
  }

  _onTransportFrame(frame) {
    let plain;
    try {
      plain = this._decryptTransport(frame);
    } catch {
      this._shutdown();
      return;
    }
    this._lastHeard = now();
    this._pinged = false;
    this._handlePlain(plain);
  }

  _decryptTransport(frame) {
    const plain = this._transport.receiveVec(new Uint8Array(frame.buffer, frame.byteOffset, frame.length));
    if (!(plain instanceof Uint8Array)) throw new Error('invalid plaintext');
    return plain;
  }

  _handlePlain(plain) {
    if (!(plain instanceof Uint8Array) || plain.length < MESSAGE_HEADER) {
      this._shutdown();
      return;
    }
    const type = plain[0];
    const id = ((plain[1] << 24) | (plain[2] << 16) | (plain[3] << 8) | plain[4]) >>> 0;
    const content = plain.subarray(MESSAGE_HEADER);
    switch (type) {
      case PING:
        this._sendControl(PONG, 0, EMPTY);
        break;
      case PONG:
        break;
      case OPEN:
        this._onOpen(id, content);
        break;
      case DATA:
        this._onDataFrame(id, content);
        break;
      case END: {
        const stream = this._streams.get(id);
        stream?._fromPeerEnd();
        break;
      }
      case RESET: {
        const stream = this._streams.get(id);
        if (stream) {
          const reason = decodeReason(content);
          this._streams.delete(id);
          stream._fromPeerReset(reason);
        }
        break;
      }
      case CREDIT: {
        if (content.length !== 4) break;
        const amount = ((content[0] << 24) | (content[1] << 16) | (content[2] << 8) | content[3]) >>> 0;
        this._streams.get(id)?._fromPeerCredit(amount);
        break;
      }
      default:
        break; // unknown authenticated frame types are ignored for forward compatibility
    }
  }

  _onOpen(id, content) {
    const refuse = () => this._sendReset(id, 'refused');
    if (id === 0 || (id & 1) === 0) { refuse(); return; }
    if (this._streams.has(id) || this._streams.size >= MAX_STREAMS) { refuse(); return; }
    let request;
    try {
      request = JSON.parse(utf8.decode(content));
    } catch {
      refuse();
      return;
    }
    if (request === null || typeof request !== 'object' || Array.isArray(request)) {
      refuse();
      return;
    }
    const service = request.service;
    if (typeof service !== 'string' || !SERVICES.has(service)) {
      refuse();
      return;
    }
    const stream = new GoStream(this, id, service);
    try {
      this._streamHandler(service, stream);
    } catch {
      if (!stream.destroyed) stream.destroy();
      return;
    }
    if (stream.destroyed || this._closed) return;
    if (!this._streams.has(id)) this._streams.set(id, stream);
  }

  _onDataFrame(id, content) {
    const stream = this._streams.get(id);
    if (!stream) return;
    if (!stream._fromPeerData(content)) stream.destroy(new Error('credit exceeded'));
  }

  _dropStream(id, stream) {
    if (this._streams.get(id) === stream) this._streams.delete(id);
  }

  // --- outbound --------------------------------------------------------------

  _sealMessage(type, id, content) {
    const message = Buffer.allocUnsafe(MESSAGE_HEADER + content.length);
    message.writeUInt8(type, 0);
    message.writeUInt32BE(id >>> 0, 1);
    content.copy(message, MESSAGE_HEADER);
    return this._transport.sendVec(message);
  }

  _writeFrame(sealed) {
    if (this._closed) return false;
    let frame;
    try {
      const size = sealed.byteLength;
      if (!Number.isInteger(size) || size <= 0 || size > MAX_FRAME) throw new Error('bad frame size');
      frame = Buffer.allocUnsafe(FRAME_HEADER + size);
      frame.writeUInt16BE(size, 0);
      frame.set(sealed, FRAME_HEADER);
    } catch {
      this._shutdown();
      return false;
    }
    try {
      const ok = this._socket.write(frame);
      if (ok === false) this._blocked = true;
      return true;
    } catch {
      this._shutdown();
      return false;
    }
  }

  _sendControl(type, id, content) {
    if (this._closed || !this._transport) return false;
    let sealed;
    try {
      sealed = this._sealMessage(type, id, content);
    } catch {
      this._shutdown();
      return false;
    }
    return this._writeFrame(sealed);
  }

  _sendData(id, piece) {
    if (this._closed || !this._transport) return false;
    let sealed;
    try {
      sealed = this._sealMessage(DATA, id, piece);
    } catch {
      this._shutdown();
      return false;
    }
    return this._writeFrame(sealed);
  }

  _sendEnd(id) {
    return this._sendControl(END, id, EMPTY);
  }

  _sendReset(id, reason = 'closed') {
    if (this._closed || !this._transport) return;
    let content;
    try {
      content = Buffer.from(String(reason).slice(0, 256), 'utf8');
    } catch {
      content = Buffer.from('closed');
    }
    this._sendControl(RESET, id, content);
  }

  _sendCredit(id, amount) {
    if (this._closed || !this._transport || !(amount > 0)) return;
    this._sendControl(CREDIT, id, u32(amount));
  }

  _waitDrain() {
    if (this._closed) return Promise.reject(new Error('connection closed'));
    if (!this._blocked || this._socket.writableNeedDrain === false) {
      this._blocked = false;
      return Promise.resolve();
    }
    return new Promise((resolve, reject) => {
      this._drainWaiters.push({ resolve, reject });
    });
  }

  _handleDrain() {
    if (this._closed) return;
    this._blocked = false;
    const waiters = this._drainWaiters;
    this._drainWaiters = [];
    for (const waiter of waiters) waiter.resolve();
    this._pump();
  }

  // --- heartbeat -------------------------------------------------------------

  _startHeartbeat() {
    const tick = Math.max(5, Math.min(1000, Math.floor(this._pingMs / 4)));
    this._heartbeatTimer = setInterval(() => this._heartbeatTick(), tick);
    this._heartbeatTimer.unref?.();
  }

  _heartbeatTick() {
    if (this._closed || this._phase !== 'open') return;
    const idle = now() - this._lastHeard;
    if (idle >= this._pingMs * 2) {
      this._shutdown();
      return;
    }
    if (idle >= this._pingMs && !this._pinged) {
      this._pinged = true;
      this._sendControl(PING, 0, EMPTY);
    }
  }

  _clearHandshakeTimer() {
    if (this._handshakeTimer !== null) {
      clearTimeout(this._handshakeTimer);
      this._handshakeTimer = null;
    }
  }

  // --- teardown --------------------------------------------------------------

  _handleEnd() {
    if (this._closed) return;
    if (this._phase === 'reply-sent') {
      try { this._socket.end(); } catch { this._shutdown(); }
      return;
    }
    this._shutdown();
  }

  _shutdown() {
    if (this._closed) return;
    this._closed = true;
    this._phase = 'closed';
    this._clearHandshakeTimer();
    if (this._heartbeatTimer !== null) {
      clearInterval(this._heartbeatTimer);
      this._heartbeatTimer = null;
    }
    try {
      this._socket.off('data', this._onData);
      this._socket.off('error', this._onError);
      this._socket.off('end', this._onEnd);
      this._socket.off('close', this._onClose);
      this._socket.off('drain', this._onDrain);
    } catch { /* socket already torn down */ }

    const drainWaiters = this._drainWaiters;
    this._drainWaiters = [];
    for (const waiter of drainWaiters) waiter.reject(new Error('connection closed'));

    const streams = [...this._streams.values()];
    this._streams.clear();
    this._inbox = Buffer.alloc(0);
    this._noise = null;
    this._transport = null;
    this._streamHandler = null;
    this._device = undefined;
    this._body = undefined;
    this._onReadyCallback = null;
    for (const stream of streams) {
      try { stream._fromWireShutdown(); } catch { /* keep tearing down */ }
    }
    try { this._socket.destroy(); } catch { /* already gone */ }
  }
}

function decodeReason(content) {
  try {
    return new TextDecoder('utf-8').decode(content).slice(0, 1024) || 'closed';
  } catch {
    return 'closed';
  }
}

/**
 * Attach the DSH Go Gateway v1 responder to an already accepted stream socket.
 *
 * @param {import('node:stream').Duplex} socket accepted raw TCP socket
 * @param {object} options
 * @param {() => object} options.createNoise fresh responder NqHandshake (Noise IK, prologue "dsh-go-gateway/1")
 * @param {(input: {hello: object, publicKey: Buffer}) => {body: unknown, device?: unknown}} options.admit
 * @param {(device: unknown, body: unknown) => ((service: 'agents' | 'dsh', duplex: Duplex) => void) | null | undefined} options.onReady
 * @param {number} [options.pingMs=4000]
 * @param {number} [options.handshakeMs=8000]
 */
export function acceptGoSocket(socket, options = {}) {
  try {
    if (!socket || typeof socket.on !== 'function' || typeof socket.write !== 'function'
        || typeof socket.destroy !== 'function'
        || typeof socket.pause !== 'function' || typeof socket.resume !== 'function') {
      try { socket?.destroy?.(); } catch { /* nothing to do */ }
      return;
    }
    const { createNoise, admit, onReady, pingMs, handshakeMs } = options ?? {};
    if (typeof createNoise !== 'function' || typeof admit !== 'function' || typeof onReady !== 'function') {
      try { socket.destroy(); } catch { /* nothing to do */ }
      return;
    }
    new GoWire(socket, { createNoise, admit, onReady, pingMs, handshakeMs });
  } catch {
    try { socket?.destroy?.(); } catch { /* nothing to do */ }
  }
}
