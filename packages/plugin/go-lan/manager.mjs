// Go LAN gateway manager.
//
// Owns the single private IPv4 listener, one-time invitations, persisted phone
// authorizations, and the per-device DSH bridge lifecycle.  The Noise handshake
// framing lives in the injected acceptGoSocket(); this module only implements
// the host-side admission policy and resource ownership around it.

import { createHash, randomBytes as nodeRandomBytes, randomInt, timingSafeEqual } from 'node:crypto';
import fs from 'node:fs';
import nodeNet from 'node:net';
import os from 'node:os';
import path from 'node:path';

const STATE_FILE = 'go-lan-v1.json';
const MAX_TRUSTED_DEVICES = 64;
const STATE_VERSION = 1;
const BASE64URL_32 = /^[A-Za-z0-9_-]{43}$/;
const DEFAULTS = {
  pairingMs: 300_000,
  handshakeTimeoutMs: 10_000,
  interfacePollMs: 2_000,
  maxConnections: 8,
  maxHandshakes: 16,
};

const errors = {
  closed: 'closed',
  identity: 'identity-unavailable',
  invalidInput: 'invalid-input',
  invalidPort: 'invalid-port',
  unknownInterface: 'unknown-interface',
  interfaceUnavailable: 'interface-unavailable',
  interfaceChanged: 'interface-changed',
  portInUse: 'port-in-use',
  permissionDenied: 'permission-denied',
  listenFailed: 'listen-failed',
  notListening: 'not-listening',
  unknownDevice: 'unknown-device',
  storage: 'storage-failure',
  pairingFailed: 'pairing-failed',
};

function errorBody(code) {
  return { v: 1, error: code };
}

function blankState(binding = null) {
  return {
    v: STATE_VERSION,
    identity: binding,
    enabled: false,
    interfaceId: null,
    address: null,
    netmask: null,
    port: 0,
    devices: [],
  };
}

function cleanText(value, max) {
  if (typeof value !== 'string') return '';
  return value
    .replace(/[\u0000-\u001f\u007f]+/g, ' ')
    .replace(/\s+/g, ' ')
    .trim()
    .slice(0, max)
    .trim();
}

function canonicalPublicKey(value) {
  if (typeof value !== 'string' || !BASE64URL_32.test(value)) return null;
  let bytes;
  try { bytes = Buffer.from(value, 'base64url'); } catch { return null; }
  if (bytes.length !== 32 || bytes.toString('base64url') !== value) return null;
  return { key: value, bytes };
}

function bindingFor(publicKey, deviceId) {
  return createHash('sha256')
    .update(`dsh-harness-remote:go-lan:v1\n${publicKey}\n${deviceId}`, 'utf8')
    .digest('hex');
}

function fingerprint(bytes) {
  return createHash('sha256').update(bytes).digest('hex').slice(0, 16);
}

function sameSecret(a, b) {
  if (typeof a !== 'string' || typeof b !== 'string') return false;
  const left = createHash('sha256').update(a, 'utf8').digest();
  const right = createHash('sha256').update(b, 'utf8').digest();
  return timingSafeEqual(left, right);
}

function rawPublicKey(value) {
  if (!(value instanceof Uint8Array)) return null;
  const bytes = Buffer.from(value);
  return bytes.length === 32 ? bytes : null;
}

function parseIPv4(value) {
  if (typeof value !== 'string') return null;
  const parts = value.split('.');
  if (parts.length !== 4) return null;
  const octets = [];
  for (const part of parts) {
    if (!/^(0|[1-9]\d{0,2})$/.test(part)) return null;
    const number = Number(part);
    if (number > 255) return null;
    octets.push(number);
  }
  return octets;
}

function ipv4Number(octets) {
  return ((octets[0] << 24) | (octets[1] << 16) | (octets[2] << 8) | octets[3]) >>> 0;
}

function privateIPv4(octets) {
  if (octets[0] === 10) return true;
  if (octets[0] === 172 && octets[1] >= 16 && octets[1] <= 31) return true;
  return octets[0] === 192 && octets[1] === 168;
}

function canonicalNetmask(value) {
  const octets = parseIPv4(value);
  if (!octets) return null;
  let seenZero = false;
  for (const octet of octets) {
    for (let bit = 7; bit >= 0; bit--) {
      const one = ((octet >> bit) & 1) === 1;
      if (one && seenZero) return null;
      if (!one) seenZero = true;
    }
  }
  if (octets[0] === 0) return null;
  return octets.join('.');
}

function normalizeRemoteAddress(value) {
  if (typeof value !== 'string') return null;
  if (value.startsWith('::ffff:')) return value.slice(7);
  return value;
}

function remoteInSubnet(localAddress, netmask, remoteAddress) {
  const local = parseIPv4(localAddress);
  const mask = parseIPv4(netmask);
  const remote = parseIPv4(normalizeRemoteAddress(remoteAddress));
  // The peer itself must also be private.  A host with an unusually wide
  // interface mask must never turn a public source address into a LAN peer.
  if (!local || !mask || !remote || !privateIPv4(local) || !privateIPv4(remote)) return false;
  const selectedMask = ipv4Number(mask);
  return ((ipv4Number(local) & selectedMask) >>> 0) === ((ipv4Number(remote) & selectedMask) >>> 0);
}

function normalizeInterfaces(raw) {
  const entries = [];
  if (Array.isArray(raw)) {
    for (const item of raw) {
      if (item && typeof item === 'object') entries.push({ ...item });
    }
  } else if (raw && typeof raw === 'object') {
    for (const [mapName, list] of Object.entries(raw)) {
      if (!Array.isArray(list)) continue;
      for (const item of list) {
        if (!item || typeof item !== 'object') continue;
        const name = typeof item.name === 'string' && item.name ? item.name : mapName;
        entries.push({ ...item, name });
      }
    }
  }
  const result = [];
  const seen = new Set();
  for (const item of entries) {
    if (!(item.family === 'IPv4' || item.family === 4) || item.internal) continue;
    const octets = parseIPv4(item.address);
    if (!octets || !privateIPv4(octets)) continue;
    const address = octets.join('.');
    const netmask = canonicalNetmask(item.netmask);
    if (!netmask) continue;
    const sourceName = cleanText(item.name, 128) || cleanText(item.label, 128) || cleanText(item.id, 128);
    const explicitId = typeof item.id === 'string' && item.id.trim() ? item.id.trim().slice(0, 256) : '';
    const id = explicitId || (sourceName ? `${sourceName}/${address}` : '');
    if (!id || seen.has(id)) continue;
    const label = cleanText(item.label, 128) || sourceName || id;
    seen.add(id);
    result.push({ id, label, address, netmask, name: sourceName || label });
  }
  return result;
}

/**
 * Create the Go LAN manager for one plugin identity directory.
 *
 * Required: directory, identity, version, acceptGoSocket, createNoise,
 * createBridge.  Optional test seams: net, networkInterfaces (or interfaces),
 * now, randomBytes, setTimeout, clearTimeout, pairingMs,
 * handshakeTimeoutMs, interfacePollMs, maxConnections, maxHandshakes, port.
 */
export function createGoManager(options = {}) {
  const {
    directory, identity, version, acceptGoSocket, createNoise, createBridge,
  } = options;
  if (typeof directory !== 'string' || !directory) throw new TypeError('directory is required');
  let directoryStat;
  try { directoryStat = fs.statSync(directory); } catch { throw new Error('directory does not exist'); }
  if (!directoryStat.isDirectory()) throw new Error('directory must be a directory');
  if (typeof identity !== 'function') throw new TypeError('identity must be a function');
  if (typeof acceptGoSocket !== 'function') throw new TypeError('acceptGoSocket must be a function');
  if (typeof createBridge !== 'function') throw new TypeError('createBridge must be a function');

  const net = options.net ?? nodeNet;
  if (!net || typeof net.createServer !== 'function') throw new TypeError('net.createServer is required');
  const interfaceSource = options.networkInterfaces ?? options.interfaces ?? os.networkInterfaces;
  if (typeof interfaceSource !== 'function') throw new TypeError('networkInterfaces must be a function');
  const now = options.now ?? (() => Date.now());
  const randomBytes = options.randomBytes ?? nodeRandomBytes;
  if (typeof now !== 'function' || typeof randomBytes !== 'function') throw new TypeError('invalid test dependencies');
  const setTimer = options.setTimeout ?? ((fn, ms) => setTimeout(fn, ms));
  const clearTimer = options.clearTimeout ?? (handle => clearTimeout(handle));
  const pairingMs = options.pairingMs ?? DEFAULTS.pairingMs;
  const handshakeTimeoutMs = options.handshakeTimeoutMs ?? DEFAULTS.handshakeTimeoutMs;
  const interfacePollMs = options.interfacePollMs ?? DEFAULTS.interfacePollMs;
  const maxConnections = options.maxConnections ?? DEFAULTS.maxConnections;
  const maxHandshakes = options.maxHandshakes ?? DEFAULTS.maxHandshakes;
  const configuredPort = options.port;
  for (const [name, value] of Object.entries({ pairingMs, handshakeTimeoutMs, interfacePollMs, maxConnections, maxHandshakes })) {
    if (!Number.isInteger(value) || value <= 0) throw new RangeError(`${name} must be a positive integer`);
  }
  if (configuredPort !== undefined && (!Number.isInteger(configuredPort) || configuredPort < 0 || configuredPort > 65535)) {
    throw new RangeError('port must be an integer from 0 to 65535');
  }
  const appVersion = version === undefined ? '' : String(version);
  const filePath = path.join(directory, STATE_FILE);

  let state = blankState(null);
  let loaded = false;
  let fileExisted = false;
  let started = false;
  let closed = false;
  let identityError = null;
  let currentIdentity = null;
  let storageError = null;
  let pairing = null;
  let previewNumber = randomInt(1_000_000);
  let pollTimer = null;
  let tempSeq = 0;
  const contexts = new Set();
  const active = new Map();
  const closing = new Set();
  const runtime = {
    server: null,
    listening: false,
    binding: false,
    error: null,
    autoRecover: false,
    actualPort: null,
    address: null,
    netmask: null,
    generation: 0,
  };
  let queueTail = Promise.resolve();

  // ── serialization and small utilities ─────────────────────────────────────

  function enqueue(task) {
    const run = queueTail.then(task, task);
    queueTail = run.then(() => undefined, () => undefined);
    return run;
  }

  function safeClearTimer(handle) {
    if (handle === null || handle === undefined) return;
    try { clearTimer(handle); } catch { /* already gone */ }
  }

  function unref(handle) {
    try { handle?.unref?.(); } catch { /* optional */ }
  }

  function destroySocket(socket) {
    try { socket?.destroy?.(); } catch { /* already gone */ }
  }

  function destroyDuplex(duplex) {
    try { duplex?.destroy?.(); } catch { /* already gone */ }
  }

  function secureRandomBytes(size) {
    let value;
    try { value = randomBytes(size); } catch { return null; }
    if (!(value instanceof Uint8Array) || value.length !== size) return null;
    return Buffer.from(value);
  }

  function readInterfaces() {
    let raw;
    try { raw = interfaceSource(); } catch { return []; }
    try { return normalizeInterfaces(raw); } catch { return []; }
  }

  // ── private atomic persistence ─────────────────────────────────────────────

  function sanitizeState(parsed) {
    const binding = typeof parsed.identity === 'string' && /^[0-9a-f]{64}$/.test(parsed.identity)
      ? parsed.identity : null;
    let interfaceId = typeof parsed.interfaceId === 'string' && parsed.interfaceId.trim() && parsed.interfaceId.length <= 256
      ? parsed.interfaceId : null;
    const addressOctets = interfaceId ? parseIPv4(parsed.address) : null;
    const mask = interfaceId ? canonicalNetmask(parsed.netmask) : null;
    let address = addressOctets ? addressOctets.join('.') : null;
    if (!address || !mask) {
      address = null;
    }
    const selectionComplete = Boolean(interfaceId && address && mask);
    const enabled = parsed.enabled === true && selectionComplete;
    const port = Number.isInteger(parsed.port) && parsed.port >= 0 && parsed.port <= 65535 ? parsed.port : 0;
    const devices = [];
    const seen = new Set();
    if (Array.isArray(parsed.devices)) {
      for (const item of parsed.devices) {
        if (devices.length >= MAX_TRUSTED_DEVICES) break;
        if (!item || typeof item !== 'object') continue;
        const key = canonicalPublicKey(item.publicKey);
        if (!key) continue;
        // Keep a well-formed stored id even if it does not equal fingerprint(key).
        // Dropping such a record would let a colliding key enroll as new; keeping
        // it makes admit() reject that id until the user explicitly revokes it.
        if (typeof item.id !== 'string' || !/^[0-9a-f]{16}$/.test(item.id) || seen.has(item.id)) continue;
        const id = item.id;
        const name = cleanText(item.name, 64) || 'device';
        const pairedAt = Number.isFinite(item.pairedAt) && item.pairedAt >= 0 ? Math.floor(item.pairedAt) : 0;
        seen.add(id);
        devices.push({ id, publicKey: key.key, name, pairedAt });
      }
    }
    if (!selectionComplete) interfaceId = interfaceId ?? null;
    return {
      v: STATE_VERSION,
      identity: binding,
      enabled,
      interfaceId,
      address: selectionComplete ? address : null,
      netmask: selectionComplete ? mask : null,
      port,
      devices,
    };
  }

  function loadStateFromDisk() {
    loaded = true;
    storageError = null;
    let text;
    try {
      text = fs.readFileSync(filePath, 'utf8');
      fileExisted = true;
    } catch (error) {
      if (error && error.code === 'ENOENT') {
        state = blankState(null);
        fileExisted = false;
        return;
      }
      state = blankState(null);
      fileExisted = true;
      storageError = errors.storage;
      return;
    }
    let parsed;
    try { parsed = JSON.parse(text); } catch {
      state = blankState(null);
      storageError = errors.storage;
      return;
    }
    if (!parsed || typeof parsed !== 'object' || Array.isArray(parsed) || parsed.v !== STATE_VERSION) {
      state = blankState(null);
      storageError = errors.storage;
      return;
    }
    state = sanitizeState(parsed);
  }

  function isPristine(snapshot) {
    return !snapshot.enabled
      && snapshot.devices.length === 0
      && !snapshot.interfaceId
      && !snapshot.address
      && !snapshot.netmask
      && !snapshot.port;
  }

  function serializeState(snapshot) {
    return `${JSON.stringify({
      v: STATE_VERSION,
      identity: snapshot.identity,
      enabled: snapshot.enabled,
      interfaceId: snapshot.interfaceId,
      address: snapshot.address,
      netmask: snapshot.netmask,
      port: snapshot.port,
      devices: snapshot.devices.map(device => ({
        id: device.id,
        publicKey: device.publicKey,
        name: device.name,
        pairedAt: device.pairedAt,
      })),
    }, null, 2)}\n`;
  }

  function writeFileAtomic(target, text) {
    const dir = path.dirname(target);
    const suffix = `${process.pid}.${Date.now().toString(36)}.${++tempSeq}.${nodeRandomBytes(6).toString('hex')}`;
    const temp = path.join(dir, `.${STATE_FILE}.${suffix}.tmp`);
    let fd = null;
    try {
      fd = fs.openSync(temp, 'wx', 0o600);
      fs.writeFileSync(fd, text, { encoding: 'utf8' });
      fs.fsyncSync(fd);
      fs.closeSync(fd);
      fd = null;
      fs.renameSync(temp, target);
      try { fs.chmodSync(target, 0o600); } catch { /* Windows has no POSIX mode bits */ }
      try {
        const dirFd = fs.openSync(dir, 'r');
        try { fs.fsyncSync(dirFd); } catch { /* not supported on every platform */ }
        finally { fs.closeSync(dirFd); }
      } catch { /* best effort */ }
    } catch (error) {
      if (fd !== null) { try { fs.closeSync(fd); } catch { /* ignore */ } }
      try { fs.unlinkSync(temp); } catch { /* temp never created */ }
      throw error;
    }
  }

  function persistSnapshot(snapshot) {
    if (!fileExisted && isPristine(snapshot)) return true;
    try {
      writeFileAtomic(filePath, serializeState(snapshot));
      fileExisted = true;
      storageError = null;
      return true;
    } catch {
      storageError = errors.storage;
      return false;
    }
  }

  // ── identity, invitations and re-checked authorizations ────────────────────

  function readIdentity() {
    let raw;
    try { raw = identity(); } catch { return { ok: false, error: errors.identity }; }
    if (!raw || typeof raw !== 'object') return { ok: false, error: errors.identity };
    const key = canonicalPublicKey(raw.publicKey);
    if (!key) return { ok: false, error: errors.identity };
    if (typeof raw.deviceId !== 'string' || !raw.deviceId || raw.deviceId.length > 200 || /[\u0000-\u001f\u007f]/.test(raw.deviceId)) {
      return { ok: false, error: errors.identity };
    }
    return {
      ok: true,
      binding: bindingFor(key.key, raw.deviceId),
      publicKey: key.key,
      // Go's Gateway.id is fingerprint(hostPublicKey), not the Remote account UUID.
      goId: fingerprint(Buffer.from(key.key, 'base64url')),
      name: cleanText(raw.name, 64) || 'DSH Host',
      deviceId: raw.deviceId,
    };
  }

  function clearPairing() {
    if (!pairing) return;
    safeClearTimer(pairing.timer);
    pairing = null;
  }

  function currentPairing() {
    if (!pairing) return null;
    if (pairing.expires <= now()) {
      clearPairing();
      return null;
    }
    return pairing;
  }

  function identityUnavailable() {
    stopRuntimeSync(null, { autoRecover: false });
    if (state.enabled) state = { ...state, enabled: false };
  }

  function invalidateForIdentity(read) {
    stopRuntimeSync(null, { autoRecover: false });
    state = blankState(read.binding);
    persistSnapshot(state);
  }

  function syncIdentity() {
    const read = readIdentity();
    if (!read.ok) {
      identityError = read.error;
      identityUnavailable();
      return false;
    }
    identityError = null;
    if (!state.identity || state.identity !== read.binding) {
      currentIdentity = read;
      invalidateForIdentity(read);
      return true;
    }
    currentIdentity = read;
    return true;
  }

  // ── listener lifecycle ─────────────────────────────────────────────────────

  function clearPoll() {
    if (pollTimer === null) return;
    safeClearTimer(pollTimer);
    pollTimer = null;
  }

  function schedulePoll() {
    if (pollTimer !== null || closed || !started || !state.enabled || identityError) return;
    try {
      pollTimer = setTimer(() => {
        pollTimer = null;
        if (closed) return;
        void enqueue(async () => {
          if (closed) return;
          await pollTick();
        }).catch(() => {});
      }, interfacePollMs);
      unref(pollTimer);
    } catch {
      pollTimer = null;
    }
  }

  function stopRuntimeSync(error = null, { autoRecover = false } = {}) {
    runtime.generation++;
    clearPoll();
    clearPairing();
    for (const ctx of [...contexts]) terminateContext(ctx);
    const server = runtime.server;
    runtime.server = null;
    runtime.listening = false;
    runtime.binding = false;
    runtime.actualPort = null;
    runtime.address = null;
    runtime.netmask = null;
    if (server) closeServerTracked(server);
    runtime.error = error;
    runtime.autoRecover = Boolean(autoRecover);
  }

  function closeServerTracked(server) {
    if (!server) return;
    let resolveClose;
    const promise = new Promise(resolve => { resolveClose = resolve; });
    closing.add(promise);
    let finished = false;
    const done = () => {
      if (finished) return;
      finished = true;
      closing.delete(promise);
      resolveClose();
    };
    try {
      if (typeof server.close === 'function') server.close(done);
      else done();
    } catch {
      done();
    }
  }

  async function drainCloses() {
    while (closing.size > 0) await Promise.all([...closing]);
  }

  function mapBindError(error) {
    const code = error?.code;
    if (code === 'EADDRINUSE') return errors.portInUse;
    if (code === 'EACCES' || code === 'EPERM') return errors.permissionDenied;
    if (code === 'EADDRNOTAVAIL' || code === 'ENODEV' || code === 'ENXIO') return errors.interfaceUnavailable;
    return errors.listenFailed;
  }

  function onRuntimeServerError(server, error) {
    if (closed || runtime.server !== server) return;
    stopRuntimeSync(mapBindError(error), { autoRecover: false });
  }

  async function startBound(entry, requestedPort) {
    await drainCloses();
    if (closed || !started || !state.enabled || identityError || !currentIdentity) {
      return { ok: false, error: 'stopped' };
    }
    clearPoll();
    let server;
    try {
      server = net.createServer(socket => onConnection(server, socket));
    } catch {
      runtime.error = errors.listenFailed;
      runtime.autoRecover = false;
      clearPoll();
      return { ok: false, error: errors.listenFailed };
    }
    const generation = ++runtime.generation;
    runtime.server = server;
    runtime.binding = true;
    runtime.listening = false;
    runtime.actualPort = null;
    runtime.address = null;
    runtime.netmask = null;
    const outcome = await new Promise(resolve => {
      let settled = false;
      server.on('error', error => {
        if (!settled) {
          settled = true;
          resolve({ ok: false, error: mapBindError(error) });
          return;
        }
        if (runtime.server === server) onRuntimeServerError(server, error);
      });
      server.once('listening', () => {
        if (settled) return;
        settled = true;
        if (closed || runtime.server !== server || runtime.generation !== generation) {
          resolve({ ok: false, error: 'stopped' });
          return;
        }
        let address;
        try { address = server.address(); } catch { address = null; }
        const port = address && typeof address === 'object' ? address.port : null;
        if (!Number.isInteger(port) || port <= 0) {
          resolve({ ok: false, error: errors.listenFailed });
          return;
        }
        resolve({ ok: true, port });
      });
      // close() can run while listen() is still pending (for example an
      // immediate shutdown right after enabling).  Node emits 'close' but may
      // emit neither 'listening' nor 'error' in that case, so settle here to
      // avoid leaving the serialized queue and close() waiting forever.
      server.once('close', () => {
        if (settled) return;
        settled = true;
        resolve({ ok: false, error: 'stopped' });
      });
      try {
        server.listen({ port: requestedPort, host: entry.address, exclusive: true });
      } catch (error) {
        if (!settled) {
          settled = true;
          resolve({ ok: false, error: mapBindError(error) });
        }
      }
    });
    if (!outcome.ok) {
      if (runtime.server === server) {
        runtime.server = null;
        runtime.listening = false;
        runtime.binding = false;
        runtime.actualPort = null;
        runtime.address = null;
        runtime.netmask = null;
        runtime.generation++;
        closeServerTracked(server);
        if (outcome.error !== 'stopped') {
          runtime.error = outcome.error;
          if (outcome.error === errors.interfaceUnavailable) {
            runtime.autoRecover = true;
            schedulePoll();
          } else {
            runtime.autoRecover = false;
            clearPoll();
          }
        }
      }
      return outcome;
    }
    if (closed || runtime.server !== server || runtime.generation !== generation || !state.enabled || identityError) {
      if (runtime.server === server) stopRuntimeSync('stopped', { autoRecover: false });
      return { ok: false, error: 'stopped' };
    }
    runtime.listening = true;
    runtime.binding = false;
    runtime.actualPort = outcome.port;
    runtime.address = entry.address;
    runtime.netmask = entry.netmask;
    runtime.error = null;
    runtime.autoRecover = true;
    if (state.port !== outcome.port) {
      state = { ...state, port: outcome.port };
      persistSnapshot(state);
    }
    schedulePoll();
    return { ok: true, port: outcome.port };
  }

  function pendingCount() {
    let count = 0;
    for (const ctx of contexts) if (ctx.state !== 'ready') count++;
    return count;
  }

  function onConnection(server, socket) {
    if (closed || !runtime.listening || runtime.server !== server || !state.enabled || identityError) {
      try { socket?.on?.('error', () => {}); } catch { /* ignore */ }
      destroySocket(socket);
      return;
    }
    if (!remoteInSubnet(runtime.address, runtime.netmask, socket?.remoteAddress)) {
      try { socket?.on?.('error', () => {}); } catch { /* ignore */ }
      destroySocket(socket);
      return;
    }
    if (pendingCount() >= maxHandshakes) {
      try { socket?.on?.('error', () => {}); } catch { /* ignore */ }
      destroySocket(socket);
      return;
    }
    const ctx = {
      socket,
      state: 'handshake',
      deviceId: null,
      publicKey: null,
      token: null,
      bridge: null,
      gate: null,
      handshakeTimer: null,
      cleaned: false,
    };
    contexts.add(ctx);
    socket.on('error', () => { if (!ctx.cleaned) terminateContext(ctx); });
    socket.once('close', () => { if (!ctx.cleaned) cleanupContext(ctx); });
    try {
      ctx.handshakeTimer = setTimer(() => {
        ctx.handshakeTimer = null;
        if (ctx.state !== 'ready') terminateContext(ctx);
      }, handshakeTimeoutMs);
      unref(ctx.handshakeTimer);
    } catch {
      ctx.handshakeTimer = null;
    }
    try {
      const returned = acceptGoSocket(socket, {
        createNoise,
        admit: input => admit(ctx, input),
        onReady: (device, body) => onReady(ctx, device, body),
      });
      if (returned && typeof returned.then === 'function') {
        returned.then(undefined, () => { if (!ctx.cleaned) terminateContext(ctx); });
      }
    } catch {
      if (!ctx.cleaned) terminateContext(ctx);
    }
  }

  function cleanupContext(ctx) {
    if (ctx.cleaned) return;
    ctx.cleaned = true;
    ctx.state = 'closed';
    safeClearTimer(ctx.handshakeTimer);
    ctx.handshakeTimer = null;
    contexts.delete(ctx);
    if (active.get(ctx.deviceId) === ctx) active.delete(ctx.deviceId);
    const bridge = ctx.bridge;
    ctx.bridge = null;
    if (bridge && typeof bridge.close === 'function') {
      try {
        const done = Promise.resolve(bridge.close()).catch(() => {});
        closing.add(done);
        done.then(() => closing.delete(done));
      } catch { /* bridge cleanup must not escape */ }
    }
  }

  function terminateContext(ctx) {
    if (ctx.cleaned) return;
    cleanupContext(ctx);
    destroySocket(ctx.socket);
  }

  // ── admission and bridge ownership ─────────────────────────────────────────

  // Keep failures indistinguishable on the wire. Only the local Host gets a
  // fixed category; no input, address, invitation label, or key goes to logs.
  const lastFailure = new Map();
  function rejectInvite(category) {
    const time = now();
    if (time - (lastFailure.get(category) ?? -Infinity) >= 2000) {
      lastFailure.set(category, time);
      try { options.onPairFailure?.(category); } catch { /* logging never changes admission */ }
    }
    return { body: errorBody('expired') };
  }

  function installAdmission(ctx, record, token) {
    const device = Object.freeze({ id: record.id, name: record.name, publicKey: record.publicKey });
    ctx.state = 'admitted';
    ctx.deviceId = record.id;
    ctx.publicKey = record.publicKey;
    ctx.token = token;
    const body = {
      v: 1,
      name: currentIdentity.name,
      id: currentIdentity.goId,
      platform: process.platform,
      version: appVersion,
      token,
    };
    return { body, device };
  }

  function generateToken() {
    const bytes = secureRandomBytes(32);
    return bytes ? bytes.toString('base64url') : null;
  }

  function admit(ctx, input) {
    if (closed || !started || ctx.cleaned || ctx.state !== 'handshake') return { body: errorBody('unknown') };
    if (!syncIdentity()) return { body: errorBody('unknown') };
    if (ctx.cleaned || !state.enabled || !runtime.listening || !runtime.server) return { body: errorBody('unknown') };
    if (!input || typeof input !== 'object') return { body: errorBody('unknown') };
    const hello = input.hello;
    if (!hello || typeof hello !== 'object' || Array.isArray(hello)) return { body: errorBody('unknown') };
    if (hello.v !== 1) return { body: errorBody('version') };
    // Original Go phone clients omit kind entirely (their hello is v/name/
    // platform/pair); absence therefore means app.  Any explicit non-app kind
    // (computer, hive, ...) is refused before an invitation can be consumed.
    if (hello.kind !== undefined && hello.kind !== 'app') return { body: errorBody('unknown') };
    const keyBytes = rawPublicKey(input.publicKey);
    if (!keyBytes) return { body: errorBody('unknown') };
    const id = fingerprint(keyBytes);
    const publicKey = keyBytes.toString('base64url');
    let record = state.devices.find(device => device.id === id);
    // A stored id is bound to the complete 32-byte key.  A mismatched record
    // is a hard refusal (same as Go's #admit), never an opportunity to enroll.
    if (record && record.publicKey !== publicKey) return { body: errorBody('unknown') };

    // Capacity is checked before touching the invitation so a busy server never
    // burns a one-time secret.  A reconnecting known device replaces its own slot.
    if (!active.has(id) && active.size >= maxConnections) return { body: errorBody('busy') };

    const token = generateToken();
    if (!token) return { body: errorBody('unknown') };

    // A reconnect omits pair. An explicit pairing request must use the active
    // invitation, even if the initiating key is already trusted.
    if (!record || hello.pair !== undefined) {
      if (typeof hello.pair !== 'string' || hello.pair.length === 0) return { body: errorBody('unknown') };
      const invitation = currentPairing();
      if (!invitation) return rejectInvite('NO_ACTIVE_INVITE');
      if (!sameSecret(hello.pair, invitation.secret)) {
        const canonical = hello.pair.length === 22 && Buffer.from(hello.pair, 'base64url').toString('base64url') === hello.pair;
        return rejectInvite(canonical ? 'INVITE_MISMATCH' : 'INVITE_FORMAT');
      }
    }
    if (!record) {
      if (state.devices.length >= MAX_TRUSTED_DEVICES) return { body: errorBody('busy') };
      const fresh = {
        id,
        publicKey,
        name: cleanText(hello.name, 64) || 'device',
        pairedAt: now(),
      };
      const tentative = { ...state, devices: [...state.devices, fresh] };
      // A new authorization must be durable before it is admitted.  If the
      // private atomic write fails, fail closed and leave the invitation intact.
      if (!persistSnapshot(tentative)) return { body: errorBody('unknown') };
      state = tentative;
      record = fresh;
    }
    if (hello.pair !== undefined) clearPairing();
    return installAdmission(ctx, record, token);
  }

  function onReady(ctx, deviceArg, bodyArg) {
    if (closed || ctx.cleaned || ctx.state !== 'admitted') return null;
    if (!syncIdentity()) { terminateContext(ctx); return null; }
    if (ctx.cleaned || !state.enabled || !runtime.listening || !runtime.server) {
      terminateContext(ctx);
      return null;
    }
    // Re-check the store, not the object handed back by the gateway.
    const record = state.devices.find(device => device.id === ctx.deviceId);
    if (!record || record.publicKey !== ctx.publicKey) {
      terminateContext(ctx);
      return null;
    }
    if (!deviceArg || typeof deviceArg !== 'object' || deviceArg.id !== ctx.deviceId) {
      terminateContext(ctx);
      return null;
    }
    if (typeof deviceArg.publicKey === 'string' && deviceArg.publicKey !== ctx.publicKey) {
      terminateContext(ctx);
      return null;
    }
    if (!bodyArg || typeof bodyArg !== 'object' || typeof ctx.token !== 'string' || bodyArg.token !== ctx.token) {
      terminateContext(ctx);
      return null;
    }
    const existing = active.get(ctx.deviceId);
    if (!existing && active.size >= maxConnections) {
      terminateContext(ctx);
      return null;
    }
    let bridge;
    try {
      bridge = createBridge({
        device: Object.freeze({ id: record.id, name: record.name, publicKey: record.publicKey }),
        token: ctx.token,
      });
    } catch {
      terminateContext(ctx);
      return null;
    }
    if (!bridge || typeof bridge.accept !== 'function' || typeof bridge.close !== 'function') {
      if (bridge && typeof bridge.close === 'function') { try { bridge.close(); } catch { /* ignore */ } }
      terminateContext(ctx);
      return null;
    }
    // Install the replacement only after the new bridge exists.  If creation
    // failed above, the healthy old connection was never disturbed.
    if (existing) terminateContext(existing);
    ctx.bridge = bridge;
    ctx.state = 'ready';
    safeClearTimer(ctx.handshakeTimer);
    ctx.handshakeTimer = null;
    active.set(ctx.deviceId, ctx);
    const gate = makeGate(ctx);
    ctx.gate = gate;
    return gate;
  }

  function makeGate(ctx) {
    const gate = (service, duplex) => {
      if (closed || ctx.cleaned || ctx.state !== 'ready' || ctx.gate !== gate || active.get(ctx.deviceId) !== ctx) {
        destroyDuplex(duplex);
        return null;
      }
      if (!syncIdentity()) { destroyDuplex(duplex); return null; }
      if (ctx.cleaned || closed || ctx.gate !== gate || active.get(ctx.deviceId) !== ctx) {
        destroyDuplex(duplex);
        return null;
      }
      if (!state.enabled || !runtime.listening) { destroyDuplex(duplex); return null; }
      // Go permits agents, dsh, hive and p2p; this manager exposes only the
      // phone app services and explicitly refuses hive and every other name.
      if (service !== 'agents' && service !== 'dsh') { destroyDuplex(duplex); return null; }
      const bridge = ctx.bridge;
      if (!bridge) { destroyDuplex(duplex); return null; }
      try {
        return bridge.accept(service, duplex);
      } catch {
        destroyDuplex(duplex);
        return null;
      }
    };
    Object.defineProperty(gate, 'close', {
      value: () => { if (ctx.gate === gate) terminateContext(ctx); },
      enumerable: false,
    });
    return gate;
  }

  // ── status snapshots ───────────────────────────────────────────────────────

  function closedSnapshot() {
    return {
      enabled: false,
      listening: false,
      interfaces: readInterfaces().map(({ id, label, address }) => ({ id, label, address })),
      devices: [],
      error: errors.closed,
    };
  }

  function snapshotFrom(list, { includeLink = false, overlayError = null } = {}) {
    const interfaces = list.map(({ id, label, address }) => ({ id, label, address }));
    if (closed) return closedSnapshot();
    if (!currentIdentity || identityError) {
      const result = {
        enabled: false,
        listening: false,
        interfaces,
        devices: [],
      };
      const error = overlayError ?? identityError ?? errors.identity;
      if (error) result.error = error;
      return result;
    }
    const enabled = state.enabled;
    const listening = enabled && runtime.listening && !closed;
    const result = { enabled, listening, interfaces };
    if (state.interfaceId) result.interfaceId = state.interfaceId;
    if (listening) {
      result.address = runtime.address ?? state.address;
      result.port = runtime.actualPort;
    }
    result.devices = state.devices.map(device => ({
      id: device.id,
      name: device.name,
      connected: active.get(device.id)?.state === 'ready',
    }));
    const invitation = currentPairing();
    if (invitation && listening) {
      result.pairing = includeLink
        ? { link: invitation.link, expires: invitation.expires }
        : { expires: invitation.expires };
    }
    const error = overlayError ?? runtime.error ?? storageError ?? null;
    if (error) result.error = error;
    return result;
  }

  function requestedPortFor(input, auto = false) {
    let value;
    if (auto) {
      value = state.port ?? 0;
    } else if (input && typeof input === 'object' && input.port !== undefined) {
      value = input.port;
    } else if (Number.isInteger(state.port) && state.port > 0) {
      // A saved real port wins over a configured initial preference (often 0),
      // so a safe restart keeps the same address:port.
      value = state.port ?? 0;
    } else if (configuredPort !== undefined) {
      value = configuredPort;
    } else {
      value = 0;
    }
    if (!Number.isInteger(value) || value < 0 || value > 65535) throw new RangeError('invalid port');
    return value;
  }

  function snapshot(list = readInterfaces(), options) {
    return snapshotFrom(list, options);
  }

  // ── operations ─────────────────────────────────────────────────────────────

  async function startInternal() {
    if (closed) return closedSnapshot();
    if (!loaded) loadStateFromDisk();
    if (started) return snapshot();
    started = true;
    if (!syncIdentity()) return snapshot();
    let list = readInterfaces();
    if (!state.enabled) return snapshot(list);
    const entry = list.find(item => item.id === state.interfaceId);
    const matches = Boolean(entry && entry.address === state.address && entry.netmask === state.netmask);
    if (!matches) {
      runtime.error = entry ? errors.interfaceChanged : errors.interfaceUnavailable;
      runtime.autoRecover = true;
      schedulePoll();
      return snapshot(readInterfaces());
    }
    let requested;
    try { requested = requestedPortFor(undefined, false); } catch {
      runtime.error = errors.listenFailed;
      runtime.autoRecover = false;
      return snapshot(readInterfaces());
    }
    await startBound(entry, requested);
    return snapshot(readInterfaces());
  }

  async function doStatus() {
    if (!syncIdentity()) return snapshot(readInterfaces());
    let list = readInterfaces();
    if (state.enabled) {
      const entry = list.find(item => item.id === state.interfaceId);
      const matches = Boolean(entry && entry.address === state.address && entry.netmask === state.netmask);
      if (runtime.listening) {
        if (!matches) {
          stopRuntimeSync(entry ? errors.interfaceChanged : errors.interfaceUnavailable, { autoRecover: true });
          schedulePoll();
        }
      } else if (runtime.autoRecover && !runtime.binding) {
        if (matches) {
          let requested;
          try { requested = requestedPortFor(undefined, true); } catch { requested = 0; }
          await startBound(entry, requested);
          list = readInterfaces();
        } else {
          const error = entry ? errors.interfaceChanged : errors.interfaceUnavailable;
          if (runtime.error !== error) runtime.error = error;
        }
      }
    }
    return snapshot(list);
  }

  async function doEnable(input) {
    if (!syncIdentity()) return snapshot(readInterfaces());
    let list = readInterfaces();
    // If the current binding has already vanished, stop it before considering
    // the requested one.  A valid existing listener stays untouched on bad input.
    if (state.enabled && runtime.listening) {
      const current = list.find(item => item.id === state.interfaceId);
      const matches = Boolean(current && current.address === state.address && current.netmask === state.netmask);
      if (!matches) {
        stopRuntimeSync(current ? errors.interfaceChanged : errors.interfaceUnavailable, { autoRecover: true });
        schedulePoll();
      }
    }
    if (!input || typeof input !== 'object' || Array.isArray(input)
      || typeof input.interfaceId !== 'string' || !input.interfaceId) {
      return snapshot(readInterfaces(), { overlayError: errors.invalidInput });
    }
    let requested;
    try { requested = requestedPortFor(input, false); } catch {
      return snapshot(readInterfaces(), { overlayError: errors.invalidPort });
    }
    const entry = list.find(item => item.id === input.interfaceId);
    if (!entry) return snapshot(readInterfaces(), { overlayError: errors.unknownInterface });
    if (state.enabled && runtime.listening && !closed
      && state.interfaceId === entry.id && state.address === entry.address && state.netmask === entry.netmask) {
      const samePort = input.port === undefined || requested === runtime.actualPort;
      if (samePort) return snapshot(readInterfaces());
    }
    const next = { ...state, enabled: true, interfaceId: entry.id, address: entry.address, netmask: entry.netmask };
    if (!persistSnapshot(next)) return snapshot(readInterfaces(), { overlayError: errors.storage });
    state = next;
    stopRuntimeSync(null, { autoRecover: false });
    await drainCloses();
    if (closed) return closedSnapshot();
    list = readInterfaces();
    const fresh = list.find(item => item.id === state.interfaceId);
    const stillMatches = Boolean(fresh && fresh.address === state.address && fresh.netmask === state.netmask);
    if (!stillMatches) {
      runtime.error = fresh ? errors.interfaceChanged : errors.interfaceUnavailable;
      runtime.autoRecover = true;
      schedulePoll();
      return snapshot(list);
    }
    await startBound(fresh, requested);
    return snapshot(readInterfaces());
  }

  async function doDisable() {
    syncIdentity();
    stopRuntimeSync(null, { autoRecover: false });
    let saved = true;
    if (state.enabled) {
      state = { ...state, enabled: false };
      saved = persistSnapshot(state);
    }
    await drainCloses();
    return snapshot(readInterfaces(), saved ? {} : { overlayError: errors.storage });
  }

  async function doPair() {
    if (!syncIdentity()) return snapshot(readInterfaces());
    let list = readInterfaces();
    if (state.enabled && runtime.listening) {
      const entry = list.find(item => item.id === state.interfaceId);
      const matches = Boolean(entry && entry.address === state.address && entry.netmask === state.netmask);
      if (!matches) {
        stopRuntimeSync(entry ? errors.interfaceChanged : errors.interfaceUnavailable, { autoRecover: true });
        schedulePoll();
      }
    }
    if (!state.enabled || !runtime.listening || !runtime.server || !runtime.address || !runtime.actualPort) {
      return snapshot(readInterfaces(), { overlayError: runtime.error ?? errors.notListening });
    }
    const secretBytes = secureRandomBytes(16);
    if (!secretBytes) return snapshot(list, { overlayError: errors.pairingFailed });
    const secret = secretBytes.toString('base64url');
    const host = currentIdentity;
    const expires = now() + pairingMs;
    // Go previews n but saves the real name from the authenticated handshake.
    // The visual label is independent of the 128-bit invitation. It is never a credential.
    previewNumber = (previewNumber + 1) % 1_000_000;
    const preview = `LAN-${String(previewNumber).padStart(6, '0')} ${host.name}`;
    const link = `dshgo://pair?v=1&n=${encodeURIComponent(preview.toWellFormed())}`
      + `&k=${host.publicKey}&s=${secret}&a=${runtime.address}:${runtime.actualPort}`;
    clearPairing();
    const next = { secret, expires, link, timer: null };
    try {
      next.timer = setTimer(() => { if (pairing === next) pairing = null; }, pairingMs);
      unref(next.timer);
    } catch {
      return snapshot(list, { overlayError: errors.pairingFailed });
    }
    pairing = next;
    return snapshot(list, { includeLink: true });
  }

  async function doCancel() {
    syncIdentity();
    clearPairing();
    return snapshot(readInterfaces());
  }

  async function doRevoke(input) {
    if (!syncIdentity()) return snapshot(readInterfaces());
    const id = input && typeof input === 'object' ? input.id : undefined;
    if (typeof id !== 'string' || !id) return snapshot(readInterfaces(), { overlayError: errors.invalidInput });
    if (!state.devices.some(device => device.id === id)) {
      return snapshot(readInterfaces(), { overlayError: errors.unknownDevice });
    }
    state = { ...state, devices: state.devices.filter(device => device.id !== id) };
    // Revocation is enforced in memory immediately, even if the disk write fails.
    for (const ctx of [...contexts]) {
      if (ctx.deviceId === id) terminateContext(ctx);
    }
    const saved = persistSnapshot(state);
    if (!saved) {
      // A revocation that could not be made durable must not leave the LAN
      // listener serving any remaining authorizations.  Fail closed in memory;
      // a later successful write (after storage is repaired) restores service.
      state = { ...state, enabled: false };
      stopRuntimeSync(errors.storage, { autoRecover: false });
    }
    return snapshot(readInterfaces(), saved ? {} : { overlayError: errors.storage });
  }

  async function pollTick() {
    if (closed) return;
    if (!state.enabled) { clearPoll(); return; }
    if (!syncIdentity()) return;
    const list = readInterfaces();
    const entry = list.find(item => item.id === state.interfaceId);
    const matches = Boolean(entry && entry.address === state.address && entry.netmask === state.netmask);
    if (runtime.listening) {
      if (!matches) {
        stopRuntimeSync(entry ? errors.interfaceChanged : errors.interfaceUnavailable, { autoRecover: true });
      }
      if (state.enabled && runtime.autoRecover) schedulePoll();
      return;
    }
    if (runtime.autoRecover) {
      if (matches) {
        let requested;
        try { requested = requestedPortFor(undefined, true); } catch { requested = 0; }
        await startBound(entry, requested);
      } else {
        const error = entry ? errors.interfaceChanged : errors.interfaceUnavailable;
        if (runtime.error !== error) runtime.error = error;
        schedulePoll();
      }
      return;
    }
    clearPoll();
  }

  async function closeInternal() {
    await drainCloses();
  }

  async function start() {
    return enqueue(async () => {
      if (closed) return closedSnapshot();
      return startInternal();
    });
  }

  async function control(action, input) {
    if (!['status', 'enable', 'disable', 'pair', 'cancel', 'revoke'].includes(action)) {
      throw new TypeError(`unknown control action: ${String(action)}`);
    }
    return enqueue(async () => {
      if (closed) return closedSnapshot();
      if (!started) {
        const first = await startInternal();
        if (closed) return closedSnapshot();
        // startInternal only fails softly; proceed with the requested action
        // unless identity loading left the manager unable to act.
        void first;
      }
      switch (action) {
        case 'status': return doStatus();
        case 'enable': return doEnable(input);
        case 'disable': return doDisable();
        case 'pair': return doPair();
        case 'cancel': return doCancel();
        case 'revoke': return doRevoke(input);
        default: throw new TypeError('unreachable');
      }
    });
  }

  async function close() {
    // Begin releasing handles synchronously so a caller that does not await
    // close() still cannot leave a listener or bridge alive.  The returned
    // promise waits for earlier serialized work and the close callbacks.
    if (!closed) {
      closed = true;
      stopRuntimeSync(null, { autoRecover: false });
      for (const ctx of [...contexts]) terminateContext(ctx);
      clearPairing();
      clearPoll();
    }
    return enqueue(closeInternal);
  }

  return { start, control, close, numberedInvites: true };
}

export default createGoManager;
