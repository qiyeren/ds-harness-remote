import { test } from 'node:test';
import assert from 'node:assert/strict';
import realNet from 'node:net';
import os from 'node:os';
import path from 'node:path';
import fs from 'node:fs';
import { createHash } from 'node:crypto';
import { setTimeout as realDelay } from 'node:timers/promises';
import { createGoManager } from '../go-lan/manager.mjs';

// ── test doubles ────────────────────────────────────────────────────────────
// Everything here is loopback-only: the manager gets a tiny net wrapper that
// redirects its chosen private bind host to 127.0.0.1, and the fake gateway
// speaks a newline-JSON stand-in for Noise so the real accept/admit/onReady
// lifecycle runs over actual TCP sockets.

const DEFAULT_INTERFACES = [
  { id: 'lan-wifi', name: 'Wi-Fi', label: 'Wi-Fi', address: '192.168.50.10', netmask: '255.255.255.0', family: 'IPv4', internal: false },
  { id: 'lan-eth', name: 'Ethernet', label: 'Ethernet', address: '10.0.0.20', netmask: '255.0.0.0', family: 'IPv4', internal: false },
];

function makeClock(start = 1_700_000_000_000) {
  let value = start;
  let seq = 0;
  const timers = new Map();
  function setTimeoutFake(fn, ms = 0, ...args) {
    const id = ++seq;
    const delay = Math.max(0, Number(ms) || 0);
    timers.set(id, { at: value + delay, order: id, fn: () => fn(...args) });
    return id;
  }
  function clearTimeoutFake(id) { timers.delete(id); }
  function advance(ms) {
    value += ms;
    for (;;) {
      let dueId = null;
      let due = null;
      for (const [id, timer] of timers) {
        if (timer.at <= value && (!due || timer.at < due.at || (timer.at === due.at && timer.order < due.order))) {
          dueId = id; due = timer;
        }
      }
      if (!due) break;
      timers.delete(dueId);
      due.fn();
    }
    return value;
  }
  return { now: () => value, setTimeout: setTimeoutFake, clearTimeout: clearTimeoutFake, advance, timers };
}

function createLoopbackNet(peerSource = '192.168.50.11') {
  return {
    createServer(listener) {
      const server = realNet.createServer(socket => {
        // When the manager redirects its private bind host to 127.0.0.1, make
        // the accepted socket look like a phone on the selected local subnet.
        // Production code never sees this wrapper and rejects 127.0.0.0/8.
        const peer = typeof peerSource === 'function' ? peerSource() : peerSource;
        try { Object.defineProperty(socket, 'remoteAddress', { value: peer, configurable: true }); } catch { /* ignore */ }
        listener(socket);
      });
      const realListen = server.listen.bind(server);
      server.listen = (options, callback) => {
        if (options && typeof options === 'object') {
          return realListen({ ...options, host: '127.0.0.1', port: options.port ?? 0 }, callback);
        }
        return realListen(options, callback);
      };
      return server;
    },
  };
}

function makeFakeGateway() {
  const state = { connections: [], acceptCalls: 0 };
  function acceptGoSocket(socket, { createNoise, admit, onReady }) {
    state.acceptCalls++;
    const conn = { socket, createNoise, admit, onReady, admission: undefined, gate: null, closed: false, buffer: '' };
    state.connections.push(conn);
    socket.on('error', () => {});
    socket.on('close', () => { conn.closed = true; });
    socket.setEncoding('utf8');
    socket.on('data', chunk => {
      conn.buffer += chunk;
      for (let at; (at = conn.buffer.indexOf('\n')) >= 0;) {
        const line = conn.buffer.slice(0, at);
        conn.buffer = conn.buffer.slice(at + 1);
        if (!line) continue;
        let msg;
        try { msg = JSON.parse(line); } catch { socket.destroy(); return; }
        if (msg.type === 'hello') {
          let result;
          try {
            result = conn.admit({ hello: msg.hello, publicKey: Buffer.from(String(msg.publicKey), 'base64url') });
          } catch (error) {
            socket.destroy();
            throw error;
          }
          conn.admission = result;
          if (socket.destroyed) return;
          socket.write(JSON.stringify({ type: 'reply', body: result.body, device: result.device ?? null }) + '\n');
          if (!result.device) socket.end();
        } else if (msg.type === 'ready') {
          const admission = conn.admission;
          if (!admission?.device) { socket.end(); return; }
          const gate = conn.onReady(msg.device ?? admission.device, msg.body ?? admission.body);
          conn.gate = typeof gate === 'function' ? gate : null;
          if (socket.destroyed) return;
          socket.write(JSON.stringify({ type: 'gate', ok: typeof gate === 'function' }) + '\n');
        }
      }
    });
  }
  return { acceptGoSocket, state };
}

class WireClient {
  constructor(socket) {
    this.socket = socket;
    this.buffer = '';
    this.lines = [];
    this.waiters = [];
    this.closed = false;
    socket.setEncoding('utf8');
    socket.on('data', chunk => this.#data(chunk));
    socket.on('error', () => {});
    socket.on('close', () => {
      this.closed = true;
      for (const wake of this.waiters.splice(0)) wake({ type: 'closed' });
    });
  }
  #data(chunk) {
    this.buffer += chunk;
    for (let at; (at = this.buffer.indexOf('\n')) >= 0;) {
      const line = this.buffer.slice(0, at);
      this.buffer = this.buffer.slice(at + 1);
      if (!line) continue;
      const message = JSON.parse(line);
      const wake = this.waiters.shift();
      if (wake) wake(message); else this.lines.push(message);
    }
  }
  send(message) { this.socket.write(JSON.stringify(message) + '\n'); }
  next() {
    if (this.lines.length) return Promise.resolve(this.lines.shift());
    if (this.closed) return Promise.resolve({ type: 'closed' });
    return new Promise(resolve => this.waiters.push(resolve));
  }
  async hello(publicKey, hello) {
    this.send({ type: 'hello', publicKey: Buffer.from(publicKey).toString('base64url'), hello });
    return this.next();
  }
  async ready(extra = {}) {
    this.send({ type: 'ready', ...extra });
    return this.next();
  }
  close() { this.socket.destroy(); }
}

function connectClient(port) {
  return new Promise((resolve, reject) => {
    const socket = realNet.connect({ host: '127.0.0.1', port });
    const onError = error => { socket.removeListener('connect', onConnect); reject(error); };
    const onConnect = () => { socket.removeListener('error', onError); resolve(new WireClient(socket)); };
    socket.once('error', onError);
    socket.once('connect', onConnect);
  });
}

async function waitUntil(predicate, label = 'condition') {
  const deadline = Date.now() + 4000;
  for (;;) {
    let value = false;
    try { value = await predicate(); } catch { value = false; }
    if (value) return value;
    if (Date.now() > deadline) throw new Error(`timed out waiting for ${label}`);
    await realDelay(5);
  }
}

async function within(promise, ms, message) {
  let timer;
  const deadline = new Promise((_, reject) => {
    timer = setTimeout(() => reject(new Error(message)), ms);
  });
  try { return await Promise.race([promise, deadline]); }
  finally { clearTimeout(timer); }
}

function createEnvironment(t) {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'dsh-go-lan-'));
  const sentinel = '{"sentinel":"do-not-touch-identity"}\n';
  const sentinelPath = path.join(dir, 'identity.json');
  fs.writeFileSync(sentinelPath, sentinel);
  const clock = makeClock();
  const ifaces = { current: structuredClone(DEFAULT_INTERFACES) };
  const identity = { current: { publicKey: Buffer.alloc(32, 1).toString('base64url'), name: 'Test Desktop', deviceId: 'host-device-1' } };
  const gateway = makeFakeGateway();
  const netbox = { peer: '192.168.50.11' };
  const noiseRef = function createNoiseRef() {};
  const bridges = [];
  const bridgeCalls = [];
  const bridgeControl = { throwOnCreate: false, throwOnClose: false, rejectAccept: false };
  const managers = [];
  const createBridge = options => {
    bridgeCalls.push(options);
    if (bridgeControl.throwOnCreate) throw new Error('bridge create failed');
    const bridge = {
      options,
      closed: 0,
      accepted: [],
      accept(service, duplex) {
        if (bridgeControl.rejectAccept) return false;
        bridge.accepted.push({ service, duplex });
        return `accepted:${service}`;
      },
      close() {
        bridge.closed++;
        if (bridgeControl.throwOnClose) throw new Error('bridge close failed');
      },
    };
    bridges.push(bridge);
    return bridge;
  };
  function spawn(overrides = {}) {
    const manager = createGoManager({
      directory: dir,
      identity: () => identity.current,
      version: '9.9.9-test',
      acceptGoSocket: gateway.acceptGoSocket,
      createNoise: noiseRef,
      createBridge,
      net: createLoopbackNet(() => netbox.peer),
      networkInterfaces: () => ifaces.current,
      now: clock.now,
      setTimeout: clock.setTimeout,
      clearTimeout: clock.clearTimeout,
      pairingMs: 300_000,
      handshakeTimeoutMs: 10_000,
      interfacePollMs: 2_000,
      maxConnections: 4,
      maxHandshakes: 4,
      ...overrides,
    });
    managers.push(manager);
    return manager;
  }
  t.after(async () => {
    for (const manager of managers) { try { await manager.close(); } catch { /* already closed */ } }
    fs.rmSync(dir, { recursive: true, force: true });
  });
  const env = {
    dir, file: path.join(dir, 'go-lan-v1.json'), sentinelPath, sentinel,
    clock, ifaces, identity, gateway, noiseRef, bridges, bridgeCalls, bridgeControl, spawn,
    netbox,
    manager: spawn(),
  };
  return env;
}

function hostKey(seed) { return Buffer.alloc(32, seed); }
function fingerprintOf(bytes) { return createHash('sha256').update(bytes).digest('hex').slice(0, 16); }
function pairQuery(link) { return new URL(link).searchParams; }

async function enableLan(env, manager, interfaceId = 'lan-wifi') {
  const result = await manager.control('enable', { interfaceId });
  assert.equal(result.listening, true, `enable failed: ${result.error ?? 'no error'}`);
  return result;
}

async function pairWith(env, manager) {
  const result = await manager.control('pair');
  assert.equal(typeof result.pairing?.link, 'string', `pair failed: ${result.error ?? 'no error'}`);
  return { result, secret: pairQuery(result.pairing.link).get('s'), link: result.pairing.link };
}

async function helloAt(env, port, key, hello) {
  const client = await connectClient(port);
  const reply = await client.hello(key, hello);
  return { client, reply, conn: env.gateway.state.connections.at(-1) };
}

async function connectReady(env, port, key, hello) {
  const { client, reply, conn } = await helloAt(env, port, key, hello);
  assert.equal(reply.type, 'reply');
  assert.equal(reply.body.error, undefined, `unexpected handshake error: ${reply.body.error}`);
  const gateReply = await client.ready();
  assert.deepEqual(gateReply, { type: 'gate', ok: true });
  return { client, reply, conn, gate: conn.gate };
}

// ── tests ───────────────────────────────────────────────────────────────────

test('first start exposes only private IPv4 interfaces and creates no state file', async t => {
  const env = createEnvironment(t);
  env.ifaces.current = {
    'Wi-Fi': [
      { address: '192.168.50.10', netmask: '255.255.255.0', family: 'IPv4', internal: false },
      { address: 'fe80::1', netmask: 'ffff:ffff:ffff:ffff::', family: 'IPv6', internal: false, scopeid: 2 },
    ],
    Ethernet: [
      { address: '10.0.0.20', netmask: '255.0.0.0', family: 'IPv4', internal: false },
      { address: '172.16.5.4', netmask: '255.240.0.0', family: 'IPv4', internal: false },
    ],
    'Public': [{ address: '8.8.8.8', netmask: '255.255.255.0', family: 'IPv4', internal: false }],
    'Loopback': [
      { address: '127.0.0.1', netmask: '255.0.0.0', family: 'IPv4', internal: true },
      { address: '127.0.0.2', netmask: '255.0.0.0', family: 'IPv4', internal: false },
    ],
    'Link-local': [{ address: '169.254.1.2', netmask: '255.255.0.0', family: 'IPv4', internal: false }],
    'CGNAT': [{ address: '100.64.0.2', netmask: '255.192.0.0', family: 'IPv4', internal: false }],
    'Odd-172': [{ address: '172.32.0.2', netmask: '255.255.0.0', family: 'IPv4', internal: false }],
    'Bad-mask': [{ address: '192.168.9.9', netmask: '255.0.255.0', family: 'IPv4', internal: false }],
  };

  const first = await env.manager.start();
  assert.equal(first.enabled, false);
  assert.equal(first.listening, false);
  assert.equal(first.address, undefined);
  assert.equal(first.port, undefined);
  assert.equal(first.error, undefined);
  assert.deepEqual(first.devices, []);
  assert.equal(first.pairing, undefined);
  assert.deepEqual(first.interfaces, [
    { id: 'Wi-Fi/192.168.50.10', label: 'Wi-Fi', address: '192.168.50.10' },
    { id: 'Ethernet/10.0.0.20', label: 'Ethernet', address: '10.0.0.20' },
    { id: 'Ethernet/172.16.5.4', label: 'Ethernet', address: '172.16.5.4' },
  ]);
  assert.equal(fs.existsSync(env.file), false, 'first start must not write a state file');
  assert.deepEqual(fs.readdirSync(env.dir), ['identity.json']);
  assert.equal(fs.readFileSync(env.sentinelPath, 'utf8'), env.sentinel);

  // Read-only/rejected controls on a clean manager must not create a file either.
  assert.equal((await env.manager.control('status')).listening, false);
  assert.equal((await env.manager.control('disable')).enabled, false);
  assert.equal((await env.manager.control('cancel')).pairing, undefined);
  const badEnable = await env.manager.control('enable', { interfaceId: 'Public/8.8.8.8' });
  assert.equal(badEnable.enabled, false);
  assert.equal(badEnable.listening, false);
  assert.equal(typeof badEnable.error, 'string');
  assert.equal(fs.existsSync(env.file), false);
  assert.equal(env.gateway.state.acceptCalls, 0);
});

test('only source addresses inside the selected interface subnet reach the handshake', async t => {
  const env = createEnvironment(t);
  const manager = env.manager;
  await manager.start();
  const enabled = await enableLan(env, manager);

  // The real listener is redirected to loopback by the test wrapper, but its
  // peer address is simulated. Loopback and other subnets must be dropped
  // before acceptGoSocket/admit ever see the socket.
  for (const peer of ['127.0.0.1', '::1', '192.168.51.11', '10.0.0.21', '172.16.5.4', 'not-an-ip']) {
    env.netbox.peer = peer;
    const { client, reply } = await helloAt(env, enabled.port, hostKey(60), { v: 1, kind: 'app', name: 'Stranger' });
    assert.equal(reply.type, 'closed', `peer ${peer} was not dropped`);
    await waitUntil(() => client.closed, `peer ${peer} socket closed`);
  }
  assert.equal(env.gateway.state.acceptCalls, 0, 'out-of-subnet peers never reach acceptGoSocket or consume an invitation');
  assert.deepEqual((await manager.control('status')).devices, []);

  env.netbox.peer = '::ffff:192.168.50.200';
  const { secret } = await pairWith(env, manager);
  const admitted = await helloAt(env, enabled.port, hostKey(61), { v: 1, kind: 'app', name: 'Same LAN', pair: secret });
  assert.equal(admitted.reply.type, 'reply');
  assert.equal(admitted.reply.body.error, undefined);
  assert.equal(env.gateway.state.acceptCalls, 1);
  admitted.client.close();
});

test('a wide interface mask never turns a public source address into a LAN peer', async t => {
  const env = createEnvironment(t);
  const manager = env.manager;
  // 192.168.50.10/8 would mathematically contain many public IPv4 ranges.
  env.ifaces.current.find(entry => entry.id === 'lan-wifi').netmask = '255.0.0.0';
  await manager.start();
  const enabled = await enableLan(env, manager);
  assert.equal(enabled.address, '192.168.50.10');
  for (const peer of ['192.0.2.1', '192.88.99.1', '192.169.1.1']) {
    env.netbox.peer = peer;
    const { client, reply } = await helloAt(env, enabled.port, hostKey(62), { v: 1, kind: 'app', name: 'Public peer' });
    assert.equal(reply.type, 'closed', `public peer ${peer} was not dropped`);
    await waitUntil(() => client.closed);
  }
  assert.equal(env.gateway.state.acceptCalls, 0);
  env.netbox.peer = '192.168.50.200';
  const { secret } = await pairWith(env, manager);
  const admitted = await helloAt(env, enabled.port, hostKey(62), { v: 1, kind: 'app', name: 'Private peer', pair: secret });
  assert.equal(admitted.reply.body.error, undefined);
  admitted.client.close();
});

test('enable, pair and ready: loopback listener, one-time invitation, token passed to bridge', async t => {
  const env = createEnvironment(t);
  const manager = env.manager;
  assert.equal((await manager.start()).listening, false);

  const enabled = await enableLan(env, manager);
  assert.equal(enabled.enabled, true);
  assert.equal(enabled.interfaceId, 'lan-wifi');
  assert.equal(enabled.address, '192.168.50.10');
  assert.ok(Number.isInteger(enabled.port) && enabled.port > 0);
  assert.deepEqual(enabled.devices, []);
  assert.equal(enabled.pairing, undefined);
  assert.equal(enabled.error, undefined);

  const { result: paired, secret, link } = await pairWith(env, manager);
  const url = new URL(link);
  assert.equal(url.protocol, 'dshgo:');
  assert.equal(url.hostname, 'pair');
  assert.equal(url.searchParams.get('v'), '1');
  assert.equal(url.searchParams.get('k'), env.identity.current.publicKey);
  assert.equal(url.searchParams.get('s'), secret);
  assert.match(url.searchParams.get('n'), /^LAN-\d{6} Test Desktop$/);
  assert.equal(url.searchParams.get('a'), `192.168.50.10:${enabled.port}`);
  assert.ok(secret.length >= 16);
  assert.equal(paired.pairing.expires, env.clock.now() + 300_000);
  assert.equal(paired.listening, true);

  const statusWithPairing = await manager.control('status');
  assert.deepEqual(statusWithPairing.pairing, { expires: paired.pairing.expires });
  assert.equal('link' in statusWithPairing.pairing, false);
  assert.equal(JSON.stringify(statusWithPairing).includes(secret), false);

  const phoneA = hostKey(7);
  const phoneB = hostKey(8);
  const first = await helloAt(env, enabled.port, phoneA, { v: 1, kind: 'app', name: 'Phone One', pair: secret });
  assert.equal(first.reply.type, 'reply');
  assert.equal(first.reply.body.v, 1);
  assert.equal(first.reply.body.error, undefined);
  assert.equal(first.reply.body.name, 'Test Desktop');
  assert.equal(first.reply.body.id, fingerprintOf(Buffer.alloc(32, 1)));
  assert.match(first.reply.body.id, /^[0-9a-f]{16}$/);
  assert.notEqual(first.reply.body.id, 'host-device-1', 'Go gateway id is the host key fingerprint, not the Remote UUID');
  assert.equal(first.reply.body.version, '9.9.9-test');
  assert.ok(typeof first.reply.body.token === 'string' && first.reply.body.token.length >= 32);
  assert.notEqual(first.reply.body.token, secret);
  assert.ok(first.reply.device?.id);
  assert.equal(first.conn.createNoise, env.noiseRef, 'createNoise must be passed through unchanged');

  const afterAdmit = await manager.control('status');
  assert.equal(afterAdmit.pairing, undefined, 'the invitation is consumed at admit');
  assert.deepEqual(afterAdmit.devices, [{ id: first.reply.device.id, name: 'Phone One', connected: false }]);

  // The same invitation cannot enroll a second phone.
  const second = await helloAt(env, enabled.port, phoneB, { v: 1, kind: 'app', name: 'Second Phone', pair: secret });
  assert.equal(second.reply.type, 'reply');
  assert.equal(second.reply.body.error, 'expired');
  assert.equal(second.reply.body.token, undefined);
  await waitUntil(() => second.client.closed, 'rejected socket closed');
  const afterReject = await manager.control('status');
  assert.deepEqual(afterReject.devices, [{ id: first.reply.device.id, name: 'Phone One', connected: false }]);

  // First encrypted data arrives: the bridge is created with our fresh token.
  const gateReply = await first.client.ready();
  assert.deepEqual(gateReply, { type: 'gate', ok: true });
  assert.equal(typeof first.conn.gate, 'function');
  assert.equal(env.bridgeCalls.length, 1);
  assert.equal(env.bridgeCalls[0].device.id, first.reply.device.id);
  assert.equal(env.bridgeCalls[0].device.name, 'Phone One');
  assert.equal(env.bridgeCalls[0].device.publicKey, phoneA.toString('base64url'));
  assert.equal(env.bridgeCalls[0].token, first.reply.body.token);
  assert.equal('token' in env.bridgeCalls[0].device, false, 'the token stays a bridge argument, not device metadata');

  const connected = await manager.control('status');
  assert.deepEqual(connected.devices, [{ id: first.reply.device.id, name: 'Phone One', connected: true }]);
  const bridge = env.bridges[0];
  const duplex = { destroyed: false, destroy() { this.destroyed = true; } };
  assert.equal(first.conn.gate('dsh', duplex), 'accepted:dsh');
  assert.equal(bridge.accepted.length, 1);
  assert.equal(bridge.accepted[0].service, 'dsh');
  assert.equal(bridge.accepted[0].duplex, duplex);
  // This manager is for the phone app only: agents/dsh are allowed, hive/p2p/anything else is refused.
  for (const service of ['hive', 'p2p', 'DSH', '', undefined, null]) {
    const refusedDuplex = { destroyed: false, destroy() { this.destroyed = true; } };
    assert.equal(first.conn.gate(service, refusedDuplex), null, `service ${String(service)} must be refused`);
    assert.equal(refusedDuplex.destroyed, true, `refused ${String(service)} duplex must be destroyed`);
  }
  assert.equal(bridge.accepted.length, 1, 'refused services never reach the bridge');
  const agentsDuplex = { destroyed: false, destroy() { this.destroyed = true; } };
  assert.equal(first.conn.gate('agents', agentsDuplex), 'accepted:agents');
  assert.equal(agentsDuplex.destroyed, false);
  assert.equal(bridge.accepted.length, 2);
  assert.equal(bridge.accepted[1].service, 'agents');

  // Persistence is private, atomic (no temp leftovers), and holds no secrets.
  const fileText = fs.readFileSync(env.file, 'utf8');
  assert.equal(fileText.includes(secret), false);
  assert.equal(fileText.includes(first.reply.body.token), false);
  assert.equal(fileText.includes(phoneA.toString('base64url')), true);
  assert.equal(fileText.includes('privateKey'), false);
  const disk = JSON.parse(fileText);
  assert.equal(disk.v, 1);
  assert.equal(disk.enabled, true);
  assert.equal(disk.devices.length, 1);
  assert.equal(disk.devices[0].id, first.reply.device.id);
  if (process.platform !== 'win32') assert.equal(fs.statSync(env.file).mode & 0o777, 0o600);
  assert.deepEqual(fs.readdirSync(env.dir).sort(), ['go-lan-v1.json', 'identity.json']);
  assert.equal(fs.readFileSync(env.sentinelPath, 'utf8'), env.sentinel);

  // Socket close releases the bridge and makes the gate useless.
  first.client.close();
  await waitUntil(() => bridge.closed === 1, 'bridge closed after socket close');
  assert.equal(bridge.closed, 1);
  const staleDuplex = { destroyed: false, destroy() { this.destroyed = true; } };
  assert.equal(first.conn.gate('dsh', staleDuplex), null);
  assert.equal(staleDuplex.destroyed, true);
  const disconnected = await manager.control('status');
  assert.deepEqual(disconnected.devices, [{ id: first.reply.device.id, name: 'Phone One', connected: false }]);
  await waitUntil(() => env.bridgeCalls.length === 1 && env.bridges.length === 1);
});

test('the first visible LAN number identifies each preview, never the paired computer or its secret', async t => {
  const env = createEnvironment(t);
  const manager = env.manager;
  const { port } = await enableLan(env, manager);
  env.identity.current.name = '电脑 + A & B';
  const first = await pairWith(env, manager);
  const latest = await pairWith(env, manager);
  const label = pairQuery(latest.link).get('n');
  assert.match(label, /^LAN-\d{6} 电脑 \+ A & B$/);
  assert.notEqual(label, pairQuery(first.link).get('n'));
  assert.ok(latest.link.startsWith('dshgo://pair?v=1&n=' + label.slice(0, 10)));
  assert.equal(Buffer.from(latest.secret, 'base64url').length, 16);
  const hello = { v: 1, platform: 'ohos', name: 'phone' };
  const bad = await helloAt(env, port, hostKey(47), { ...hello, pair: label.slice(0, 10) });
  assert.equal(bad.reply.body.error, 'expired');
  const ok = await connectReady(env, port, hostKey(47), { ...hello, pair: latest.secret });
  assert.equal(ok.reply.body.name, env.identity.current.name);
  assert.equal((await manager.control('status')).pairing, undefined);
});

test('expired wire errors have distinct local categories without disclosing any invitation or phone data', async t => {
  const env = createEnvironment(t);
  const events = [];
  const manager = env.spawn({ onPairFailure(...args) { events.push(args); throw new Error('log offline'); } });
  const { port } = await enableLan(env, manager);
  const invite = await pairWith(env, manager);
  const attempt = async pair => {
    const { reply } = await helloAt(env, port, hostKey(30), { v:1, name:'private phone name', pair });
    assert.deepEqual(reply.body, {v:1, error:'expired'});
  };
  const different = Buffer.from(invite.secret, 'base64url');
  different[0] ^= 1;
  await attempt(different.toString('base64url'));
  await attempt(different.toString('base64url'));
  await attempt('truncated');
  assert.equal((await manager.control('status')).pairing.expires, invite.result.pairing.expires);
  env.clock.advance(300_000);
  await attempt(invite.secret);
  assert.deepEqual(events, [['INVITE_MISMATCH'], ['INVITE_FORMAT'], ['NO_ACTIVE_INVITE']]);
  assert.deepEqual((await manager.control('status')).devices, []);
  const fresh = await pairWith(env, manager);
  await connectReady(env, port, hostKey(30), { v:1, pair:fresh.secret });
  assert.equal(events.length, 3);
});

test('invitations expire on time, can be cancelled or replaced, and wrong guesses do not consume them', async t => {
  const env = createEnvironment(t);
  const manager = env.manager;
  await manager.start();
  const enabled = await enableLan(env, manager);
  const phone = hostKey(11);

  const { result: first, secret: secretOne, link: linkOne } = await pairWith(env, manager);
  const wrong = await helloAt(env, enabled.port, phone, { v: 1, kind: 'app', name: 'Phone', pair: 'not-the-secret' });
  assert.equal(wrong.reply.body.error, 'expired');
  await waitUntil(() => wrong.client.closed);
  const still = await manager.control('status');
  assert.deepEqual(still.pairing, { expires: first.pairing.expires });

  env.clock.advance(300_000);
  const expired = await manager.control('status');
  assert.equal(expired.pairing, undefined);
  assert.equal(expired.listening, true, 'invitation expiry does not switch the listener off');
  const late = await helloAt(env, enabled.port, phone, { v: 1, kind: 'app', name: 'Phone', pair: secretOne });
  assert.equal(late.reply.body.error, 'expired');
  await waitUntil(() => late.client.closed);

  const { result: second, secret: secretTwo } = await pairWith(env, manager);
  assert.ok(second.pairing.expires > first.pairing.expires);
  const cancelled = await manager.control('cancel');
  assert.equal(cancelled.pairing, undefined);
  assert.equal(cancelled.listening, true);
  const afterCancel = await helloAt(env, enabled.port, phone, { v: 1, kind: 'app', name: 'Phone', pair: secretTwo });
  assert.equal(afterCancel.reply.body.error, 'expired');
  await waitUntil(() => afterCancel.client.closed);

  const { secret: secretThree } = await pairWith(env, manager);
  const { result: fourth, secret: secretFour, link: linkFour } = await pairWith(env, manager);
  assert.notEqual(linkFour, linkOne);
  assert.notEqual(secretFour, secretThree);
  const old = await helloAt(env, enabled.port, phone, { v: 1, kind: 'app', name: 'Phone', pair: secretThree });
  assert.equal(old.reply.body.error, 'expired');
  await waitUntil(() => old.client.closed);
  const unmoved = await manager.control('status');
  assert.deepEqual(unmoved.pairing, { expires: fourth.pairing.expires });
  assert.equal(unmoved.devices.length, 0, 'a stale invitation attempt must not add a device');

  const good = await helloAt(env, enabled.port, phone, { v: 1, kind: 'app', name: 'Phone', pair: secretFour });
  assert.equal(good.reply.body.error, undefined);
  await good.client.ready();
  assert.equal(env.bridges.length, 1);
  const closing = manager.close();
  // Cleanup starts before the returned promise settles, so a caller that does
  // not await close() still releases the bridge and listener immediately.
  assert.equal(env.bridges[0].closed, 1);
  assert.equal(env.gateway.state.connections.at(-1).socket.destroyed, true);
  await closing;
  // After close the pending objects are inert.
  const closed = await manager.control('status');
  assert.equal(closed.enabled, false);
  assert.equal(closed.listening, false);
  assert.equal(closed.error, 'closed');
  assert.equal(closed.pairing, undefined);
  const closedPair = await manager.control('pair');
  assert.equal(closedPair.pairing, undefined);
  assert.equal(closedPair.error, 'closed');
});

test('only app handshakes with a valid key and matching secret are admitted', async t => {
  const env = createEnvironment(t);
  const manager = env.manager;
  await manager.start();
  const enabled = await enableLan(env, manager);
  const { secret, result: paired } = await pairWith(env, manager);
  const phone = hostKey(21);
  const expectedExpiry = paired.pairing.expires;

  const cases = [
    [{ v: 1, kind: 'computer', name: 'PC', pair: secret }, 'unknown'],
    [{ v: 1, kind: 'hive', name: 'Hive', pair: secret }, 'unknown'],
    [{ v: 2, kind: 'app', name: 'Phone', pair: secret }, 'version'],
    [{ v: 1, kind: 'app', name: 'Phone' }, 'unknown'],
    [{ v: 1, kind: 'app', name: 'Phone', pair: 'wrong' }, 'expired'],
  ];
  for (const [hello, error] of cases) {
    const { client, reply } = await helloAt(env, enabled.port, phone, hello);
    assert.equal(reply.type, 'reply');
    assert.equal(reply.body.error, error, `hello ${JSON.stringify(hello)}`);
    assert.equal(reply.body.token, undefined);
    assert.equal(reply.device, null);
    await waitUntil(() => client.closed, 'rejected socket closed');
    const status = await manager.control('status');
    assert.deepEqual(status.pairing, { expires: expectedExpiry }, 'rejections must not consume the invite');
    assert.equal(status.devices.length, 0);
  }

  // Malformed raw public keys never reach the device table.
  for (const key of [Buffer.alloc(0), Buffer.alloc(31, 3), Buffer.alloc(33, 3)]) {
    const { client, reply } = await helloAt(env, enabled.port, key, { v: 1, kind: 'app', name: 'Phone', pair: secret });
    assert.equal(reply.body.error, 'unknown');
    await waitUntil(() => client.closed);
  }
  assert.deepEqual((await manager.control('status')).pairing, { expires: expectedExpiry });

  const good = await helloAt(env, enabled.port, phone, { v: 1, kind: 'app', name: '\u0000Evil\nPhone\u0007', pair: secret });
  assert.equal(good.reply.body.error, undefined);
  const status = await manager.control('status');
  assert.equal(status.devices.length, 1);
  assert.equal(status.devices[0].name, 'Evil Phone');
  assert.equal(status.devices[0].publicKey, undefined, 'status exposes no key material');
  good.client.close();
});

test('legacy phone hello without kind is admitted as an app', async t => {
  const env = createEnvironment(t);
  const manager = env.manager;
  await manager.start();
  const enabled = await enableLan(env, manager);
  const { secret } = await pairWith(env, manager);
  const phone = hostKey(22);
  // Mirrors the original Dart Session hello: v, name, platform and pair, no kind.
  const legacy = await helloAt(env, enabled.port, phone, {
    v: 1, name: 'Harmony Phone', platform: 'ohos', pair: secret,
  });
  assert.equal(legacy.reply.body.error, undefined);
  assert.equal(legacy.reply.body.v, 1);
  assert.equal(legacy.reply.device.name, 'Harmony Phone');
  assert.equal((await manager.control('status')).pairing, undefined, 'legacy hello consumes its invitation');
  await legacy.client.ready();
  assert.equal(legacy.conn.gate('dsh', { destroyed: false, destroy() { this.destroyed = true; } }), 'accepted:dsh');
  const status = await manager.control('status');
  assert.deepEqual(status.devices, [{ id: legacy.reply.device.id, name: 'Harmony Phone', connected: true }]);
});

test('close during a pending bind still settles and releases the queue', async t => {
  const env = createEnvironment(t);
  const baseNet = createLoopbackNet(() => env.netbox.peer);
  let manager;
  let closingDuringBind = null;
  let triggered = false;
  const net = {
    createServer(listener) {
      const server = baseNet.createServer(listener);
      const realListen = server.listen.bind(server);
      server.listen = (options, callback) => {
        const returned = realListen(options, callback);
        if (!triggered) {
          triggered = true;
          // Same tick as listen(), before Node emits 'listening'.
          closingDuringBind = manager.close();
        }
        return returned;
      };
      return server;
    },
  };
  manager = env.spawn({ net });
  const enablePromise = manager.control('enable', { interfaceId: 'lan-wifi' });
  const enabledResult = await within(enablePromise, 2000, 'close during bind hung');
  assert.equal(triggered, true);
  assert.equal(enabledResult.enabled, false);
  assert.equal(enabledResult.listening, false);
  assert.equal(enabledResult.error, 'closed');
  await within(closingDuringBind, 2000, 'close promise hung');
  const status = await manager.control('status');
  assert.equal(status.error, 'closed');
});

test('a paired device reconnects by key without an invitation; tokens are fresh and display names are not re-trusted', async t => {
  const env = createEnvironment(t);
  const manager = env.manager;
  await manager.start();
  const enabled = await enableLan(env, manager);
  const phone = hostKey(31);
  const { secret } = await pairWith(env, manager);
  const first = await connectReady(env, enabled.port, phone, { v: 1, kind: 'app', name: 'Phone A', pair: secret });
  const firstToken = first.reply.body.token;
  const firstBridge = env.bridges[0];
  const firstGate = first.gate;
  assert.equal(firstBridge.closed, 0);
  first.client.close();
  await waitUntil(() => firstBridge.closed === 1, 'first bridge closed on socket close');
  assert.equal((await manager.control('status')).devices[0].connected, false);
  const stale = { destroyed: false, destroy() { this.destroyed = true; } };
  assert.equal(firstGate('dsh', stale), null);
  assert.equal(stale.destroyed, true);

  const again = await connectReady(env, enabled.port, phone, { v: 1, kind: 'app', name: 'Spoofed Rename' });
  assert.notEqual(again.reply.body.token, firstToken);
  assert.equal(env.gateway.state.connections.at(-1).admission.device.name, 'Phone A');
  const status = await manager.control('status');
  assert.equal(status.devices.length, 1);
  assert.equal(status.devices[0].name, 'Phone A');
  assert.equal(status.devices[0].connected, true);
  assert.equal(env.bridges.length, 2);
  const secondBridge = env.bridges[1];
  const duplex = { destroy() {} };
  assert.equal(again.gate('dsh', duplex), 'accepted:dsh');

  await manager.close();
  assert.equal(secondBridge.closed, 1);
  await waitUntil(() => again.client.closed, 'client socket closed by manager.close');
  const afterClose = { destroyed: false, destroy() { this.destroyed = true; } };
  assert.equal(again.gate('dsh', afterClose), null);
  assert.equal(afterClose.destroyed, true);
});

test('reusing an invitation is refused even for a paired phone; ordinary reconnects still work', async t => {
  const env = createEnvironment(t);
  const { manager } = env;
  const { port } = await enableLan(env, manager);
  const phone = hostKey(38);
  const { secret } = await pairWith(env, manager);
  const live = await connectReady(env, port, phone, { v: 1, pair: secret });
  const repeat = await helloAt(env, port, phone, { v: 1, pair: secret });
  assert.equal(repeat.reply.body.error, 'expired');
  assert.equal(live.client.closed, false);
  const fresh = await pairWith(env, manager);
  const reconnected = await connectReady(env, port, phone, { v: 1 });
  assert.equal((await manager.control('status')).pairing.expires, fresh.result.pairing.expires);
  await connectReady(env, port, phone, { v: 1, pair: fresh.secret });
  assert.equal((await manager.control('status')).pairing, undefined);
  await waitUntil(() => reconnected.client.closed);
});

test('shutdown waits for the disconnected Host peer to release its subscriptions', async t => {
  const env = createEnvironment(t);
  const { manager } = env;
  const { port } = await enableLan(env, manager);
  const { secret } = await pairWith(env, manager);
  await connectReady(env, port, hostKey(39), { v: 1, pair: secret });
  let released = false;
  env.bridges[0].close = async () => { await realDelay(30); released = true; };
  await manager.close();
  assert.equal(released, true);
});

test('a new authenticated connection replaces the old one; failed replacement keeps the old bridge', async t => {
  const env = createEnvironment(t);
  const manager = env.manager;
  await manager.start();
  const enabled = await enableLan(env, manager);
  const phone = hostKey(41);
  const { secret } = await pairWith(env, manager);
  const first = await connectReady(env, enabled.port, phone, { v: 1, kind: 'app', name: 'Phone', pair: secret });
  const bridgeOne = env.bridges[0];
  const gateOne = first.gate;

  const second = await connectReady(env, enabled.port, phone, { v: 1, kind: 'app', name: 'Phone' });
  assert.notEqual(second.reply.body.token, first.reply.body.token);
  assert.equal(bridgeOne.closed, 1, 'old bridge is closed by replacement');
  await waitUntil(() => first.client.closed, 'old socket destroyed by replacement');
  assert.equal(second.conn.closed, false);
  assert.equal(env.bridges.length, 2);
  const bridgeTwo = env.bridges[1];
  assert.equal(bridgeTwo.closed, 0);
  const staleDuplex = { destroyed: false, destroy() { this.destroyed = true; } };
  assert.equal(gateOne('dsh', staleDuplex), null);
  assert.equal(staleDuplex.destroyed, true);
  const freshDuplex = { destroy() {} };
  assert.equal(second.gate('dsh', freshDuplex), 'accepted:dsh');
  const status = await manager.control('status');
  assert.equal(status.devices.length, 1);
  assert.equal(status.devices[0].connected, true);

  // A replacement whose bridge cannot be created must not tear down the healthy one.
  env.bridgeControl.throwOnCreate = true;
  const third = await helloAt(env, enabled.port, phone, { v: 1, kind: 'app', name: 'Phone' });
  assert.equal(third.reply.body.error, undefined);
  const denied = await third.client.ready();
  assert.equal(denied.ok ?? false, false);
  await waitUntil(() => third.client.closed, 'failed replacement socket closed');
  assert.equal(bridgeTwo.closed, 0);
  assert.equal((await manager.control('status')).devices[0].connected, true);
  const stillFresh = { destroy() {} };
  assert.equal(second.gate('dsh', stillFresh), 'accepted:dsh');
  assert.equal(third.conn.gate, null);

  // The old socket's later close must never release the replacement bridge.
  env.bridgeControl.throwOnCreate = false;
  second.client.close();
  await waitUntil(() => bridgeTwo.closed === 1, 'replacement bridge closes with its own socket');
  assert.equal(bridgeTwo.closed, 1);
  assert.equal((await manager.control('status')).devices[0].connected, false);
});

test('revoking cuts only that device; disabling keeps authorizations so the device can reconnect later', async t => {
  const env = createEnvironment(t);
  const manager = env.manager;
  await manager.start();
  const enabled = await enableLan(env, manager);
  const phoneA = hostKey(51);
  const phoneB = hostKey(52);

  const inviteA = await pairWith(env, manager);
  const a = await connectReady(env, enabled.port, phoneA, { v: 1, kind: 'app', name: 'Phone A', pair: inviteA.secret });
  const idA = a.reply.device.id;
  const bridgeA = env.bridges[0];
  const inviteB = await pairWith(env, manager);
  const b = await connectReady(env, enabled.port, phoneB, { v: 1, kind: 'app', name: 'Phone B', pair: inviteB.secret });
  const idB = b.reply.device.id;
  const bridgeB = env.bridges[1];
  assert.equal(env.bridges.length, 2);
  let status = await manager.control('status');
  assert.deepEqual(status.devices, [
    { id: idA, name: 'Phone A', connected: true },
    { id: idB, name: 'Phone B', connected: true },
  ]);

  // Revoke A only.
  const revoked = await manager.control('revoke', { id: idA });
  assert.deepEqual(revoked.devices, [{ id: idB, name: 'Phone B', connected: true }]);
  assert.equal(bridgeA.closed, 1);
  assert.equal(bridgeB.closed, 0);
  await waitUntil(() => a.client.closed, 'revoked socket closed');
  const staleA = { destroyed: false, destroy() { this.destroyed = true; } };
  assert.equal(a.gate('dsh', staleA), null);
  assert.equal(staleA.destroyed, true);
  assert.equal(b.gate('dsh', { destroy() {} }), 'accepted:dsh');
  assert.equal(fs.readFileSync(env.file, 'utf8').includes(phoneA.toString('base64url')), false);
  const unknownRevoke = await manager.control('revoke', { id: 'no-such-device' });
  assert.equal(typeof unknownRevoke.error, 'string');

  // A revoked key is no longer a known device.
  const retryA = await helloAt(env, enabled.port, phoneA, { v: 1, kind: 'app', name: 'Phone A' });
  assert.equal(retryA.reply.body.error, 'unknown');
  await waitUntil(() => retryA.client.closed);

  // Disable: listener and live bridges stop, authorization metadata remains.
  const disabled = await manager.control('disable');
  assert.equal(disabled.enabled, false);
  assert.equal(disabled.listening, false);
  assert.equal(disabled.address, undefined);
  assert.equal(disabled.port, undefined);
  assert.deepEqual(disabled.devices, [{ id: idB, name: 'Phone B', connected: false }]);
  assert.equal(bridgeB.closed, 1);
  await waitUntil(() => b.client.closed, 'disabled socket closed');
  assert.equal(b.gate('dsh', { destroy() {} }), null);
  await assert.rejects(connectClient(enabled.port), 'disabled listener refuses connections');
  const pairWhileOff = await manager.control('pair');
  assert.equal(pairWhileOff.pairing, undefined);
  assert.equal(pairWhileOff.error, 'not-listening');
  let disk = JSON.parse(fs.readFileSync(env.file, 'utf8'));
  assert.equal(disk.enabled, false);
  assert.deepEqual(disk.devices.map(device => device.id), [idB]);

  // Enable again: B is still authorized and reconnects without a new invitation.
  const reenabled = await enableLan(env, manager);
  assert.deepEqual(reenabled.devices, [{ id: idB, name: 'Phone B', connected: false }]);
  const b2 = await connectReady(env, enabled.port, phoneB, { v: 1, kind: 'app', name: 'Phone B' });
  assert.equal(b2.reply.body.error, undefined);
  const bridgeB2 = env.bridges[2];
  status = await manager.control('status');
  assert.deepEqual(status.devices, [{ id: idB, name: 'Phone B', connected: true }]);

  // Revoke while connected and then make sure nothing is left.
  const revokedB = await manager.control('revoke', { id: idB });
  assert.deepEqual(revokedB.devices, []);
  assert.equal(bridgeB2.closed, 1);
  await waitUntil(() => b2.client.closed, 'revoked B socket closed');
  disk = JSON.parse(fs.readFileSync(env.file, 'utf8'));
  assert.deepEqual(disk.devices, []);
  assert.equal(disk.enabled, true);
  assert.equal(disk.listening, undefined);
});

test('handshake timeout frees a pending slot and connection capacity rejects without burning an invitation', async t => {
  const env = createEnvironment(t);
  const manager = env.spawn({ maxConnections: 1, maxHandshakes: 1 });
  await manager.start();
  const enabled = await enableLan(env, manager);
  const callBase = env.gateway.state.acceptCalls;

  const silent = await connectClient(enabled.port);
  await waitUntil(() => env.gateway.state.acceptCalls === callBase + 1, 'first socket handed to gateway');
  const overflow = await connectClient(enabled.port);
  await waitUntil(() => overflow.closed, 'second handshake refused at cap');
  assert.equal(env.gateway.state.acceptCalls, callBase + 1, 'over-cap socket must not reach acceptGoSocket');

  env.clock.advance(10_000);
  await waitUntil(() => silent.closed, 'silent handshake timed out');
  await waitUntil(async () => (await manager.control('status')).listening, 'listener remains healthy');

  const phoneA = hostKey(61);
  const phoneB = hostKey(62);
  const inviteA = await pairWith(env, manager);
  const a = await connectReady(env, enabled.port, phoneA, { v: 1, kind: 'app', name: 'Phone A', pair: inviteA.secret });
  const bridgeA = env.bridges[0];

  const inviteB = await pairWith(env, manager);
  const b = await helloAt(env, enabled.port, phoneB, { v: 1, kind: 'app', name: 'Phone B', pair: inviteB.secret });
  assert.equal(b.reply.body.error, 'busy');
  assert.equal(b.reply.device, null);
  await waitUntil(() => b.client.closed, 'over-capacity handshake closed');
  let status = await manager.control('status');
  assert.deepEqual(status.devices, [{ id: a.reply.device.id, name: 'Phone A', connected: true }]);
  assert.deepEqual(status.pairing, { expires: inviteB.result.pairing.expires }, 'capacity rejection must not consume the invite');

  a.client.close();
  await waitUntil(() => bridgeA.closed === 1, 'A released its connection slot');
  await waitUntil(async () => (await manager.control('status')).devices[0].connected === false, 'status reflects slot release');

  const b2 = await connectReady(env, enabled.port, phoneB, { v: 1, kind: 'app', name: 'Phone B', pair: inviteB.secret });
  status = await manager.control('status');
  assert.deepEqual(status.devices, [
    { id: a.reply.device.id, name: 'Phone A', connected: false },
    { id: b2.reply.device.id, name: 'Phone B', connected: true },
  ]);
  assert.equal(env.bridges.length, 2);
  assert.equal(b2.gate('dsh', { destroy() {} }), 'accepted:dsh');
});

test('losing the bound address stops the listener and live connections; only the exact interface snapshot auto-recovers', async t => {
  const env = createEnvironment(t);
  const manager = env.manager;
  await manager.start();
  const enabled = await enableLan(env, manager);
  const port = enabled.port;
  const phone = hostKey(71);
  const { secret } = await pairWith(env, manager);
  const connected = await connectReady(env, enabled.port, phone, { v: 1, kind: 'app', name: 'Phone', pair: secret });
  const bridge = env.bridges[0];
  const gate = connected.gate;
  const pendingInvite = await pairWith(env, manager);

  // Polling notices the vanished address without any control call.
  env.ifaces.current = [];
  env.clock.advance(2_000);
  await waitUntil(() => bridge.closed === 1, 'poll stopped listener and closed connection');
  await waitUntil(() => connected.client.closed, 'socket closed after interface loss');
  const lost = await manager.control('status');
  assert.equal(lost.enabled, true, 'switch stays on while the address is unavailable');
  assert.equal(lost.listening, false);
  assert.equal(lost.error, 'interface-unavailable');
  assert.equal(lost.address, undefined);
  assert.equal(lost.port, undefined);
  assert.equal(lost.pairing, undefined);
  assert.deepEqual(lost.devices, [{ id: connected.reply.device.id, name: 'Phone', connected: false }]);
  assert.equal(gate('dsh', { destroy() {} }), null);
  await assert.rejects(connectClient(port), 'stopped listener refuses connections');
  assert.equal(JSON.stringify(JSON.parse(fs.readFileSync(env.file, 'utf8'))).includes(pendingInvite.secret), false);

  // Restore the exact original interface entry; the poller rebinds by itself.
  env.ifaces.current = structuredClone(DEFAULT_INTERFACES);
  env.clock.advance(2_000);
  await waitUntil(async () => {
    try { const probe = await connectClient(port); probe.close(); return true; } catch { return false; }
  }, 'poller rebound original address and port');
  const back = await manager.control('status');
  assert.equal(back.listening, true);
  assert.equal(back.error, undefined);
  assert.equal(back.enabled, true);
  assert.equal(back.address, '192.168.50.10');
  assert.equal(back.port, port);
  assert.equal(back.pairing, undefined);
  assert.deepEqual(back.devices, [{ id: connected.reply.device.id, name: 'Phone', connected: false }]);

  const reconnected = await connectReady(env, port, phone, { v: 1, kind: 'app', name: 'Phone' });
  const bridge2 = env.bridges[1];
  assert.equal(bridge2.closed, 0);

  // Same interface id, different address: stop and never silently bind the new address.
  env.ifaces.current = [{ ...DEFAULT_INTERFACES[0], address: '192.168.50.99' }, structuredClone(DEFAULT_INTERFACES[1])];
  const changed = await manager.control('status');
  assert.equal(changed.enabled, true);
  assert.equal(changed.listening, false);
  assert.equal(changed.error, 'interface-changed');
  assert.equal(changed.address, undefined);
  assert.equal(bridge2.closed, 1);
  await waitUntil(() => reconnected.client.closed, 'changed address closed old connection');
  const changedAgain = await manager.control('status');
  assert.equal(changedAgain.listening, false, 'implicit recovery must not accept the new address');
  assert.equal(changedAgain.error, 'interface-changed');
  await assert.rejects(connectClient(port), 'old port is closed after address change');

  // Explicit user choice may bind the new address.
  const explicit = await manager.control('enable', { interfaceId: 'lan-wifi' });
  assert.equal(explicit.listening, true, `explicit enable failed: ${explicit.error ?? 'no error'}`);
  assert.equal(explicit.address, '192.168.50.99');
  assert.equal(explicit.error, undefined);

  // Moving the same address to a different interface id is also treated as unavailable.
  const movedPort = explicit.port;
  env.ifaces.current = [{ ...DEFAULT_INTERFACES[0], id: 'lan-moved', name: 'Moved' }];
  const moved = await manager.control('status');
  assert.equal(moved.listening, false);
  assert.equal(moved.error, 'interface-unavailable');
  await assert.rejects(connectClient(movedPort));
});

test('changing host identity invalidates all authorizations and closes everything; switching back does not resurrect them', async t => {
  const env = createEnvironment(t);
  const manager = env.manager;
  await manager.start();
  const enabled = await enableLan(env, manager);
  const phone = hostKey(81);
  const { secret } = await pairWith(env, manager);
  const connected = await connectReady(env, enabled.port, phone, { v: 1, kind: 'app', name: 'Phone', pair: secret });
  const bridge = env.bridges[0];
  const oldId = connected.reply.device.id;
  const pending = await pairWith(env, manager);
  const before = JSON.parse(fs.readFileSync(env.file, 'utf8')).identity;
  assert.equal(typeof before, 'string');

  const original = structuredClone(env.identity.current);
  env.identity.current = { publicKey: hostKey(82).toString('base64url'), name: 'Other Desktop', deviceId: 'host-device-2' };
  const afterChange = await manager.control('status');
  assert.equal(afterChange.enabled, false);
  assert.equal(afterChange.listening, false);
  assert.equal(afterChange.address, undefined);
  assert.equal(afterChange.port, undefined);
  assert.equal(afterChange.pairing, undefined);
  assert.deepEqual(afterChange.devices, []);
  assert.equal(bridge.closed, 1);
  await waitUntil(() => connected.client.closed, 'identity change closed old socket');
  const stale = { destroyed: false, destroy() { this.destroyed = true; } };
  assert.equal(connected.gate('dsh', stale), null);
  assert.equal(stale.destroyed, true);
  await assert.rejects(connectClient(enabled.port), 'identity change stops listener');

  const disk = JSON.parse(fs.readFileSync(env.file, 'utf8'));
  assert.equal(disk.enabled, false);
  assert.deepEqual(disk.devices, []);
  assert.notEqual(disk.identity, before);
  const text = fs.readFileSync(env.file, 'utf8');
  assert.equal(text.includes(phone.toString('base64url')), false);
  assert.equal(text.includes(pending.secret), false);

  // The old device is unknown under the new identity.
  const reenabled = await enableLan(env, manager);
  assert.notEqual(reenabled.port, enabled.port, 'an invalidated identity forgets the previous port');
  const oldKeyTry = await helloAt(env, reenabled.port, phone, { v: 1, kind: 'app', name: 'Phone' });
  assert.equal(oldKeyTry.reply.body.error, 'unknown');
  await waitUntil(() => oldKeyTry.client.closed);
  const freshInvite = await pairWith(env, manager);
  const fresh = await connectReady(env, reenabled.port, phone, { v: 1, kind: 'app', name: 'Phone', pair: freshInvite.secret });
  assert.equal(fresh.reply.device.id, oldId, 'device id is the phone key fingerprint, but its authorization was re-created');
  assert.equal(env.bridges.length, 2);

  // Switching back to the original identity must invalidate the newer authorization too.
  env.identity.current = original;
  const back = await manager.control('status');
  assert.equal(back.enabled, false);
  assert.equal(back.listening, false);
  assert.deepEqual(back.devices, []);
  assert.equal(env.bridges[1].closed, 1);
  await waitUntil(() => fresh.client.closed);
  assert.deepEqual(JSON.parse(fs.readFileSync(env.file, 'utf8')).devices, []);

  // A display-name change alone is not a host identity change.
  const reenabledAgain = await enableLan(env, manager);
  const inviteAgain = await pairWith(env, manager);
  const again = await connectReady(env, reenabledAgain.port, phone, { v: 1, kind: 'app', name: 'Phone', pair: inviteAgain.secret });
  env.identity.current = { ...original, name: 'Renamed Desktop' };
  const renamed = await manager.control('status');
  assert.equal(renamed.enabled, true);
  assert.equal(renamed.listening, true);
  assert.deepEqual(renamed.devices, [{ id: again.reply.device.id, name: 'Phone', connected: true }]);
  assert.equal(env.bridges.length, 3, 'name change did not restart the listener or replace the bridge');
  again.client.close();
});

test('restart restores enabled listener, port and device authorization without persisting tokens or invitations', async t => {
  const env = createEnvironment(t);
  const first = env.manager;
  await first.start();
  const enabled = await enableLan(env, first);
  const port = enabled.port;
  const phone = hostKey(91);
  const { secret } = await pairWith(env, first);
  const a = await connectReady(env, enabled.port, phone, { v: 1, kind: 'app', name: 'Phone One', pair: secret });
  const bridgeOne = env.bridges[0];
  const tokenOne = a.reply.body.token;
  await first.close();
  assert.equal(bridgeOne.closed, 1);
  await waitUntil(() => a.client.closed);
  const onDisk = fs.readFileSync(env.file, 'utf8');
  assert.equal(onDisk.includes(secret), false);
  assert.equal(onDisk.includes(tokenOne), false);

  // Even when the caller configures port 0 as the initial preference, a restart
  // must restore the actual port that was persisted.
  const second = env.spawn({ port: 0 });
  const restored = await second.start();
  assert.equal(restored.enabled, true);
  assert.equal(restored.listening, true);
  assert.equal(restored.address, '192.168.50.10');
  assert.equal(restored.port, port);
  assert.equal(restored.error, undefined);
  assert.equal(restored.pairing, undefined);
  assert.deepEqual(restored.devices, [{ id: a.reply.device.id, name: 'Phone One', connected: false }]);

  const b = await connectReady(env, port, phone, { v: 1, kind: 'app', name: 'Phone One' });
  assert.equal(b.reply.body.error, undefined);
  assert.notEqual(b.reply.body.token, tokenOne);
  assert.equal(b.reply.device.id, a.reply.device.id);
  const bridgeTwo = env.bridges[1];
  assert.equal(bridgeTwo.closed, 0);
  assert.equal((await second.control('status')).devices[0].connected, true);
  assert.equal(b.gate('dsh', { destroy() {} }), 'accepted:dsh');

  await second.close();
  assert.equal(bridgeTwo.closed, 1);
  await waitUntil(() => b.client.closed);
  assert.equal(fs.existsSync(env.sentinelPath), true);
  assert.equal(fs.readFileSync(env.sentinelPath, 'utf8'), env.sentinel);
});

test('a stored device id with a different full public key is refused instead of enrolling as new', async t => {
  const env = createEnvironment(t);
  const first = env.manager;
  await first.start();
  await enableLan(env, first);
  await first.close();

  // Simulate a fingerprint collision: an authorization claims the id of the
  // reserved phone key but stores a different complete public key.
  const reservedKey = hostKey(71);
  const otherKey = hostKey(72);
  const reservedId = fingerprintOf(reservedKey);
  const disk = JSON.parse(fs.readFileSync(env.file, 'utf8'));
  disk.devices.push({ id: reservedId, publicKey: otherKey.toString('base64url'), name: 'Collision record', pairedAt: env.clock.now() });
  fs.writeFileSync(env.file, JSON.stringify(disk));

  const second = env.spawn();
  const restored = await second.start();
  assert.equal(restored.listening, true);
  assert.deepEqual(restored.devices, [{ id: reservedId, name: 'Collision record', connected: false }]);
  const { secret } = await pairWith(env, second);

  const clash = await helloAt(env, restored.port, reservedKey, { v: 1, kind: 'app', name: 'Reserved phone', pair: secret });
  assert.equal(clash.reply.type, 'reply');
  assert.equal(clash.reply.body.error, 'unknown');
  assert.equal(clash.reply.body.token, undefined);
  await waitUntil(() => clash.client.closed);
  const still = await second.control('status');
  assert.equal(still.devices.length, 1, 'the mismatched id did not create a new authorization');
  assert.ok(still.pairing, 'the refusal did not consume the invitation');
  assert.equal(fs.readFileSync(env.file, 'utf8').includes(reservedKey.toString('base64url')), false);

  const fresh = await helloAt(env, restored.port, hostKey(73), { v: 1, kind: 'app', name: 'Fresh phone', pair: secret });
  assert.equal(fresh.reply.body.error, undefined, 'the intact invitation still enrolls a genuinely new key');
  fresh.client.close();
});

test('disabling with a failing state write still stops everything and reports the storage error', async t => {
  const env = createEnvironment(t);
  const manager = env.manager;
  await manager.start();
  const enabled = await enableLan(env, manager);
  const { secret } = await pairWith(env, manager);
  const connected = await connectReady(env, enabled.port, hostKey(74), { v: 1, kind: 'app', name: 'Phone', pair: secret });
  const bridge = env.bridges[0];

  // Make the atomic rename onto the state file fail, even on Windows, by
  // replacing the target with a non-empty directory.
  fs.renameSync(env.file, `${env.file}.backup`);
  fs.mkdirSync(env.file);
  fs.writeFileSync(path.join(env.file, 'blocker'), 'x');
  const disabled = await manager.control('disable');
  assert.equal(disabled.enabled, false);
  assert.equal(disabled.listening, false);
  assert.equal(disabled.error, 'storage-failure');
  assert.equal(disabled.address, undefined);
  assert.equal(disabled.port, undefined);
  assert.deepEqual(disabled.devices, [{ id: connected.reply.device.id, name: 'Phone', connected: false }]);
  assert.equal(bridge.closed, 1);
  await waitUntil(() => connected.client.closed, 'bridge socket closed on failed-persist disable');
  assert.equal(connected.gate('dsh', { destroy() {} }), null);
  assert.equal(fs.statSync(env.file).isDirectory(), true);
  assert.deepEqual(fs.readdirSync(env.dir).filter(name => name.endsWith('.tmp')), []);
});

test('revoking with a failing state write cuts the device and fails closed', async t => {
  const env = createEnvironment(t);
  const manager = env.manager;
  await manager.start();
  const enabled = await enableLan(env, manager);
  const { secret } = await pairWith(env, manager);
  const connected = await connectReady(env, enabled.port, hostKey(75), { v: 1, kind: 'app', name: 'Phone', pair: secret });
  const bridge = env.bridges[0];
  const id = connected.reply.device.id;

  fs.renameSync(env.file, `${env.file}.backup`);
  fs.mkdirSync(env.file);
  fs.writeFileSync(path.join(env.file, 'blocker'), 'x');
  const revoked = await manager.control('revoke', { id });
  assert.equal(revoked.enabled, false);
  assert.equal(revoked.listening, false);
  assert.equal(revoked.error, 'storage-failure');
  assert.equal(revoked.address, undefined);
  assert.equal(revoked.port, undefined);
  assert.deepEqual(revoked.devices, []);
  assert.equal(bridge.closed, 1);
  await waitUntil(() => connected.client.closed, 'bridge socket closed on failed-persist revoke');
  assert.equal(connected.gate('dsh', { destroy() {} }), null);
  assert.equal(fs.statSync(env.file).isDirectory(), true);
  assert.deepEqual(fs.readdirSync(env.dir).filter(name => name.endsWith('.tmp')), []);
});

test('invalid identity and a corrupt state file fail closed without creating files', async t => {
  const env = createEnvironment(t);
  env.identity.current = { publicKey: 'not-a-32-byte-key', name: 'Bad', deviceId: 'host-x' };
  const bad = await env.manager.start();
  assert.equal(bad.enabled, false);
  assert.equal(bad.listening, false);
  assert.deepEqual(bad.devices, []);
  assert.equal(typeof bad.error, 'string');
  assert.equal(fs.existsSync(env.file), false);
  const enable = await env.manager.control('enable', { interfaceId: 'lan-wifi' });
  assert.equal(enable.enabled, false);
  assert.equal(enable.listening, false);
  assert.equal(typeof enable.error, 'string');
  assert.equal(fs.existsSync(env.file), false);

  // A fresh directory with a corrupt file is rewritten as a clean, disabled state.
  const env2 = createEnvironment(t);
  fs.writeFileSync(env2.file, '{ this is not json');
  const recovered = await env2.manager.start();
  assert.equal(recovered.enabled, false);
  assert.equal(recovered.listening, false);
  assert.deepEqual(recovered.devices, []);
  assert.deepEqual(JSON.parse(fs.readFileSync(env2.file, 'utf8')).devices, []);
  if (process.platform !== 'win32') assert.equal(fs.statSync(env2.file).mode & 0o777, 0o600);
});
