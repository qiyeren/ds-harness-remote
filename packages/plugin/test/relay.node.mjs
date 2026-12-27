import { test } from 'node:test';
import assert from 'node:assert/strict';
import { setImmediate as settle } from 'node:timers/promises';
import { HostServerConnection } from '../dist/index.js';

// Exercise the shipped host's serialization and socket writes in virtual time.
// The test double supplies an opaque frame and never opens a network socket.
function fixture(t) {
  t.mock.timers.enable({ apis: ['Date', 'setTimeout'], now: 1000 });
  t.mock.method(performance, 'now', () => Date.now() - 1000);
  const frames = [];
  const log = [];
  const host = new HostServerConnection({}, {}, {}, {}, { accept() {} }, {
    info: (msg, fields) => log.push([msg, fields]), warn() {}, debug() {}
  });
  function socket() {
    return { readyState: 1, bufferedAmount: 0, close() { this.readyState = 3; },
      send(wire) {
        const { type, payload } = JSON.parse(wire);
        if (type === 'relay') frames.push({ ...payload, at: performance.now(), size: Buffer.byteLength(wire) });
      } };
  }
  host.socket = socket();
  async function open(id, data = false) {
    let counter = 0n;
    const tunnel = { connectionId: id, transport: 'relay', membershipId: 'test',
      peer: { deviceId: 'peer-' + id, name: 'DSH App (HarmonyOS)', platform: 'dsh-app-android' },
      noise: { complete: true, readHandshake() {}, writeHandshake: () => Uint8Array.of(1),
        encrypt(bytes) { counter++; return Buffer.concat([bytes, Buffer.alloc(16)]); },
        sendingCounter: () => counter, destroy() {} },
      ...(data ? { dataSocket: socket(), dataReady: true } : {}) };
    host.tunnels.set(id, tunnel);
    await host.completeHandshake(tunnel, { data: 'AQ' });
    return tunnel;
  }
  async function advance(ms) {
    await settle();
    for (let i = 0; i < ms; i += 10) { t.mock.timers.tick(10); await settle(); }
  }
  return { host, open, frames, advance, log };
}

const bulk = bytes => ({ type: 'rpc.response', payload: { result: 'x'.repeat(bytes) } });

for (const count of [1, 2]) test(`Constrained uplink: ${count} tunnel(s) share one wire-byte budget`, async t => {
  const { open, frames, advance } = fixture(t);
  const tunnels = await Promise.all(Array.from({ length: count }, (_, n) => open(String(n), !!n)));
  const sent = Promise.all(tunnels.map(tunnel => tunnel.channel.send(bulk(480 * 1024))));
  await advance(5000);
  await sent;
  let bytes = 0;
  for (const f of frames) {
    bytes += f.size;
    assert.ok(bytes <= 128 * 1024 + f.at * 288 * 1024 / 1000, `overspend at ${f.at} ms: ${bytes} bytes`);
  }
  for (const tunnel of tunnels) {
    assert.deepEqual(frames.filter(f => f.connectionId === tunnel.connectionId).map(f => f.counter),
      Array.from({ length: 11 }, (_, i) => i));
  }
  if (count === 2) assert.equal(new Set(frames.slice(0, 2).map(f => f.connectionId)).size, 2);
});

test('a closed tunnel releases its stalled send while a replacement can send immediately', async t => {
  const { host, open, frames, advance } = fixture(t);
  const old = await open('old');
  host.socket.bufferedAmount = 600 * 1024;
  let cancelled = false;
  const blocked = assert.rejects(old.channel.send(bulk(50_000)), /closed/).then(() => { cancelled = true; });
  await advance(10);
  await old.channel.close();
  const fresh = await open('fresh', true);
  await fresh.channel.send(bulk(100));
  await advance(30);
  assert.deepEqual(frames.map(f => f.connectionId), ['fresh']);
  assert.equal(cancelled, true);
  await blocked;
});

test('replacing a busy tunnel does not buy a fresh burst or cancel another peer', async t => {
  const { open, frames, advance } = fixture(t);
  const old = await open('old');
  const cancelled = assert.rejects(old.channel.send(bulk(800_000)), /closed/);
  await advance(20);
  const other = await open('other', true);
  const keep = other.channel.send(bulk(100_000));
  await old.channel.close();
  const fresh = await open('new');
  const send = fresh.channel.send(bulk(100_000));
  await advance(1500);
  await Promise.all([cancelled, keep, send]);
  assert.deepEqual(frames.map(f => f.connectionId), ['old', 'old', 'other', 'new', 'other', 'new', 'other', 'new']);
  assert.ok(frames[2].at >= 220);
});

test('a small approval and chat event arrive during a large RPC without corrupting fragments', async t => {
  const { open, frames, advance } = fixture(t);
  const { channel } = await open('go');
  const large = bulk(1024 * 1024);
  const pending = channel.send(large);
  await advance(50);
  const fast = ['approval', 'chat'].map(event => channel.send({ type: 'event', payload: { event } }));
  await advance(5500);
  await Promise.all([pending, ...fast]);
  const fragments = [], events = [];
  for (const [n, frame] of frames.entries()) {
    assert.equal(frame.counter, n);
    const plain = Buffer.from(frame.ciphertext, 'base64url').subarray(0, -16);
    if (plain.toString('ascii', 0, 4) === 'DSHF') {
      assert.equal(plain.readUInt16BE(9), fragments.length);
      fragments.push(plain.subarray(17));
    } else {
      assert.ok(frame.at < 550, `small event waited until ${frame.at} ms`);
      events.push(JSON.parse(plain).payload.event);
    }
  }
  assert.deepEqual(events, ['approval', 'chat']);
  assert.deepEqual(JSON.parse(Buffer.concat(fragments)), large);
  t.diagnostic(`host sends short messages at ${frames.filter(f => f.size < 500).map(f => f.at)} ms; last RPC frame at ${frames.at(-1).at} ms`);
});

test('a constrained outlet drains three large replies on each of two connections without starving either phone', async t => {
  const { open, frames, advance } = fixture(t);
  const phones = [await open('a'), await open('b', true)];
  const work = phones.flatMap(({ channel }) => [1, 2, 3].map(() => channel.send(bulk(1024 * 1024))));
  await advance(100);
  for (const { channel } of phones) work.push(channel.send({ type: 'event', payload: { event: 'approval' } }));
  await advance(31000);
  await Promise.all(work);
  let queued = 0, peak = 0, prev = 0;
  const events = [], received = new Map();
  for (const frame of frames) {
    queued = Math.max(0, queued - (frame.at - prev) * 375) + frame.size;
    peak = Math.max(peak, queued);
    prev = frame.at;
    const phone = phones.find(p => p.connectionId === frame.connectionId);
    const data = phone.channel.incoming.decode(Buffer.from(frame.ciphertext, 'base64url').subarray(0, -16));
    if (!data) continue;
    const message = JSON.parse(Buffer.from(data));
    if (message.type === 'event') events.push([frame.connectionId, frame.at]);
    else {
      assert.equal(message.payload.result.length, 1024 * 1024);
      received.set(frame.connectionId, (received.get(frame.connectionId) ?? 0) + 1);
    }
  }
  assert.deepEqual([...received.values()], [3, 3]);
  assert.deepEqual(events.map(e => e[0]).sort(), ['a', 'b']);
  assert.ok(events.every(e => e[1] < 1100));
  assert.ok(peak <= 128 * 1024);
  t.diagnostic(`two phones: ${events.map(e => e[1])} ms for events; ${prev} ms total; ${peak} B peak queue`);
});

test('dual startup: independent large streams must not trap control, first catalog or approvals', async t => {
  const { open, frames, advance } = fixture(t);
  const phones = [await open('A'), await open('B', true)];
  const stream = (id, value) => ({ type: 'event', payload: { event: 'harness.remote.frame',
    data: { streamId: id, hasValue: true, value } } });
  const lists = [0, 1, 2].map(n => Buffer.from(JSON.stringify({ ...bulk(512 * 1024), id: n })));
  const work = phones.flatMap(({ channel }) => [
    channel.send(stream('control', 'x'.repeat(3100000))).then(() => channel.send(stream('control', 'delta'))),
    channel.send(stream('follow', 'y'.repeat(400000))), channel.send(bulk(1500000))
  ]);
  await advance(200);
  for (const { channel } of phones) {
    work.push(channel.send(bulk(4096)), channel.send(stream('events', 'approval')));
    for (const encoded of lists) work.push(channel.sendEncoded(JSON.parse(encoded), encoded, 'session/list'));
  }
  await advance(1100);
  for (const { channel } of phones) work.push(channel.send(stream('live', 'chat')), channel.send(bulk(128)));
  await advance(68000);
  await Promise.all(work);
  for (const { channel, connectionId } of phones) {
    const complete = [], times = {};
    for (const [i, f] of frames.filter(f => f.connectionId === connectionId).entries()) {
      assert.equal(f.counter, i);
      const data = channel.incoming.decode(Buffer.from(f.ciphertext, 'base64url').subarray(0, -16));
      assert.ok(channel.incoming.assemblies.size <= 2);
      if (!data) continue;
      const { id, payload } = JSON.parse(Buffer.from(data));
      const value = payload.data?.value;
      const key = id !== undefined ? `list${id}` : value !== undefined ? (value.length < 20 ? value : payload.data.streamId) : String(payload.result.length);
      complete.push(key);
      times[key] = f.at;
    }
    t.diagnostic(`startup ${connectionId} (ms) ${JSON.stringify(times)}`);
    assert.deepEqual(complete.slice().sort(), ['4096','128','control','delta','follow','1500000','list0','list1','list2','chat','approval'].sort());
    assert.ok(times.control < times.delta);
    assert.ok(times.approval < 1600 && times['4096'] < 1600, 'stream blocked the control lane');
    assert.ok(times.chat < 2700 && times['128'] < 2700);
    assert.ok(times.list0 < 8500 && times.list1 > times.control && times.list2 > times.list1);
  }
});

test('both phones get one opening chat and list before a control baseline; later snapshots do not jump the queue', async t => {
  const { open, frames, advance } = fixture(t);
  const phones = [await open('A'), await open('B', true)];
  const frame = (streamId, value) => ({ type: 'event', payload: { event: 'harness.remote.frame',
    data: { streamId, hasValue: true, value } } });
  const snapshot = id => frame(id, { type: 'snapshot', hasMore: true, cursor: 12, records: ['y'.repeat(350000)] });
  const work = phones.map(({ channel }) => channel.send(frame('control', { type: 'baseline', value: 'x'.repeat(2800000) })));
  await advance(100);
  for (const { channel } of phones) {
    work.push(channel.send(snapshot('first')).then(() => channel.send(frame('delta', { seq: 13 }))));
    work.push(channel.send(snapshot('later')));
  }
  await advance(700);
  const list = bulk(512 * 1024);
  for (const { channel } of phones) {
    work.push(channel.sendEncoded(list, Buffer.from(JSON.stringify(list)), 'session/list'));
    work.push(channel.send(frame('approval', 'test')));
  }
  await advance(45000);
  await Promise.all(work);
  for (const { channel, connectionId } of phones) {
    const times = {};
    for (const [i, f] of frames.filter(f => f.connectionId === connectionId).entries()) {
      assert.equal(f.counter, i);
      const data = channel.incoming.decode(Buffer.from(f.ciphertext, 'base64url').subarray(0, -16));
      assert.ok(channel.incoming.assemblies.size <= 2);
      if (data) times[JSON.parse(Buffer.from(data)).payload.data?.streamId ?? 'list'] = f.at;
    }
    t.diagnostic(`first screen ${connectionId} (ms) ${JSON.stringify(times)}`);
    assert.ok(times.first < 5000 && times.list < 10500 && times.approval < 1700);
    assert.ok(times.delta > times.first && times.delta < times.control && times.later > times.control);
  }
});

test('unrelated clients keep their non-interleaved message format', async t => {
  const { open, frames, advance } = fixture(t);
  const other = await open('web');
  other.peer.name = 'browser';
  const pending = other.channel.send(bulk(256 * 1024));
  await advance(50);
  const fast = other.channel.send({ type: 'event', payload: { event: 'chat' } });
  await advance(2000);
  await Promise.all([pending, fast]);
  assert.ok(frames.at(-1).size < 500);
  assert.ok(frames.slice(0, -1).every(frame => frame.size > 500));
});
