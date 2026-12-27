import { test } from 'node:test';
import assert from 'node:assert/strict';
import { Readable } from 'node:stream';
import { HostPluginRuntime, PluginControlRuntime, resolveConfig } from '../dist/index.js';

const signal = () => new AbortController().signal;
const payload = { args: { request: { sessionId: 'chat' } } };

// The hosted controller below is in-memory. Neither the Desktop profile nor any
// real device credentials, server or user sessions participate in these tests.
function fixture(t, source) {
  const cfg = resolveConfig({}, {});
  delete cfg.serverUrl;
  const calls = [], opened = [], disposed = [];
  let next = 0;
  const gateway = {
    supportsCarrier: true,
    createPeer() {
      const id = ++next;
      const ac = new AbortController();
      return {
        supportsCarrier: true,
        peer: { id, principal: { kind: 'owner' }, signal: ac.signal, interactions: 'answer' },
        async dispatch(endpoint, body, sig) {
          sig.throwIfAborted();
          calls.push({ id, endpoint, body });
          return { ok: true, value: { id, accepted: true } };
        },
        async open(endpoint, body, sig) {
          opened.push({ id, endpoint, body, sig });
          return source(endpoint, sig);
        },
        failure() { return { code: 'aborted', message: 'cancelled', details: {} }; },
        async dispose() { ac.abort(); disposed.push(id); }
      };
    }
  };
  const host = new HostPluginRuntime(cfg, {}, { info() {}, warn() {}, debug() {} }, gateway);
  host.harnessVersion = '0.3.0-rc.5';
  t.after(() => host.close());
  return { host, calls, opened, disposed, cfg };
}

test('a paired Go client can submit a message once, cannot manage the desktop, and owns a disposable Peer', async t => {
  const { host, calls, disposed } = fixture(t);
  const a = host.createGoLanCarrier('phone-A');
  const b = host.createGoLanCarrier('phone-B');
  t.after(() => Promise.all([a.close(), b.close()]));
  const message = { args: { request: { sessionId: 'chat', input: 'hello' } } };
  assert.equal((await a.dispatch('session/prompt', message, signal())).ok, true);
  for (const method of ['goLan.pair', 'settings/replace', 'pluginManager/updateBundle', 'credentials/set', 'terminal/write', 'other/op']) {
    assert.equal((await a.dispatch(method, payload, signal())).ok, false, method);
  }
  await a.close();
  await a.close();
  assert.equal((await a.dispatch('session/prompt', message, signal())).ok, false);
  assert.equal((await b.dispatch('session/page', payload, signal())).ok, true);
  // The Host may resolve the Git worktree for a new turn with a separate list read.
  assert.deepEqual(calls.filter(c => c.endpoint !== 'session/list').map(c => [c.id, c.endpoint]), [[1, 'session/prompt'], [2, 'session/page']]);
  assert.deepEqual(disposed.filter(id => id <= 2), [1]);
});

test('LAN follows a large snapshot in order, cancels upstream and delegates desktop-only consent locally', async t => {
  const { host, calls, opened } = fixture(t, async function* (endpoint, sig) {
    if (endpoint === '$events') {
      yield { type: 'ready', clientId: 'go' };
      yield { type: 'waterfall', eventId: 'private', event: 'user-questions/request', request: { questions: [{ id: 'cua-app-access' }] } };
      yield { type: 'waterfall', eventId: 'public', event: 'permission/request' };
      return;
    }
    yield { type: 'snapshot', cursor: 10, records: [], text: 'x'.repeat(5 * 1024 * 1024) };
    yield { type: 'event', event: { seq: 11, type: 'example' } };
    if (!sig.aborted) await new Promise(r => sig.addEventListener('abort', r, { once: true }));
  });
  const a = host.createGoLanCarrier('phone-A');
  t.after(() => a.close());
  const abort = new AbortController();
  const stream = await a.openStream('session/follow', payload, undefined, abort.signal);
  const itr = stream[Symbol.asyncIterator]();
  assert.equal((await itr.next()).value.cursor, 10);
  assert.equal((await itr.next()).value.event.seq, 11);
  abort.abort();
  assert.ok(opened[0].sig.aborted);
  const events = await a.openStream('$events', { args: {} }, undefined, signal());
  const ids = [];
  for await (const frame of events) ids.push(frame.eventId ?? frame.type);
  assert.deepEqual(ids, ['ready', 'public']);
  assert.equal(calls[0].body.args.outcome.kind, 'next');
  assert.equal(calls[0].body.args.eventId, 'private');
  const answer = { args: { clientId: 'go', eventId: 'public', outcome: { kind: 'result', value: true } } };
  assert.equal((await a.dispatch('$events/result', answer, signal())).ok, true);
  assert.equal(calls.filter(c => c.endpoint === '$events/result' && c.body.args.eventId === 'public').length, 1);
  await assert.rejects(a.openStream('settings/update', payload, undefined, signal()));
  assert.deepEqual(opened.map(i => i.endpoint), ['session/follow', '$events']);
});

test('only a locally authenticated desktop may manage the LAN service, with fixed action arguments', async t => {
  const actions = [];
  const host = { async goLanControl(action, input) { actions.push({ action, input }); return { enabled: true }; } };
  const ctl = new PluginControlRuntime({}, '', undefined, undefined, host);
  let handle;
  const dispose = ctl.register({}, { register(route) { handle = route.handler; return () => {}; } });
  t.after(dispose);
  async function request(address, kind, method, data = {}) {
    const req = Object.assign(Readable.from([JSON.stringify({ type: 'client-request', method, rpcId: 'one', payload: data })]), {
      method: 'POST', url: `/ds-harness-remote/${method}`, socket: { remoteAddress: address },
      headers: { 'content-type': 'application/json', host: '127.0.0.1:43210', origin: 'http://127.0.0.1:43210' }, complete: true
    });
    const res = { writeHead(code) { this.code = code; return this; }, setHeader() {}, end(text) { this.body = text; } };
    await handle(req, res, { principal: { kind }, signal: signal() });
    return res.code === 200 ? JSON.parse(res.body).result : res.code;
  }
  assert.equal(await request('192.168.71.15', 'owner', 'goLan.pair'), 403);
  assert.equal(await request('127.0.0.1', 'guest', 'goLan.pair'), 403);
  assert.equal((await request('::1', 'owner', 'goLan.enable', { interfaceId: 'id', port: 4567 })).ok, false);
  assert.equal((await request('127.0.0.1', 'owner', 'goLan.enable', { interfaceId: 'id' })).ok, true);
  assert.equal((await request('::ffff:127.0.0.1', 'owner', 'goLan.revoke', { id: 'a' })).ok, true);
  assert.deepEqual(actions, [{ action: 'enable', input: { interfaceId: 'id' } }, { action: 'revoke', input: { id: 'a' } }]);
});

test('LAN chat cannot dispatch plugin installation actions or attach a question wait as a unary call', async t => {
  const { host, calls, opened } = fixture(t, async function* () { yield { remainingMs: 999 }; });
  const a = host.createGoLanCarrier('test');
  t.after(() => a.close());
  for (const method of ['actionCards/act', 'userQuestions/attachWait']) {
    assert.equal((await a.dispatch(method, payload, signal())).error?.code, 'METHOD_NOT_ALLOWED');
  }
  const wait = await a.openStream('userQuestions/attachWait', { args: { agentId: 'a', callId: 'b' } }, undefined, signal());
  const ticks = [];
  for await (const tick of wait) ticks.push(tick.remainingMs);
  assert.deepEqual(ticks, [999]);
  assert.deepEqual(opened.map(i => i.endpoint), ['userQuestions/attachWait']);
  assert.equal(calls.length, 0);
});

test('startup, rotation and shutdown isolate the opt-in listener from the existing relay', async t => {
  const { host } = fixture(t);
  const seen = [];
  host.identity = { name: 'demo', deviceId: 'id', publicKey: 'first', privateKey: 'not-a-key' };
  const managerFactory = opts => {
    assert.equal('privateKey' in opts.identity(), false);
    const id = opts.identity().publicKey;
    return {
      async start() { seen.push(`start-${id}`); },
      async control(action) { seen.push(action); return { enabled: false, listening: false }; },
      async close() { seen.push(`stop-${id}`); }
    };
  };
  host.attachGoLan(async () => ({ createGoManager: managerFactory }));
  await host.goLan.start();
  assert.equal((await host.goLanControl('status', {})).listening, false);
  assert.deepEqual(seen, ['start-first', 'status']);
  await host.goLan.reset();
  host.identity = { ...host.identity, publicKey: 'second' };
  await host.goLan.start();
  await host.close();
  assert.deepEqual(seen, ['start-first', 'status', 'stop-first', 'start-second', 'stop-second']);
  await assert.rejects(host.goLanControl('pair', {}));
  const second = fixture(t).host;
  second.identity = host.identity;
  second.attachGoLan(async () => { throw new Error('LAN module unavailable'); });
  await second.goLan.start();
  assert.equal((await second.goLanControl('status', {})).enabled, false);
  await assert.rejects(second.goLanControl('enable', { interfaceId: 'none' }));
  assert.equal(second.hostStatus().deviceId, 'id');
});
