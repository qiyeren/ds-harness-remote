import { test } from 'node:test';
import assert from 'node:assert/strict';
import { HostPluginRuntime, resolveConfig } from '../dist/index.js';

// Use the real router, archive projection, cache and RPC encoder. No profile,
// real server, device identity, workspace or socket is involved.
function runtime(t, value, archived = [], source) {
  const cfg = resolveConfig({}, {});
  delete cfg.serverUrl;
  const calls = [], logs = [], streams = [], sent = [];
  const gateway = { supportsCarrier: true, async dispatch(endpoint) {
    calls.push(endpoint);
    return { ok: true, value };
  }, async *open(endpoint, payload) {
    streams.push({ endpoint, payload });
    if (source) { yield* source(endpoint); return; }
    yield { type: 'snapshot', cursor: 70, hasMore: true, records: [], test: 'x'.repeat(60000) };
    yield { type: 'event', event: { seq: 71, type: 'example' } };
  } };
  const host = new HostPluginRuntime(cfg, { isTrusted: () => true }, {
    debug() {}, info: (msg, fields) => logs.push([msg, fields]), warn: (msg, fields) => logs.push([msg, fields])
  }, gateway);
  host.harnessVersion = '0.3.0-rc.5';
  host.sessionListCache.readArchivedSessionIds = () => archived;
  t.after(() => host.close());
  let sequence = 0;
  async function connect(id, name = 'DSH App (HarmonyOS)', mode = 'Relay') {
    const answers = new Map();
    const channel = {
      security: { protocol: 'Noise_IK_25519_ChaChaPoly_SHA256', connectionId: id, membershipId: 'test' },
      peerDeviceId: 'peer-' + id, mode, tunnel: { peer: { name, platform: 'dsh-app-android' } },
      onMessage() { return () => {}; }, async close() {},
      async send(message) { sent.push(message); },
      async sendEncoded(message, encoded, hint) {
        if (message.type === 'event') { sent.push(message); return; }
        answers.set(message.payload.requestId, { result: message.payload.result, bytes: encoded.byteLength, hint });
      }
    };
    await host.connections.accept(channel);
    return async (endpoint = 'session/list', archivedFilter, request) => {
      const requestId = String(++sequence);
      const params = request ? { endpoint, streamId: `test-${requestId}`, payload: { args: { request } } } :
        { endpoint, payload: { args: { _request: {} } }, archivedFilter };
      await host.connections.handle(host.connections.active.get(id), {
        id: requestId, type: 'rpc.request', payload: { method: request ? 'harness.remote.stream.open' : 'harness.remote.call', params }
      });
      const answer = answers.get(requestId);
      assert.equal(request ? answer?.result?.opened : answer?.result?.ok, true, `missing response for ${requestId}`);
      return answer;
    };
  }
  return { connect, calls, logs, streams, sent, invalidate: () => host.sessionListCache.invalidate() };
}

test('mobile response metrics report encoded size and host wait, not session data or device names', async t => {
  const { connect, logs } = runtime(t, [{ sessionId: 'private-data' }]);
  const go = await connect('go');
  const { bytes } = await go();
  const metrics = logs.filter(([msg]) => msg === 'harmony relay rpc submitted');
  assert.equal(metrics.length, 1);
  const [, fields] = metrics[0];
  assert.deepEqual(Object.keys(fields).sort(), ['encodedBytes', 'endpoint', 'sendMs']);
  assert.equal(fields.endpoint, 'session/list');
  assert.equal(fields.encodedBytes, bytes);
  assert.ok(fields.sendMs >= 0);
  await (await connect('web', 'other'))();
  assert.equal(logs.filter(([msg]) => msg === 'harmony relay rpc submitted').length, 1);
});

test('the phone sees every session and subagent, archive filters and subsequent invalidation', async t => {
  const values = { title: 'visible', permissions: { mode: 'ask' }, modelSelection: { next: 'test' },
    userQuestions: [{ id: 'question' }], subagentCatalog: { members: [{ sessionId: 'child' }] } };
  const items = [
    { sessionId: 'root', workspaceId: 'w', running: true, projections: { asOfSeq: 7, values } },
    { sessionId: 'child', parentSessionId: 'root', origin: 'subagent', title: 'child' },
    { sessionId: 'archive', projections: { values: { title: 'archived', model: 'model' } } },
    { sessionId: 'other', parentSessionId: 'archive', origin: 'subagent' }
  ];
  const { connect, calls, invalidate } = runtime(t, { items, hasMore: false }, ['archive']);
  const go = await connect('go');
  const visible = (await go('session/list', 'active')).result.value;
  assert.deepEqual(visible.items.map(i => i.sessionId), ['root', 'child']);
  assert.equal(visible.hasMore, false);
  assert.deepEqual(visible.items[0], { ...items[0], title: 'visible' });
  const archived = (await go('session/list', 'archived')).result.value.items;
  assert.deepEqual(archived.map(i => i.sessionId), ['archive']);
  assert.equal(archived[0].title, 'archived');
  assert.deepEqual(archived[0].projections.values, { title: 'archived' });
  assert.equal(calls.length, 1);
  items[0] = { ...items[0], title: 'renamed' };
  invalidate();
  assert.equal((await go()).result.value.items[0].title, 'renamed');
  assert.equal(calls.length, 2);
});

test('three 1000-row requests share one trimmed view without damaging the full catalog or history', async t => {
  const items = Array.from({ length: 1000 }, (_, n) => ({
    sessionId: 's' + n, updatedAt: n, workspaceId: 'work', cwd: 'mock', blank: false,
    running: n === 0, agentAvailable: n < 2,
    projections: { kind: n < 2 ? 'sequenced' : 'cached', asOfSeq: 3, values: {
      title: `会话 ${n}`, sessionListMetadata: { blank: false }, modelSelection: { next: { model: 'example' } },
      turnOutline: [{ detail: 'a'.repeat(1500) }], contextPressure: { usage: 42 }, sessionStats: { count: 20 },
      permissions: { currentValue: 'auto' }, inbox: {}, tokenUsage: { total: 100 }, custom: 17
    } }
  }));
  const { connect, calls } = runtime(t, { items });
  const phone = await connect('go');
  const [a, b, c] = await Promise.all([phone(), phone(), phone()]);
  assert.equal(a.hint, 'session/list');
  const web = await (await connect('web', 'Desktop'))();
  const lan = await (await connect('direct', 'DSH App (HarmonyOS)', 'LAN'))();
  assert.equal(calls.length, 1);
  assert.strictEqual(a.result, b.result);
  assert.strictEqual(b.result, c.result);
  assert.deepEqual(a.result.value.items.map(s => s.sessionId), items.map(s => s.sessionId));
  for (const i of [0, 1]) assert.deepEqual(a.result.value.items[i], web.result.value.items[i]);
  const { turnOutline, sessionStats, contextPressure, ...rest } = items[2].projections.values;
  assert.deepEqual(a.result.value.items[2].projections.values, rest);
  assert.deepEqual(web.result.value.items[2].projections.values, items[2].projections.values);
  assert.deepEqual(lan.result, web.result);
  assert.ok(a.bytes < web.bytes / 2);
  const detail = await phone('session/projections');
  assert.deepEqual(detail.result.value.items[2].projections.values, items[2].projections.values);
  const history = await phone('session/page');
  assert.deepEqual(history.result.value, { items });
  t.diagnostic(`synthetic 1000-row catalog: ${web.bytes} B full, ${a.bytes} B per mobile response`);
});

test('cached Go list rows still supply searchable turns and do not force a second query', async t => {
  const turns = [{ prompt: 'search text', response: 'reply', trace: 'x'.repeat(5000) }, { response: 'more' }];
  const row = { sessionId: 'search', projections: { kind: 'cached', asOfSeq: 2, values: { turnOutline: turns } } };
  const { connect } = runtime(t, [row]);
  const phone = await (await connect('go'))();
  assert.deepEqual(phone.result.value[0].projections.values.turnOutline, [
    { prompt: 'search text', response: 'reply' }, { response: 'more' }
  ]);
  assert.deepEqual((await (await connect('web', 'other'))()).result.value, [row]);
  assert.equal(turns[0].trace.length, 5000);
});

test('Go projection queries keep timeline, feedback, search and approvals, omitting only desktop diagnostics', async t => {
  const huge = 'x'.repeat(340000);
  const kept = { title: 'ref', titleInput: { first: { text: 'test' } }, turnOutline: [{ prompt: 'find' }],
    timeline: { trees: [{ tasks: [{ history: ['current', 'previous'] }] }] }, inbox: { 'next-turn': [] },
    userQuestions: ['pending'], messageFeedback: { votes: 'a'.repeat(6000) }, actionCards: { proposals: {} },
    unknownExtension: 'z'.repeat(7000) };
  const block = { kind: 'sequenced', asOfSeq: 1, values: { ...kept, systemSections: huge, contextTimeline: [huge], contextHeaders: huge } };
  const { connect } = runtime(t, block);
  const go = await connect('go');
  const reply = await go('session/projections');
  assert.ok(reply.bytes < 16000, `projection response still has ${reply.bytes} B`);
  assert.deepEqual(reply.result.value, { ...block, values: kept });
  assert.deepEqual((await go('session/page')).result.value, block);
  assert.deepEqual((await (await connect('desktop', 'other'))('session/projections')).result.value, block);
  assert.deepEqual((await (await connect('lan', 'DSH App (HarmonyOS)', 'LAN'))('session/projections')).result.value, block);
  assert.equal(block.values.systemSections.length, 340000);
});

test('mobile title hints avoid a second lookup when only the row carries a title', async t => {
  const title = 'already known';
  const row = { title, sessionId: 'old', agentAvailable: false, projections: { kind: 'cached', asOfSeq: 42, values: {} } };
  const { connect } = runtime(t, { sessions: [row, null, { sessionId: 'new' }] });
  const phone = await connect('go');
  const { sessions } = (await phone()).result.value;
  assert.equal(sessions[0].projections.values.title, title);
  assert.equal(sessions[0].projections.asOfSeq, 42);
  assert.deepEqual(sessions.slice(1), [null, { sessionId: 'new' }]);
  const web = await connect('other', 'other');
  assert.deepEqual((await web()).result.value.sessions[0], row);
});

test('only the stock Go follow window gets a smaller first page; cursor, deltas and paging survive', async t => {
  const { connect, streams, sent, logs } = runtime(t, []);
  const phone = await connect('go');
  const original = { address: { kind: 'session', sessionId: 'private' }, assistantStream: true,
    maxMessages: 500, turnWindow: { minMessages: 50, minTurns: 2 } };
  const custom = { ...original, maxMessages: 100 };
  await phone('session/follow', undefined, original);
  await phone('session/follow', undefined, custom);
  await (await connect('web', 'desktop'))('session/follow', undefined, original);
  await new Promise(resolve => setImmediate(resolve));
  assert.deepEqual(streams.map(s => s.payload.args.request), [
    { ...original, maxMessages: 12, turnWindow: { minMessages: 6, minTurns: 2 } }, custom, original
  ]);
  assert.equal(original.turnWindow.minMessages, 50);
  const frames = sent.filter(m => m.payload.event === 'harness.remote.frame').map(m => m.payload.data.value);
  assert.equal(frames.length, 6);
  assert.equal(frames[0].cursor, 70);
  assert.equal(frames[0].hasMore, true);
  assert.equal(frames.filter(v => v.event?.seq === 71).length, 3);
  const metrics = logs.filter(([msg]) => msg === 'harmony relay stream submitted');
  assert.equal(metrics.length, 2);
  assert.deepEqual(Object.keys(metrics[0][1]).sort(), ['encodedBytes', 'endpoint', 'sendMs']);
  assert.equal(metrics[0][1].endpoint, 'session/follow');
});

test('Go skips only heavyweight inline catalog icons after the remote access filter', async t => {
  const icon = 'data:image/png;base64,' + 'x'.repeat(30000);
  const meta = { title: { en: 'Example' }, description: 'test', icon };
  const tiny = { icon: 'data:image/png;base64,AA==' };
  const rows = [{ moduleName: 'one', meta }, { moduleName: 'two', meta: tiny }, { moduleName: 'ds-harness-remote' }];
  const value = [{ name: 'ok', enabled: true, meta, rows }, { name: 'ds-harness-remote' }];
  const { connect } = runtime(t, value);
  const go = await (await connect('go'))('pluginManager/listBundles');
  const web = await (await connect('web', 'desktop'))('pluginManager/listBundles');
  const slim = { title: meta.title, description: meta.description };
  assert.deepEqual(go.result.value, [{ name: 'ok', enabled: true, meta: slim, rows: [{ moduleName: 'one', meta: slim }, rows[1]] }]);
  assert.deepEqual(web.result.value, [{ ...value[0], rows: rows.slice(0, 2) }]);
  assert.equal(meta.icon, icon);
  assert.ok(go.bytes < web.bytes / 10);
});

test('Go live state keeps approvals, usage, panel, teams, sequence and messages without unused desktop caches', async t => {
  const huge = 'x'.repeat(290000);
  const expected = { goal: { state: 'active' }, timeline: { id: 'test' }, plan: { pending: true },
    userQuestions: ['pending'], inbox: { 'next-step': ['hold'] }, permissions: { currentValue: 'auto' },
    agentTeam: { members: [] }, subagentCatalog: [], title: 'reference', contextPressure: { pressureTokens: 12 },
    sessionStats: { turns: 3, llmMs: 24, toolMs: 13 }, tokenUsage: { outputTokens: 13 },
    todos: [], conversationContinuation: 1, imageLimits: {}, smallExtension: 1 };
  const values = { ...expected, contextPressure: { ...expected.contextPressure, byStep: huge },
    sessionStats: { ...expected.sessionStats, traces: huge }, turnOutline: [{ prompt: huge }], desktopPlugin: huge };
  const block = { asOfSeq: 10, values };
  const control = { type: 'baseline', value: { projections: { a: block, b: block } } };
  const delta = { type: 'projection', sessionId: 'a', seq: 11, changes: [{ key: 'todos', val: ['task'] }] };
  const record = (seq, type, data) => ({ type: 'event', event: { type, seq, data } });
  const records = [record(7, 'request/header', { header: { tools: huge, system: huge, model: 'test' } }),
    record(8, 'user/message', { content: ['do not trim'] }), record(9, 'tool/result', { output: huge }),
    record(10, 'assistant/message', { message: { source: { replayState: { blocks: [] } }, content: ['test'] }, stream: [1] })];
  const snapshot = { type: 'snapshot', cursor: 10, hasMore: true, records, projections: block };
  const { connect, sent } = runtime(t, block, [], endpoint => endpoint === 'session/control' ? [control, delta] : [snapshot]);
  const go = await connect('go');
  for (const client of [go, await connect('web', 'desktop')]) {
    await client('session/control', undefined, {});
    await client('session/follow', undefined, { address: { kind: 'session', sessionId: 'a' } });
    await new Promise(resolve => setImmediate(resolve));
  }
  const frames = sent.filter(m => m.payload.event === 'harness.remote.frame').map(m => m.payload.data.value);
  const mobile = frames.find(f => f.type === 'baseline');
  const snap = frames.find(f => f.type === 'snapshot');
  assert.ok(JSON.stringify(mobile).length < 4096);
  assert.deepEqual(mobile.value.projections, { a: { asOfSeq: 10, values: expected }, b: { asOfSeq: 10, values: expected } });
  assert.deepEqual(frames.filter(f => f.type === 'projection'), [delta, delta]);
  assert.deepEqual(snap.projections, mobile.value.projections.a);
  assert.deepEqual(snap.records[0], record(7, 'request/header', { header: { model: 'test' } }));
  assert.deepEqual(snap.records.slice(1), records.slice(1));
  assert.deepEqual(frames.filter(f => f.type === 'baseline').at(-1), control);
  assert.deepEqual(frames.filter(f => f.type === 'snapshot').at(-1), snapshot);
  assert.deepEqual((await go('session/projections')).result.value, block);
  assert.equal(records[0].event.data.header.tools, huge);
  assert.equal(values.desktopPlugin, huge);
});
