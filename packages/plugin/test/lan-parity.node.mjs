import { test } from 'node:test';
import assert from 'node:assert/strict';
import { HostPluginRuntime, resolveConfig } from '../dist/index.js';

// Use the production LAN adapter and HarnessRemoteBridge, but no real user
// data, translation provider, connection, credential or filesystem access.
function fixture(t, { dispatch, open, identities = {}, attachmentHostPath } = {}) {
  const cfg = resolveConfig({}, {});
  delete cfg.serverUrl;
  const calls = [], streams = [], log = [];
  const gateway = { supportsCarrier: true, createPeer() {
    const scope = new AbortController();
    return {
      supportsCarrier: true,
      peer: { id: 1, principal: { kind: 'owner' }, interactions: 'answer', signal: scope.signal },
      async dispatch(endpoint, body, sig) {
        sig.throwIfAborted();
        calls.push({ endpoint, body });
        return dispatch ? dispatch(endpoint, body) : { ok: true, value: true };
      },
      async open(endpoint, body, sig) {
        streams.push({ endpoint, body });
        return open(endpoint, body, sig);
      },
      failure() { return { code: 'gateway/internal', message: 'Test failure' }; },
      async dispose() { scope.abort(); }
    };
  } };
  const record = (...args) => log.push(args);
  const host = new HostPluginRuntime(cfg, identities, { info: record, debug: record, warn: record }, gateway,
    undefined, undefined, undefined, undefined, undefined, undefined, undefined, attachmentHostPath);
  host.harnessVersion = '0.3.0-rc.5';
  const ab = new AbortController();
  const clients = [];
  const connect = (...args) => {
    const c = host.createGoLanCarrier(...args);
    clients.push(c);
    return {
      call: (endpoint, args = {}) => c.dispatch(endpoint, { args }, ab.signal),
      follow: (endpoint, args = {}) => c.openStream(endpoint, { args }, undefined, ab.signal),
      close: () => c.close()
    };
  };
  t.after(async () => {
    ab.abort();
    await Promise.all(clients.map(c => c.close()));
    await host.close();
  });
  return { connect, host, calls, streams, log };
}

test('Go LAN checks the desktop translation preferences and translates once without logging text', async t => {
  const limits = { maxTextChars: 1000, availableProviders: ['bing'], preferences: { provider: 'bing', targetLanguage: 'zh' } };
  const input = { request: { sessionId: 'demo', text: 'synthetic fragment', provider: 'bing', targetLanguage: 'zh' } };
  const { connect, calls, log } = fixture(t, { dispatch: ep => ({ ok: true, value: ep === 'cotTranslation/limits' ? limits : '模拟结果' }) });
  const c = connect('paired');
  assert.deepEqual(await c.call('cotTranslation/limits'), { ok: true, value: limits });
  assert.deepEqual(await c.call('cotTranslation/translate', input), { ok: true, value: '模拟结果' });
  await assert.rejects(c.follow('cotTranslation/translate', input));
  assert.equal((await c.call('cotTranslation/settings', input)).error.code, 'METHOD_NOT_ALLOWED');
  assert.deepEqual(calls, [
    { endpoint: 'cotTranslation/limits', body: { args: {} } },
    { endpoint: 'cotTranslation/translate', body: { args: input } }
  ]);
  assert.doesNotMatch(JSON.stringify(log), /synthetic fragment|模拟结果/);
});

const stock = { address: { kind: 'session', sessionId: 'chat' }, assistantStream: true,
  maxMessages: 500, turnWindow: { minTurns: 2, minMessages: 50 } };

test('direct Go uses the same mobile opening budget as Relay without losing assistant revisions, explicit history or other watchers', async t => {
  const junk = 'x'.repeat(300000);
  const common = { timeline: { tasks: ['go'] }, plan: ['check'], title: 'Title', inbox: { queue: [] }, userQuestions: ['pending'] };
  const projections = { asOfSeq: 7, values: { ...common, contextTimeline: [junk], systemSections: junk, contextHeaders: junk } };
  const records = [{ type: 'event', event: { type: 'tool/result', seq: 7, data: { text: 'original output' } } }];
  const delta = i => ({ type: 'assistant-stream', frame: { type: 'chunk', attemptId: 'try', revision: i + 4, index: i,
    chunk: { type: i < 8 ? 'reasoning-delta' : 'text-delta', text: `片段${i}`, index: 0 } } });
  const { connect, streams } = fixture(t, { dispatch: ep => ({ ok: true, value: ep === 'session/page' ? { records, hasMore: true } : projections }),
    async *open(ep, body) {
      if (ep === 'session/control') { yield { type: 'baseline', value: { projections: { chat: projections } } }; return; }
      const request = body.args.request;
      yield { type: 'snapshot', cursor: 7, hasMore: true, records, projections, assistantStream: { revision: 3 } };
      if (request.assistantStream) for (let i = 0; i < 20; i++) yield delta(i);
      yield { type: 'event', event: { type: 'assistant/message', seq: 8 } };
    } });
  const c = connect('phone');
  const frames = await Array.fromAsync(await c.follow('session/follow', { request: stock }));
  const ctrl = await Array.fromAsync(await c.follow('session/control'));
  const size = Buffer.byteLength(JSON.stringify([frames, ctrl]));
  t.diagnostic(`Go mobile openings + stream: ${size} B`);
  assert.ok(size < 16384, `desktop payload still on the live mux: ${size} B`);
  assert.deepEqual(streams[0].body.args.request, { ...stock, maxMessages: 12, turnWindow: { minMessages: 6, minTurns: 2 } });
  assert.deepEqual(frames[0], { type: 'snapshot', cursor: 7, hasMore: true, records, projections: { asOfSeq: 7, values: common }, assistantStream: { revision: 3 } });
  assert.deepEqual(ctrl[0].value.projections.chat.values, common);
  assert.deepEqual(frames.slice(1,-1), Array.from({ length: 20 }, (_, i) => delta(i)));
  assert.equal(frames.at(-1).event.seq, 8);
  assert.deepEqual((await c.call('session/projections', { request: { sessionId: 'chat' } })).value.values, common);
  assert.deepEqual((await c.call('session/page', { request: { address: stock.address, throughSeq: 7 } })).value, { records, hasMore: true });
  const passive = { address: stock.address, maxMessages: 1 };
  await Array.fromAsync(await c.follow('session/follow', { request: passive }));
  assert.deepEqual(streams.at(-1).body.args.request, passive);
  assert.equal(stock.maxMessages, 500);
  assert.equal(projections.values.contextHeaders, junk);
});

test('Go live traffic does not repeat the desktop inspector on each step or skip a state watermark', async t => {
  const huge = 'x'.repeat(1500000);
  const keep = [{ key: 'timeline', val: { trees: [1] } }, { key: 'other', val: { allowed: true } },
    { key: 'userQuestions', val: [1] }, { key: 'turnOutline', val: [{ prompt: 'search' }] }];
  const diagnostic = { key: 'contextHeaders', val: huge };
  const first = { type: 'projection', sessionId: 'chat', seq: 5, changes: [...keep, diagnostic, { key: 'systemSections', val: [huge] }, { key: 'contextTimeline', val: huge }] };
  const second = { ...first, seq: 6, changes: [diagnostic] };
  const header = { type: 'event', event: { seq: 7, type: 'request/header', data: { header: { tools: huge, system: huge, model: 'visible' } } } };
  const assistant = { type: 'assistant-stream', frame: { type: 'chunk', revision: 24, chunk: { type: 'text-delta', text: 'keep' } } };
  const { connect } = fixture(t, { async *open(ep) { yield* (ep === 'session/control' ? [first, second] : [header, assistant]); } });
  const c = connect('phone');
  const updates = await Array.fromAsync(await c.follow('session/control'));
  const chat = await Array.fromAsync(await c.follow('session/follow', { request: stock }));
  const bytes = Buffer.byteLength(JSON.stringify([updates, chat]));
  t.diagnostic(`ongoing desktop diagnostics on Go mux: ${bytes} B including visible updates`);
  assert.ok(bytes < 2048, `unneeded desktop updates still ahead of token: ${bytes} B`);
  assert.deepEqual(updates, [{ ...first, changes: keep }, { ...second, changes: [] }]);
  assert.deepEqual(chat, [{ type: 'event', event: { seq: 7, type: 'request/header', data: { header: { model: 'visible' } } } }, assistant]);
  assert.equal(header.event.data.header.tools, huge);
  assert.equal(first.changes.length, 7);
});

test('the same message attachment is readable only after it appeared on this phone in this chat', async t => {
  const { fileURLToPath } = await import('node:url');
  const { stat } = await import('node:fs/promises');
  const path = fileURLToPath(import.meta.url);
  const ref = { name: 'sample.txt', attachmentId: 'sha256:' + 'a'.repeat(64), bytes: (await stat(path)).size };
  const args = { workspaceFileScopeId: 'chat', path: `.dsh-remote-message-file/${ref.attachmentId}/${ref.name}` };
  const { connect, calls } = fixture(t, { attachmentHostPath: candidate => {
    assert.deepEqual(candidate, ref);
    return path;
  }, async *open() {
    yield { type: 'event', event: { seq: 1, type: 'user/message', data: { role: 'user', content: [{ type: 'file', attachment: ref }] } } };
  } });
  const a = connect('first'), b = connect('other');
  const read = (c, options) => c.call('workspaceFiles/read', options);
  assert.equal((await read(a, args)).ok, false);
  await Array.fromAsync(await a.follow('session/follow', { request: stock }));
  assert.equal((await read(a, args)).ok, true);
  assert.equal((await read(a, { ...args, workspaceFileScopeId: 'other' })).ok, false);
  assert.equal((await read(a, { ...args, path })).ok, false);
  assert.equal((await read(b, args)).ok, false);
  assert.equal((await a.call('workspaceFiles/readBytes', { ...args, baseFile: path })).ok, false);
  assert.deepEqual(calls, [{ endpoint: 'workspaceFiles/read', body: { args: { ...args, path } } }]);
});
