import { test } from 'node:test';
import assert from 'node:assert/strict';
import { HostPluginRuntime, resolveConfig, HARNESS_REMOTE_ALLOWLIST, HarnessRemoteBridge } from '../dist/index.js';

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
      async open(endpoint, body, sig, uplink) {
        streams.push({ endpoint, body });
        return open(endpoint, body, sig, uplink);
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
      follow: (endpoint, args = {}, uplink) => c.openStream(endpoint, { args }, uplink, ab.signal),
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
  assert.deepEqual(calls.filter(c => c.endpoint !== 'session/list'), [{ endpoint: 'workspaceFiles/read', body: { args: { ...args, path } } }]);
});

test('every base Remote endpoint enters the shared bridge via the expected Go transport shape', async t => {
  // Stop at the public bridge boundary. No commands, services or real writes.
  const routes = new Set(['$events','claudeCodeMods/watchBand','cuaAccess/sessionApps','deviceHub/presence',
    'dsBot/feed','job/follow','job/list','mcpManager/watch','officeKit/generation','officeToPdf/generation',
    'remoteAccess/follow','session/control','session/follow','sessionAutoResume/watch','sessionStatus/follow',
    'speech/follow','toolResults/watch','userQuestions/attachWait','userQuestions/watchTimeout',
    'workspace/follow','workspaceFiles/changes']);
  const {connect}=fixture(t);
  const c=connect('paired');
  const seen=[];
  t.mock.method(HarnessRemoteBridge.prototype,'call',async ({endpoint})=>{seen.push(endpoint);return {ok:true};});
  t.mock.method(HarnessRemoteBridge.prototype,'openStream',async ({endpoint})=>{seen.push(endpoint);});
  for(const ep of new Set(HARNESS_REMOTE_ALLOWLIST)) {
    if(routes.has(ep)) await (await c.follow(ep)).cancel();
    else assert.equal((await c.call(ep)).ok,true,ep);
  }
  assert.deepEqual(seen,[...new Set(HARNESS_REMOTE_ALLOWLIST)]);
  t.diagnostic(`${seen.length} unique Remote endpoints entered the common bridge`);
});

test('Go duplex terminal requires the owning device and enabled Host for every input', async t => {
  const {host,connect,streams} = fixture(t,{async *open(ep,body,sig,up) {
    for await (const v of up) yield {type:'ack',sequence:v.sequence};
  }});
  const a = connect('A'), b = connect('B'), target = {agentId:'demo',id:'console'};
  const attach = c => c.follow('terminal/attach', target, [{type:'resize',sequence:1,rows:25,cols:80}]);
  host.setTerminalEnabled(false);
  await assert.rejects(attach(a));
  host.setTerminalEnabled(true);
  await assert.rejects(attach(a));
  assert.equal((await a.call('terminal/create',{agentId:'demo',request:{id:'console'}})).ok,true);
  await assert.rejects(attach(b));
  assert.deepEqual(await Array.fromAsync(await attach(a)),[{type:'ack',sequence:1}]);
  assert.deepEqual(streams.map(s=>s.endpoint),['terminal/attach']);
  host.setTerminalEnabled(false);
  await assert.rejects(attach(a));
});

test('all Remote goal operations and authenticated business requests reach the host once; conflicts survive', async t => {
  const conflict = { ok: false, error: { code: 'goal_conflict', message: 'revision changed', details: {} } };
  const { connect, calls, host } = fixture(t, { dispatch: (ep, body) => body.args.ref?.revision === 2 ? conflict : { ok:true, value:ep } });
  host.harnessVersion = '0.4.0-rc.2';
  for (const id of ['existing','new']) {
    const c = connect(id);
    const args = {agentId:'test',ref:{id:'test',revision:3}};
    for (const ep of ['goals/resume','goals/get','goals/create','goals/edit','goals/complete','goals/pause','goals/clear','schedule/catalog','credentials/set','speech/catalog','sessionAutoResume/decide','subagents/prompt','workspace/rename','llm/listProviders']) {
      const n = calls.length;
      assert.deepEqual(await c.call(ep,args),{ok:true,value:ep},ep);
      assert.deepEqual(calls.slice(n),[{endpoint:ep,body:{args}}]);
    }
    assert.deepEqual(await c.call('goals/resume',{...args,ref:{id:'test',revision:2}}),conflict);
    for (const ep of ['settings/update','settings/replace','settings/mutate']) assert.equal((await c.call(ep,{ns:'ds-harness-remote'})).ok,false);
    await assert.rejects(c.follow('goals/resume',args));
    await c.close();
    assert.equal((await c.call('goals/resume',args)).ok,false);
  }
});
