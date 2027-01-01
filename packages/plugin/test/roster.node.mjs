import {test} from 'node:test';
import assert from 'node:assert/strict';
import {HostPluginRuntime, resolveConfig} from '../dist/index.js';

async function fixture(t,items) {
  const cfg=resolveConfig({},{});delete cfg.serverUrl;
  let edge, reply, scans=0;
  const gateway={supportsCarrier:true,createPeer(){return {
    supportsCarrier:true,peer:{id:1,principal:{kind:'owner'},signal:new AbortController().signal,interactions:'answer'},
    async dispatch(ep){assert.equal(ep,'session/list');scans++;return {ok:true,value:{items:items.slice()}}},
    async *open(ep){assert.equal(ep,'$events');yield {type:'ready',clientId:'phone'};yield* edge},async dispose(){}
  }}};
  const host=new HostPluginRuntime(cfg,{isTrusted:()=>true},{info(){},warn(){},debug(){}},gateway);
  host.harnessVersion='0.4.0-rc.2';host.sessionListCache.readArchivedSessionIds=()=>['archived'];
  const phone=host.createGoLanCarrier('test');t.after(async()=>{await phone.close();await host.close()});
  await host.connections.accept({security:{protocol:'Noise_IK_25519_ChaChaPoly_SHA256',connectionId:'demo',membershipId:'test'},peerDeviceId:'demo',mode:'Relay',tunnel:{peer:{name:'DSH App (HarmonyOS)'}},onMessage(){return ()=>{}},async close(){},async sendEncoded(m){reply=m.payload.result}});
  const payload={args:{_request:{}}};const signal=new AbortController().signal;
  return {lan:async()=> (await phone.dispatch('session/list',payload,signal)).value.items,
    async relay(archivedFilter='all'){
      await host.connections.handle(host.connections.active.get('demo'),{id:'read',type:'rpc.request',payload:{method:'harness.remote.call',params:{endpoint:'session/list',payload,archivedFilter}}});return reply.value.items;
    },async status(id,running){edge=[{type:'emit',event:'api-session/status',args:[id,running]}];
      const events=await Array.fromAsync(await phone.openStream('$events',{args:{}},undefined,signal));assert.deepEqual(events.at(-1),edge[0]);},scans:()=>scans};
}
const roots=n=>Array.from({length:n},(_,i)=>({sessionId:`root${i}`,updatedAt:i}));
const child=(id,parent,running,updatedAt)=>({sessionId:id,parentSessionId:parent,origin:'subagent',running,updatedAt,agentAvailable:true,
  projections:{kind:'sequenced',asOfSeq:7,values:{subagent:{name:id},subagentTiming:{lastTurnCompleted:true},turnOutline:[{prompt:'x'.repeat(8000)}]}}});
test('oversized mobile rosters retain running descendants on both links and refresh on stop/start',async t=>{
  const rows=[...roots(1100),...Array.from({length:2100},(_,i)=>child(`child${i}`,'root0',false,i)),child('live','child0',true,-1)];
  const f=await fixture(t,rows);
  const list=await f.lan();assert.equal(list.find(x=>x.sessionId==='live')?.running,true);
  assert.ok(list.some(x=>x.sessionId==='child0'));assert.equal(list.filter(x=>!x.origin).length,1100);
  const recent=list.find(x=>x.sessionId==='child2099');assert.equal(recent.projections.values.subagentTiming.lastTurnCompleted,true);
  assert.equal(recent.projections.values.turnOutline,undefined);assert.equal(rows[1100].projections.values.turnOutline.length,1);
  assert.equal(new Set(list.map(r=>r.sessionId)).size,list.length);assert.ok(list.length<=2048);
  const relay=await f.relay();assert.equal(f.scans(),1);
  const size=rows=>Buffer.byteLength(JSON.stringify(rows.filter(r=>r.origin)));
  assert.ok(size(relay)<=65536 && size(list)>65536);
  assert.deepEqual(relay,list.slice(0,relay.length));
  assert.ok(relay.some(r=>r.sessionId==='live' && r.running));
  assert.ok(relay.some(r=>r.sessionId==='child0'));
  assert.deepEqual(await f.lan(),list);
  t.diagnostic(`relay summaries: ${size(relay)} bytes`);
  const bytes=Buffer.byteLength(JSON.stringify(list.filter(r=>r.origin)));assert.ok(bytes<550000);t.diagnostic(`child summaries: ${bytes} bytes`);
  for(const running of [false,true]){
    rows[rows.length-1]=child('live','child0',running,9000);await f.status('live',running);
    for(const read of [f.relay,f.lan])assert.equal((await read()).find(r=>r.sessionId==='live')?.running,running);
  }
  assert.equal(f.scans(),3);
});
test('relay-first shared scan retains oversized live chains and independent LAN history',async t=>{
  const rows=[...roots(500),...Array.from({length:2000},(_,i)=>({...child(`h${i}`,'root0',false,i),cwd:'a'.repeat(200)}))];
  const f=await fixture(t,rows);
  const [relay,lan]=await Promise.all([f.relay(),f.lan()]);
  assert.ok(relay.length>500 && relay.length<lan.length);assert.equal(f.scans(),1);
  assert.deepEqual(await f.relay(),relay);
  for(let i=0;i<4;i++)rows.push({...child('live'+i,'root0',true,0),title:'x'.repeat(20000)});
  await f.status('live0',true);
  const next=await f.relay();assert.equal(next.filter(r=>r.running).length,4);
  assert.equal(next.length,504);
});
test('live chain outranks newer roots at overflow and active filter cannot resurrect archived children',async t=>{
  const rows=[...roots(2100),child('middle','root0',false,0),child('running','middle',true,0),{sessionId:'archived'},child('hidden','archived',true,1)];
  const f=await fixture(t,rows);const list=await f.relay('active');assert.equal(list.length,2048);
  for(const key of ['middle','root0','running'])assert.ok(list.some(r=>r.sessionId===key),key);
  assert.ok(!list.some(r=>['archived','hidden'].includes(r.sessionId)));
});
for(const size of [2048,2049])test(`child state survives ${size} rows`,async t=>{
  const rows=[...roots(size-1),child('active','root0',true,0)];const f=await fixture(t,rows);
  const list=await f.lan();assert.equal(list.find(r=>r.sessionId==='active')?.running,true);
  if(size===2048)assert.deepEqual(list,rows);
});
