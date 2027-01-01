import test from 'node:test';
import assert from 'node:assert/strict';
import {mkdtemp, mkdir, writeFile, rm, symlink, realpath} from 'node:fs/promises';
import {join,parse} from 'node:path';
import {HostPluginRuntime, resolveConfig} from '../dist/index.js';

test('desktop-only grants enable scoped document reads on both transports, persist and revoke',async t=>{
  const dir=await mkdtemp(join(await realpath(process.cwd()),'read-fixture-'));
  t.after(()=>rm(dir,{recursive:true,force:true}));
  const cwd=join(dir,'work'), docs=join(dir,'docs'), other=join(dir,'docs-other');
  for(const folder of [cwd,docs,other]) await mkdir(folder);
  const file=join(docs,'示例.md');
  for(const target of [file,join(cwd,'inside.md'),join(other,'outside.md'),join(docs,'.env'),join(docs,'credentials.json'),join(docs,'key.pem')]) await writeFile(target,'fixture');
  await symlink(other,join(docs,'linked'),'junction');
  const cfg=resolveConfig({},{});delete cfg.serverUrl;
  const calls=[];
  const gateway={supportsCarrier:true,createPeer(){return {supportsCarrier:true,peer:{id:1,principal:{kind:'owner'},signal:new AbortController().signal,interactions:'answer'},async dispatch(ep,body){if(ep==='session/list')return {ok:true,value:{items:[{sessionId:'demo',cwd}]}};calls.push(body.args);return {ok:true,value:true}},failure(){return {code:'gateway/internal'}},async dispose(){}}}};
  const make=()=>{const h=new HostPluginRuntime(cfg,{directory:dir,isTrusted:()=>true},{info(){},debug(){},warn(){}},gateway);h.harnessVersion='0.4.0-rc.2';h.attachGoLan();t.after(()=>h.close());return h};
  const h=make(), phone=h.createGoLanCarrier('mobile');t.after(()=>phone.close());
  const signal=new AbortController().signal;
  const read=(target,ep='workspaceFiles/read')=>phone.dispatch(ep,{args:{workspaceFileScopeId:'demo',...target}},signal);
  let reply;
  await h.connections.accept({security:{protocol:'Noise_IK_25519_ChaChaPoly_SHA256',connectionId:'test',membershipId:'test'},peerDeviceId:'fixture',mode:'Relay',tunnel:{peer:{name:'DSH App (HarmonyOS)'}},onMessage(){return ()=>{}},async close(){},async sendEncoded(m){reply=m.payload}});
  const relay=async()=>{await h.connections.handle(h.connections.active.get('test'),{id:'one',type:'rpc.request',payload:{method:'harness.remote.call',params:{endpoint:'workspaceFiles/stat',payload:{args:{workspaceFileScopeId:'demo',path:file}}}}});return reply.result?.ok===true};
  assert.equal((await read({path:file})).ok,false);assert.equal(await relay(),false);
  assert.equal((await read({path:docs},'goLan.addRoot')).ok,false);
  assert.deepEqual(await h.goLanControl('roots',{}),{roots:[]});
  await assert.rejects(h.goLanControl('addRoot',{path:parse(dir).root}));
  await h.goLanControl('addRoot',{path:docs});
  assert.deepEqual((await make().goLanControl('roots',{})).roots,[docs]);
  assert.equal(await relay(),true);
  for(const target of [{path:file},{location:{path:file}},{path:file.replaceAll('\\','/')}]){
    assert.equal((await read(target)).ok,true);assert.deepEqual(calls.at(-1),{workspaceFileScopeId:'demo',location:{path:file}});
  }
  assert.equal((await read({path:'inside.md'})).ok,true);assert.equal(calls.at(-1).location.path,join(cwd,'inside.md'));
  for(const ep of ['workspaceFiles/readBytes','officeKit/render','officeToPdf/render'])assert.equal((await read({path:file},ep)).ok,true,ep);
  const n=calls.length;
  for(const path of [join(other,'outside.md'),join(docs,'linked','outside.md'),join(docs,'.env'),join(docs,'key.pem'),join(docs,'credentials.json'),docs+'/../docs/示例.md'])assert.equal((await read({path})).ok,false);
  for(const target of [{path:file,location:{path:file}},{location:{path:file,hostId:'other'}}])assert.equal((await read(target)).ok,false);
  assert.equal((await read({path:docs},'workspaceFiles/list')).ok,false);
  assert.equal(calls.length,n);
  h.harnessVersion='0.3.0-rc.5';const legacy=h.createGoLanCarrier('legacy');t.after(()=>legacy.close());
  assert.equal((await legacy.dispatch('workspaceFiles/read',{args:{workspaceFileScopeId:'demo',path:file}},signal)).ok,true);assert.equal(calls.at(-1).path,file);
  await h.goLanControl('removeRoot',{path:docs});assert.equal((await read({path:file})).ok,false);assert.equal(await relay(),false);
});
