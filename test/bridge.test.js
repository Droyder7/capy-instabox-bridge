import test from 'node:test';
import assert from 'node:assert/strict';
import {mkdtempSync,rmSync,readFileSync,symlinkSync,writeFileSync} from 'node:fs';
import {tmpdir} from 'node:os';
import {join} from 'node:path';
import {once} from 'node:events';
import {spawn,spawnSync} from 'node:child_process';
import {createServer} from 'node:http';
import {fileURLToPath} from 'node:url';
import {setTimeout as wait} from 'node:timers/promises';
import {config} from '../src/bridge.js';
import {state} from '../src/state.js';
import {observer,Watcher} from '../src/watch.js';
import {Lease} from '../src/lease.js';
import {frames,clients,HttpError} from '../src/api.js';
const MID='m_'+'a'.repeat(26), fixture={CAPY_API_KEY:'dummy_capy',INSTABOX_API_KEY:'dummy_local',INSTABOX_MACHINE_ID:MID};
function temp(t){const dir=mkdtempSync(join(tmpdir(),'bridge-test-'));t.after(()=>rmSync(dir,{recursive:true,force:true}));return dir}
const drain=async l=>{while(l.running)await l.running};
function leaseTest(t,m={},cfg={},fail=null){
  let now=Date.now(),reads=0;const ops=[];
  const api={machine:async()=>{reads++;return {state:'running',maxRunMinutes:120,...m}},
   put:async()=>{ops.push('put');if(fail)throw fail},drop:async()=>{ops.push('drop')},resume:async()=>{ops.push('resume')}};
  const l=new Lease(api,{dry:false,manual:false,...cfg},()=>{},()=>now);
  t.after(()=>l.stop());
  return {l,ops,advance:d=>{now+=d},reads:()=>reads};
}
test('live requires explicit single-execution-device confirmation; manual stays separate',()=>{
  assert.equal(config(fixture).dry,true);assert.throws(()=>config({...fixture,BRIDGE_LIVE:'true'}));
  assert.equal(config({...fixture,ONLY_INSTABOX_CONFIRMED:'true',BRIDGE_LIVE:'true'}).manual,false);
  assert.throws(()=>config({...fixture,MAX_STREAMS:'0'}));assert.throws(()=>config({...fixture,INSTABOX_MACHINE_ID:'../other'}));
});
test('baseline snapshot and stale transcript do not constitute a wake; dedup persists across restart',t=>{
  const path=temp(t),started=Date.now(),w=[],s=state(path),l={pulse:id=>w.push(id),finish:()=>{}};
  const status=v=>({event:'status',value:{threadId:'t',status:v}});
  const msg=(id,delta,source='user')=>({event:'transcript',id:'cursor-'+id,value:{id,source,createdAt:new Date(started+delta).toISOString(),text:'do-not-store'}});
  const fn=observer('t',s,l,started,()=>started+5);
  fn(status('working'));fn(msg('old',-10000));fn(status('waiting'));fn(status('waiting'));fn(msg('bot',1,'assistant'));
  assert.equal(w.length,0);fn(msg('new',1));fn(msg('new',1));assert.equal(w.length,1);
  const s2=state(path);const f2=observer('t',s2,l,started,()=>started+10);
  f2(status('idle'));f2(msg('new',1));assert.equal(w.length,1);f2(status('working'));assert.equal(w.length,2);
  assert.equal(s2.get('t').cursor,'cursor-new');assert.ok(!readFileSync(join(path,'cursor.json'),'utf8').includes('do-not-store'));
});
test('two threads share a single lease; only the last idle releases',async t=>{
  const {l,ops,advance}=leaseTest(t);
  l.pulse('a');l.pulse('b');await drain(l);assert.deepEqual(ops,['put']);
  advance(120001);l.kick();await drain(l);assert.deepEqual(ops,['put','put']);
  l.finish('a');await drain(l);assert.deepEqual(ops,['put','put']);l.finish('b');await drain(l);assert.deepEqual(ops,['put','put','drop']);
});
test('natural idle wake uses just the activity lease',async t=>{
  const {l,ops}=leaseTest(t,{state:'suspended',autoSuspendedAt:new Date().toISOString()});l.pulse('a');await drain(l);assert.deepEqual(ops,['put']);
});
test('manual suspend, stop, transition, disabled max-run and cooldown cannot be revived by default',async t=>{
  for(const m of [{state:'suspended'},{state:'stopped'},{state:'running',desiredState:'suspended'},{maxRunMinutes:0},{cooldownUntil:new Date(Date.now()+900000).toISOString()}]){
    const {l,ops}=leaseTest(t,m);l.pulse('a');await drain(l);assert.deepEqual(ops,[]);assert.equal(l.work.size,0);
  }
});
test('explicit manual opt-in still honors cooldown and sends resume only once',async t=>{
  const {l,ops,advance}=leaseTest(t,{state:'suspended'},{manual:true});l.pulse('a');await drain(l);
  advance(3000);l.kick();await drain(l);assert.deepEqual(ops,['resume']);
  const other=leaseTest(t,{state:'suspended',cooldownUntil:new Date(Date.now()+5000).toISOString()},{manual:true});other.l.pulse('a');await drain(other.l);
  assert.deepEqual(other.ops,[]);
});
test('hard cooldown/rate limit backs off; stale sends are not retried',async t=>{
  for(const err of [new HttpError(409,150000,'machine_cooldown'),new HttpError(429,90000)]){
    const {l,ops,advance}=leaseTest(t,{}, {},err);l.pulse('a');await drain(l);advance(4000);l.kick();await drain(l);advance(180000);l.kick();await drain(l);
    assert.deepEqual(ops,['put']);assert.equal(l.work.size,0);
  }
});
test('disconnect lets the held lease expire; dry-run never calls InstaBox',async t=>{
  const x=leaseTest(t);x.l.pulse('t');await drain(x.l);x.l.finish('t',true);await drain(x.l);assert.deepEqual(x.ops,['put']);
  const d=leaseTest(t,{}, {dry:true});d.l.pulse('t');await drain(d.l);d.l.finish('t');await drain(d.l);assert.deepEqual(d.ops,[]);assert.equal(d.reads(),0);
});
test('SSE respects chunk boundaries, CRLF, unicode, heartbeat, and incomplete records',async()=>{
  const data=Buffer.from(': ok\r\nevent: heartbeat\r\ndata: {}\r\n\r\nid: c\r\nevent: transcript\r\ndata: {"id":"m",\r\ndata: "text":"café"}\r\n\r\nevent: status\ndata: {"unfinished":true}');
  const chunks=(async function*(){for(let i=0;i<data.length;i+=3)yield data.subarray(i,i+3)})();
  const out=[];for await(const f of frames(chunks))out.push(f);
  assert.deepEqual(out,[{event:'transcript',id:'c',value:{id:'m',text:'café'}}]);
});
test('discovery paginates, skips archived, respects explicit IDs & capacity',async()=>{
  const visits=[];const pages=[{items:[{id:'arch',archived:true},{id:'a'}],cursor:'next'},{items:[{id:'b'},{id:'c'}],cursor:null}];
  const w=new Watcher({threads:async(c)=>{visits.push(c);return pages[visits.length-1]}},{},{work:new Map()}, {ids:new Set(['b']),max:1},()=>{});
  w.listen=async()=>{};await w.refresh();assert.deepEqual(visits,[null,'next']);assert.deepEqual([...w.selected],['b']);w.stop();
});
test('HTTP client sends credentials only to fixed matching origin; no redirects, cursors, Retry-After',async()=>{
  const calls=[];const fetcher=async(u,o)=>{calls.push([u,o]);if(u.endsWith('/stream'))return new Response('event: heartbeat\ndata: {}\n\n',{headers:{'content-type':'text/event-stream'}});
    if(u.includes('activity-leases'))return new Response('{"code":"machine_cooldown"}',{status:409,headers:{'retry-after':'77'}});return Response.json({items:[],cursor:null})};
  const api=clients(config(fixture),fetcher);await api.threads(null);const body=await api.stream('t','clean-cursor',AbortSignal.timeout(1000));await body.cancel();
  await assert.rejects(api.put(),e=>e.retry===77000&&e.code==='machine_cooldown');
  assert.throws(()=>api.stream('../x','',undefined));assert.ok(calls.every(([,o])=>o.redirect==='error'));
  assert.equal(calls[1][1].headers['Last-Event-ID'],'clean-cursor');assert.equal(calls[0][1].headers['X-API-Key'],undefined);assert.equal(calls[2][1].headers.Authorization,undefined);
});

function symlinkEntry(t){
  const dir=temp(t),release=join(dir,'release');
  symlinkSync(fileURLToPath(new URL('../',import.meta.url)),release,'dir');
  return join(release,'src','main.js');
}
test('a symlink launch with missing credentials logs a startup failure instead of exiting silently',t=>{
  const child=spawnSync(process.execPath,[symlinkEntry(t)],{env:{},encoding:'utf8',timeout:2000});
  assert.equal(child.status,1);assert.match(child.stderr,/Bridge did not start/);
});

// Exercise the actual CLI, using test-only Node preload to route fixed vendor hosts
// exclusively to loopback. No external DNS, real secrets, messages, or machine calls.
for(const wrapped of [false,true])
test('CLI '+(wrapped?'through supervisor import and symlink':'direct')+': fresh event, timely wake, finish and lease release', {timeout:15000},async t=>{
  const dir=temp(t);let stream;const operations=[],headers=[];let firstLeaseTime=0;
  const server=createServer((req,res)=>{
    const path=req.url.split('?')[0];headers.push(req.headers);
    if(path==='/api/v1/threads'){res.setHeader('content-type','application/json');return res.end(JSON.stringify({items:[{id:'jam_test',status:'idle'}],cursor:null}))}
    if(path.endsWith('/stream')){stream=res;res.writeHead(200,{'Content-Type':'text/event-stream'});return res.write('event: status\ndata: {"threadId":"jam_test","status":"idle"}\n\n')}
    if(path==='/v1/machines/'+MID&&req.method==='GET'){return res.end(JSON.stringify({state:'suspended',autoSuspendedAt:new Date().toISOString(),maxRunMinutes:120}))}
    if(path==='/v1/machines/'+MID+'/activity-leases/capy-bridge'){
      operations.push(req.method);
      if(req.method==='PUT'){firstLeaseTime=Date.now();let b='';req.on('data',c=>{b+=c});req.on('end',()=>{if(JSON.parse(b).ttlSeconds!==300)return res.writeHead(400).end();res.writeHead(204).end()});return}
      if(req.method==='DELETE')return res.writeHead(204).end();
    }
    return res.writeHead(404).end();
  });
  server.listen(0,'127.0.0.1');await once(server,'listening');t.after(()=>{server.closeAllConnections();server.close()});
  let launch=['src/main.js'];
  if(wrapped){
    const wrapper=join(dir,'supervisor.mjs');
    writeFileSync(wrapper,"import {pathToFileURL} from 'node:url'; await import(pathToFileURL(process.argv[2]).href);");
    launch=[wrapper,symlinkEntry(t)];
  }
  const child=spawn(process.execPath,['--import',new URL('./local-fetch.mjs',import.meta.url).href,...launch],{env:{...process.env,...fixture,BRIDGE_STATE_DIR:dir,BRIDGE_LIVE:'true',ONLY_INSTABOX_CONFIRMED:'true',CAPY_THREAD_IDS:'jam_test',BRIDGE_TEST_PORT:String(server.address().port)},stdio:['ignore','pipe','pipe']});
  t.after(()=>child.kill('SIGKILL'));let output='';child.stdout.on('data',c=>{output+=c});child.stderr.on('data',c=>{output+=c});
  const until=async(pred)=>{for(let i=0;i<300&&!pred();i++)await wait(10);assert.ok(pred(),output)};
  await until(()=>stream);await wait(50);assert.deepEqual(operations,[]);assert.match(output,/live_start/);assert.match(output,/watching/);
  const start=Date.now(),marker='secret-fixture-never-log';
  stream.write('id: row-user\nevent: transcript\ndata: '+JSON.stringify({id:'newmsg',source:'user',text:marker,createdAt:new Date().toISOString()})+'\n\n');
  stream.write('event: status\ndata: {"threadId":"jam_test","status":"working"}\n\n');
  await until(()=>firstLeaseTime);assert.ok(firstLeaseTime-start<2000,'fixture wake took too long');
  // Simulated Dock resumes the original pending command; this is not a live behavior assertion.
  stream.write('id: row-tool\nevent: transcript\ndata: {"id":"tool","source":"tool","text":"hostname"}\n\n');
  stream.write('event: status\ndata: {"threadId":"jam_test","status":"idle"}\n\n');
  await until(()=>operations.includes('DELETE'));assert.deepEqual(operations,['PUT','DELETE']);
  assert.ok(!output.includes(marker)&&!output.includes(fixture.CAPY_API_KEY));assert.ok(!readFileSync(join(dir,'cursor.json'),'utf8').includes(marker));
  const done=once(child,'exit');child.kill('SIGTERM');assert.equal((await done)[0],0);
});


test('new message without working confirmation never renews forever',async t=>{
  const {l,ops,advance}=leaseTest(t);l.pulse('a',false);await drain(l);
  advance(61000);l.kick();await drain(l);assert.deepEqual(ops,['put','drop']);assert.equal(l.work.size,0);
});
test('an in-flight wake followed by completion drops lease as soon as PUT returns',async t=>{
  let release,entered;const pending=new Promise(r=>{release=r}),ready=new Promise(r=>{entered=r});const ops=[];
  const l=new Lease({machine:async()=>({state:'running'}),put:async()=>{ops.push('put');entered();await pending},drop:async()=>ops.push('drop')},{dry:false});
  t.after(()=>l.stop());l.pulse('a');await ready;l.finish('a');release();await drain(l);assert.deepEqual(ops,['put','drop']);
});
test('active slot priority does not hide another non-archived idle thread',async()=>{
  const work=new Map([['a',{since:Date.now(),confirmed:false}]]), selected=[];
  const w=new Watcher({threads:async()=>({items:[{id:'a',status:'working'},{id:'b',status:'idle'},{id:'c',archived:true}],cursor:null})},{},{work}, {ids:new Set(),max:2},()=>{});
  w.listen=async id=>{selected.push(id)};await w.refresh();assert.deepEqual(selected,['a','b']);w.stop();
});
