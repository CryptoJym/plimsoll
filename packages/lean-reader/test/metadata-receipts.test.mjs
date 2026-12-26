import {test} from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import http from 'node:http';
const reader = await import(new URL('../dist/plimsoll-lean.mjs', import.meta.url).href);
const stamp='2026-10-20T11:12:02.000Z',now=Date.parse(stamp)+120000;
const srcrow=(n)=>({tool:'codex',sessionKey:'seed-'+n,firstSeen:stamp,lastSeen:stamp,gitBranch:null,reposTouched:[],title:null,projectHint:null,folderLabel:null});
async function fixture(t, size=1002) {
 const home=fs.mkdtempSync(path.join(os.tmpdir(),'receipt-test-'));
 t.after(()=>fs.rmSync(home,{recursive:true,force:true}));
 const stateDir=path.join(home,'cache');
 const file=path.join(stateDir,'state.json');
 const log=path.join(home,'.codex/sessions/rollout-test.jsonl');
 const headers={type:'session_meta',timestamp:stamp,payload:{id:'root',creator_account_id:'mock',originator:'test'}};
 fs.mkdirSync(path.dirname(log),{recursive:true});
 fs.writeFileSync(log,JSON.stringify(headers)+'\n');
 const state=reader.emptyState();
 for(let i=0;i<size;i++) state.sessions['codex:seed-'+i]=srcrow(i);
 state.metadataPending=true;
 reader.saveState(file,state);
 const bodies=[], stored=new Map();
 let fail=0;
 const server=http.createServer(async(req,res)=>{
   const buf=[];for await(const c of req)buf.push(c);
   const body=JSON.parse(Buffer.concat(buf).toString());
   bodies.push(body);
   if (fail && !--fail){res.writeHead(503).end();return;}
   for (const row of body.sessions)stored.set(row.sessionKey,row);
   res.setHeader('content-type','application/json');res.end(JSON.stringify({ok:true}));
 });
 await new Promise(r=>server.listen(0,'127.0.0.1',r));
 t.after(()=>new Promise(r=>server.close(r)));
 const credentialsFrom=path.join(home,'fake.json');
 const setTenant=(tenant='00000000-0000-0000-0000-000000000000',key='fake-install')=>{
   fs.writeFileSync(credentialsFrom,JSON.stringify({tenantId:tenant,installKey:key,uploadSigningSecret:'fake-secret',uploadUrl:'http://127.0.0.1:'+server.address().port+'/ingest'}));
 };
 setTenant();let pass=0;
 const config={credentialsFrom,sendVelocity:true,sendEvidence:true};
 const run=async(extra={})=>{
   bodies.length=0;
   return await reader.runPass({home,stateDir,env:{},config,now:now+pass++*600000,...extra});
 };
 let n=0;
 const change=(id='root')=>{
   if(id!=='root')fs.appendFileSync(log,JSON.stringify({...headers,payload:{...headers.payload,id}})+'\n');
   const usage={type:'token_usage_record',timestamp:new Date(Date.parse(stamp)+1000*(++n)).toISOString(),payload:{thread_id:id,session_id:id,response_id:'id'+n,usage:{input_tokens:25,cached_input_tokens:12,output_tokens:4}}};
   fs.appendFileSync(log,JSON.stringify(usage)+'\n');
 };
 const rows=k=>bodies.flatMap(b=>b[k]??[]);
 const mutate=f=>{const s=reader.readState(file);f(s);reader.saveState(file,s)};
 const failAt=n=>{fail=n};
 return {run,change,bodies,rows,read:()=>reader.readState(file),file,stored,setTenant,failAt,mutate,config};
}
test('A new reader sends the full set once, then only changed sessions across fresh loads',async(t)=>{
 const a=await fixture(t);a.change();await a.run();
 assert.equal(a.rows('sessions').length,1003);
 assert.equal(a.bodies.filter(b=>b.sessions.length).length,3);
 a.change(); await a.run();
 assert.equal(a.rows('hours')[0].requests,2);
 assert.equal(a.rows('velocity').length,1);
 assert.deepEqual(a.rows('sessions').map(r=>r.sessionKey),['root']);
 assert.equal(a.stored.size,1003);
 assert.equal(a.stored.get('root').lastSeen,a.rows('sessions')[0].lastSeen);
 assert.equal(a.read().metadataPending,false);
 const raw=fs.readFileSync(a.file,'utf8');
 assert.ok(!raw.includes('fake-secret') && !raw.includes('fake-install'));
});
test('Unknown delivery state or interrupted metadata resends every row',async(t)=>{
 const a=await fixture(t);a.change();await a.run();
 a.change();a.failAt(1);await a.run();
 assert.equal(a.read().lastError,'upload_http_503');
 assert.equal(a.read().metadataPending,true);
 await a.run();assert.equal(a.rows('sessions').length,1003);
 a.change();await a.run();assert.equal(a.rows('sessions').length,1);
 a.change();await a.run({dryRun:true});assert.equal(a.bodies.length,0);
 await a.run();assert.equal(a.rows('sessions').length,1003);
 a.mutate(s=>{s.sessions['codex:seed-0'].projectHint='changed';});
 a.change();await a.run();assert.equal(a.rows('sessions').length,1003);
 assert.equal(a.stored.get('seed-0').projectHint,'changed');
});
test('Target, install, schema options and explicit backfill force full metadata',async(t)=>{
 const a=await fixture(t,2);a.change();await a.run();
 a.setTenant('00000000-0000-0000-0000-000000000001');
 a.change();await a.run();assert.equal(a.rows('sessions').length,3);
 a.setTenant('00000000-0000-0000-0000-000000000001','next-install');
 a.change();await a.run();assert.equal(a.rows('sessions').length,3);
 a.config.sendEvidence=false;a.change();await a.run();assert.equal(a.rows('sessions').length,3);
 a.change();await a.run();assert.equal(a.rows('sessions').length,1);
 a.change();await a.run({command:'backfill',since:'2026-10-20T00:00:00.000Z',until:'2026-10-21T00:00:00.000Z'});
 assert.equal(a.rows('sessions').length,3);
});
test('A failed velocity request leaves the acknowledged metadata independent and its own retry intact',async(t)=>{
 const a=await fixture(t,3);a.change();await a.run();
 a.change();a.failAt(2);await a.run();
 assert.equal(a.read().lastError,'upload_http_503');assert.equal(a.read().metadataPending,false);
 assert.equal(a.rows('sessions').length,1); assert.equal(a.rows('velocity').length,1);
 await a.run(); assert.equal(a.rows('velocity').length,1);assert.equal(a.rows('sessions').length,0);
 a.change();await a.run();assert.equal(a.rows('sessions').length,1);
});
test('Stable metadata does not suppress the independent hourly usage delta',async(t)=>{
 const a=await fixture(t,3);a.change();await a.run();
 a.mutate(s=>{s.pending[Object.keys(s.hours)[0]]=true});
 await a.run();assert.equal(a.rows('sessions').length,0);assert.equal(a.rows('hours').length,1);
});
test('An accepted first chunk followed by failure is retried without gaps',async t=>{
 const a=await fixture(t,1002);a.change();a.failAt(2);await a.run();
 assert.equal(a.stored.size,500);assert.equal(a.read().metadataPending,true);
 await a.run();
 assert.equal(a.rows('sessions').length,1003);assert.equal(a.stored.size,1003);
 assert.equal(a.read().metadataPending,false);a.change();await a.run();assert.equal(a.rows('sessions').length,1);
});
test('Independent seat telemetry and the upload allowlist survive unchanged-row filtering',async t=>{
 const a=await fixture(t,2);a.change();await a.run();
 a.mutate(state=>{
  state.seats.test={tool:'codex',accountKey:'not-a-key',plan:'mock',observedAt:stamp,usedPercent:1,windowMinutes:300,resetsAt:null,creditsBalance:null,private:'DO NOT SEND'};
 });
 a.change();await a.run();assert.equal(a.rows('sessions').length,1);
 assert.equal(a.rows('seats').length,1);
 assert.equal(JSON.stringify(a.bodies).includes('DO NOT SEND'),false);
});
