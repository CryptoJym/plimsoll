import { test } from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { scan, accountKey, makeBatches } from '../dist/plimsoll-lean.mjs';
const {DatabaseSync} = process.getBuiltinModule('node:sqlite');

const slug = 'active-example-test', id = 'claude-' + slug, old = 'prior-source', active = 'current-source';
const historical = accountKey(old), managed = accountKey(active);
const now = Date.parse('2026-12-24T02:00:00Z');
const reply = (s,n) => JSON.stringify({type:'assistant',timestamp:'2026-12-24T01:15:00Z',sessionId:s,
  message:{model:'test',id:'message-'+n,usage:{input_tokens:5,output_tokens:3}}}) + '\n';

function fixture(t) {
  const home = fs.realpathSync(fs.mkdtempSync(path.join(os.tmpdir(),'usage-claude-')));
  t.after(()=>fs.rmSync(home,{recursive:true,force:true}));
  const write=(f,value)=>{fs.mkdirSync(path.dirname(f),{recursive:true});fs.writeFileSync(f,typeof value==='string'?value:JSON.stringify(value))};
  const conf=path.join(home,'.claude-seats',slug);
  const shim=path.join(home,'.t3/providers/claude-launch',slug);
  const shimText='#!/bin/sh\nexec "$HOME/.t3/providers/claude-launch/launch" '+slug+' "$@"\n';
  write(shim,shimText);
  const settings=path.join(home,'.t3/userdata/settings.json');
  const instance={driver:'claudeAgent',enabled:true,displayName:'Claude · active@example.test',config:{binaryPath:shim,homePath:conf,env:{private:'DO-NOT-EXPORT'}}};
  write(settings,{providerInstances:{[id]:instance}});
  write(path.join(home,'.local/state/plimsoll-lean/account-keys.json'),{'active@example.test':managed,'old@example.test':historical});
  write(path.join(conf,'.claude.json'),{oauthAccount:{accountUuid:old,emailAddress:'old@example.test'}});
  const log=path.join(conf,'projects/test/thread.jsonl');write(log,reply('native-a',1));
  const file=path.join(home,'.t3/userdata/statev2.sqlite');
  const db=new DatabaseSync(file);
  db.exec('CREATE TABLE orchestration_v2_projection_provider_threads(thread_id TEXT,provider_instance_id TEXT,payload_json TEXT);CREATE TABLE orchestration_v2_projection_run_attempts(thread_id TEXT, provider_instance_id TEXT);');
  const add=(native='native-a',owner=id,tid='thread-a',attempt=owner)=>{
    db.prepare('INSERT INTO orchestration_v2_projection_provider_threads VALUES(?,?,?)').run(tid,owner,JSON.stringify({nativeThreadRef:{nativeId:native}}));
    if(attempt!=='missing')db.prepare('INSERT INTO orchestration_v2_projection_run_attempts VALUES(?,?)').run(tid,attempt);
  };
  add();db.close();
  const modify=(sql,...values)=>{const db=new DatabaseSync(file);try{db.prepare(sql).run(...values)}finally{db.close()}};
  const opts=(state)=>({home,env:{},since:'2026-12-24T00:00:00Z',until:'2026-12-24T02:00:00Z',now,state,backfill:!state});
  const run=state=>scan(opts(state));
  return {home,conf,log,shim,instance,settings,write,file,modify,run,shimText};
}

test('A managed T3 token and matching native attempts override stale local folder metadata only on that session',t=>{
  const {log,run,file}=fixture(t);
  fs.appendFileSync(log,reply('local',2)+reply('native-a',3)+reply('native-a',3));
  const before=fs.readFileSync(file);
  const r=run();assert.equal(r.rows.length,2);
  const bySession=Object.fromEntries(r.rows.map(x=>[x.sessionKey,[x.accountKey,x.requests,x.output]]));
  assert.deepEqual(bySession,{'native-a':[managed,2,6],local:[historical,1,3]});
  for(const v of Object.values(r.state.velocity))assert.equal(v.accountKey,v.sessionKey==='native-a'?managed:historical);
  const pending=JSON.stringify(makeBatches(r.state,'test',now));
  for(const s of ['DO-NOT-EXPORT',old,active,slug,'active@example.test','old@example.test','thread-a'])assert.equal(pending.includes(s),false);
  assert.deepEqual(fs.readFileSync(file),before);
});
test('A checkpoint append changes new rows only, and reading it again adds no usage',t=>{
  const {log,run,file}=fixture(t);
  fs.renameSync(file,file+'.copy');const r=run();assert.equal(r.rows[0].accountKey,historical);
  fs.renameSync(file+'.copy',file);fs.appendFileSync(log,reply('native-a',2));
  const second=run(JSON.parse(JSON.stringify(r.state)));
  const check=r=>assert.deepEqual(Object.fromEntries(Object.values(r.state.hours).map(x=>[x.accountKey,x.requests])),{[historical]:1,[managed]:1});
  check(second);check(run(JSON.parse(JSON.stringify(second.state))));
});
for(const [name,fn] of [
 ['unavailable database',({file})=>fs.unlinkSync(file)],
 ['unavailable cache',({home})=>fs.unlinkSync(path.join(home,'.local/state/plimsoll-lean/account-keys.json'))],
 ['two accounts on the same thread',({modify})=>modify('INSERT INTO orchestration_v2_projection_run_attempts VALUES(?,?)','thread-a','other')],
 ['no attempts',({modify})=>modify('DELETE FROM orchestration_v2_projection_run_attempts')],
 ['missing attempt account',({modify})=>modify('UPDATE orchestration_v2_projection_run_attempts SET provider_instance_id = NULL')],
 ['reused session',({modify})=>modify('INSERT INTO orchestration_v2_projection_provider_threads SELECT ?,?,payload_json FROM orchestration_v2_projection_provider_threads','thread-b','other')],
 ['different native reference',({modify})=>modify('UPDATE orchestration_v2_projection_provider_threads SET payload_json=?',JSON.stringify({nativeThreadRef:{nativeId:'other'}}))],
 ['changed login wrapper',({shim,write,shimText})=>write(shim,shimText.replace(slug,'another'))],
 ['additional shell line',({shim,write,shimText})=>write(shim,'echo altered\n'+shimText)],
 ['mismatched profile folder',({instance,settings,write})=>{instance.config.homePath+='.other';write(settings,{providerInstances:{[id]:instance}})}],
 ['detached wrapper',({instance,settings,write})=>{instance.config.binaryPath+='.other';write(settings,{providerInstances:{[id]:instance}})}],
 ['unrelated driver',({instance,settings,write})=>{instance.driver='other';write(settings,{providerInstances:{[id]:instance}})}],
 ['disabled profile',({instance,settings,write})=>{instance.enabled=false;write(settings,{providerInstances:{[id]:instance}})}],
 ['malformed settings',({settings,write})=>write(settings,'{')],
 ['broken database',({file,write})=>write(file,'old')]
])test('Original account rules still apply with '+name,t=>{
 const f=fixture(t);fn(f);const r=f.run();assert.equal(r.rows.length,1);assert.equal(r.rows[0].accountKey,historical);
 if(name==='unavailable database')assert.equal(fs.existsSync(f.file),false);
});
test('Unrelated direct Claude work under the default profile retains its own account',t=>{
 const {home,log,write,run}=fixture(t);fs.unlinkSync(log);
 write(path.join(home,'.claude.json'),{oauthAccount:{accountUuid:old,emailAddress:'old@example.test'}});
 write(path.join(home,'.claude/projects/test/thread.jsonl'),reply('native-a',4));
 assert.equal(run().rows[0].accountKey,historical);
});
test('An unchanged T3 file keeps its resolved context across a later idle scan',t=>{
 const {log,run}=fixture(t);
 const a=run();assert.equal(a.state.files[log].context.account,managed);
 const b=run(JSON.parse(JSON.stringify(a.state)));
 assert.equal(b.state.files[log].context.account,managed);
 assert.deepEqual(b.state.hours,a.state.hours);
 const c=run(JSON.parse(JSON.stringify(b.state)));
 assert.equal(c.state.files[log].context.account,managed);
 assert.equal(Object.values(c.state.hours).reduce((n,r)=>n+r.requests,0),1);
});
test('Mixed account evidence added during an idle interval applies to the next append only',t=>{
 const {log,run,modify}=fixture(t);
 const a=run();assert.equal(a.state.files[log].context.account,managed);
 modify('INSERT INTO orchestration_v2_projection_run_attempts VALUES(?,?)','thread-a','other');
 fs.appendFileSync(log,reply('native-a',3));
 const b=run(JSON.parse(JSON.stringify(a.state)));
 assert.equal(b.state.files[log].context.account,historical);
 assert.deepEqual(Object.fromEntries(Object.values(b.state.hours).map(x=>[x.accountKey,x.requests])),{[historical]:1,[managed]:1});
});
