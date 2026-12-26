import { test } from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';

const reader = await import(new URL('../dist/plimsoll-lean.mjs', import.meta.url).href);
const stamp = '2026-10-20T11:12:13Z', until = '2026-10-21T00:00:00Z';
const opts = (home, state) => ({ home, env: {}, since: '2026-10-20T00:00:00Z', until, now: Date.parse(until),
  backfill: !state, state, config: { sendEvidence: true } });
const header = (id, parent, seat, extra = {}) => ({ type: 'session_meta', timestamp: stamp,
  payload: { id, parent_thread_id: parent, creator_account_id: seat, originator: id + '-source', ...extra } });
const usage = (response, thread = 'child', root = 'parent') => ({ type: 'token_usage_record', timestamp: stamp, payload: {
  thread_id: thread, session_id: root, response_id: response, usage: { input_tokens: 33, output_tokens: 22, cached_input_tokens: 7 } } });
const child = header('child', 'parent', 'child-seat'), parent = header('parent', undefined, 'parent-seat');
const encode = records => records.map(x => JSON.stringify(x) + '\n').join('');
function fixture(t, records) {
  const home = fs.mkdtempSync(path.join(os.tmpdir(), 'lean-lineage-'));
  t.after(() => fs.rmSync(home, { recursive: true, force: true }));
  const file = path.join(home, '.codex/sessions/rollout-child.jsonl');
  fs.mkdirSync(path.dirname(file), { recursive: true });
  fs.writeFileSync(file, encode(records));
  return { home, file: fs.realpathSync(file) };
}
const count = state => Object.values(state.hours).reduce((n,r) => n + r.requests, 0);

test('Codex child keeps its thread, creator and evidence when the next header describes the parent', t => {
  const { file, home } = fixture(t, [child, parent, usage('r1'), usage('r1'), usage('r2')]);
  const result = reader.scan(opts(home));
  assert.equal(count(result.state), 2);
  assert.deepEqual(result.rows.map(r=>[r.sessionKey, r.accountKey]), [['child', reader.accountKey('child-seat')]]);
  assert.deepEqual(Object.values(result.state.sessions).map(r=>[r.sessionKey,r.parentSessionKey,r.entrypoint]), [['child','parent','child-source']]);
  const context = result.state.files[file];
  assert.equal(context.evidenceContext.session, 'child');
  assert.equal(context.context.account, reader.accountKey('child-seat'));
  assert.ok(Object.values(result.state.velocity).every(row=>row.sessionKey==='child' && row.accountKey===reader.accountKey('child-seat')));
});

test('Codex nested headers that arrive across checkpoints cannot replace the leaf or its account', t => {
  const { home, file } = fixture(t, [child]);
  const first = reader.scan(opts(home));
  fs.appendFileSync(file, encode([header('parent','grand','parent-seat'),header('grand',undefined,'grand-seat'),usage('r1')]));
  const next = reader.scan(opts(home, JSON.parse(JSON.stringify(first.state))));
  assert.deepEqual(next.rows.map(r=>[r.sessionKey,r.accountKey]), [['child',reader.accountKey('child-seat')]]);
  assert.equal(next.state.files[file].evidenceContext.session, 'child');
  assert.equal(next.state.files[file].context.parentSessionKey, 'parent');
});

test('Codex resumes a self-parent cursor from the real child header without rebooking history', t => {
  const { home, file } = fixture(t, [child, parent, usage('r1')]);
  const first = reader.scan(opts(home));
  const state = JSON.parse(JSON.stringify(first.state));
  const tracked = state.files[file];
  Object.assign(tracked.context, { session: 'parent', parentSessionKey: 'parent', account: reader.accountKey('parent-seat'), entrypoint:'parent-source' });
  tracked.evidenceContext = {cwd:'', session:'parent'};
  const previous = count(state);
  fs.appendFileSync(file, encode([usage('r2')]));
  const next = reader.scan(opts(home, state));
  assert.equal(count(next.state), previous + 1);
  assert.equal(next.state.files[file].context.session, 'child');
  assert.equal(next.state.files[file].context.account, reader.accountKey('child-seat'));
  assert.equal(next.state.files[file].context.entrypoint, 'child-source');
  assert.equal(next.state.files[file].evidenceContext.session, 'child');
  assert.equal(next.state.files[file].offset, fs.statSync(file).size);
  assert.equal(reader.scan(opts(home, next.state)).stats.bytesRead, 0);
});

test('Codex honors explicit new metadata for the owning thread and a genuinely different thread', t => {
  const { home } = fixture(t, [child, parent, header('child','parent','updated'),usage('r1'),header('elsewhere',undefined,'other'),usage('r2','elsewhere','elsewhere')]);
  const out = reader.scan(opts(home));
  assert.deepEqual(out.rows.map(r=>[r.sessionKey,r.accountKey]).sort(), [['child',reader.accountKey('updated')],['elsewhere',reader.accountKey('other')]]);
  assert.equal(Object.values(out.state.sessions).find(x=>x.sessionKey==='elsewhere').parentSessionKey ?? null, null);
});
test('Codex oversized projected child headers preserve the active creator across an inherited record', t => {
  const { home } = fixture(t, [header('child','parent','x',{pad:'X'.repeat(1500000)}),parent,usage('r1')]);
  const out = reader.scan(opts(home));
  assert.equal(out.rows[0].sessionKey, 'child');
  assert.equal(out.rows[0].accountKey, reader.accountKey('x'));
});
test('Codex cannot report a self-parent even if the upstream metadata explicitly names itself', t => {
  const {home} = fixture(t,[header('child','child','a'),usage('r1')]);
  const out=reader.scan(opts(home));
  assert.equal(Object.values(out.state.sessions)[0].parentSessionKey ?? null,null);
});

test('checkpoint snapshots keep exact UTF-8, sparse arrays, fallback and packed records across size checks', t => {
  const {home}=fixture(t, [child,parent,usage('r1')]);
  const {state}=reader.scan(opts(home));
  const tracked=Object.values(state.files)[0];
  const example=Object.values(state.hours)[0];
  tracked.fallback={key:{requests:1,freshInput:1,cacheRead:0,cacheWrite:0,output:2}};
  state.sessions.a={title:'😀\n"\u0000🧪',actions:{shell:0},other:undefined};
  state.sessions.b={title:'z'.repeat(70000)};
  state.hours.similar={...example,projectHint:'text'.repeat(100)};
  state.settled={'/tmp/abc':[1,2,3,4]};
  state.evidence={a:{repos:[{name:'💡',events:0},null],gitBranch:null,branchAt:-1,lastSeen:123}};
  state.seenPacked={a:'A'.repeat(120000)};
  state.velocity={sample:{hist:[1,2,,undefined,3],title:undefined}};
  const dest=path.join(home,'proof.json');
  const bytes=reader.saveState(dest,state);
  const encoded=JSON.stringify(state);
  assert.equal(bytes,Buffer.byteLength(encoded));
  assert.equal(fs.readFileSync(dest,'utf8'),encoded);
});
