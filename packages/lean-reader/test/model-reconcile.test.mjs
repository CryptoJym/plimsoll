import { test } from 'node:test';
import assert from 'node:assert/strict';
import crypto from 'node:crypto';
import fs from 'node:fs';
import { reader, window, fixture, write, restart, total } from './review-fixture.mjs';

const stamp = second => `2026-10-20T00:00:${String(second).padStart(2, '0')}Z`;
const tokenCount = (n, second) => ({
  type: 'event_msg',
  timestamp: stamp(second),
  payload: {
    type: 'token_count',
    info: {
      total_token_usage: {
        input_tokens: n,
        cached_input_tokens: n / 10,
        cache_write_input_tokens: 0,
        output_tokens: n / 2,
        reasoning_output_tokens: 0,
        total_tokens: n + n / 2,
      },
    },
  },
});

test('Codex token_usage_record captures inline payload.model even without turn_context', t => {
  const home = fixture(t);
  write(home, '.codex/sessions/rollout-inline-model.jsonl', [
    { type: 'session_meta', payload: { id: 'codex-inline-1' } },
    {
      type: 'token_usage_record',
      timestamp: stamp(5),
      payload: {
        response_id: 'resp-inline-1',
        model: 'gpt-6.3-astra',
        usage: { input_tokens: 100, cached_input_tokens: 20, output_tokens: 40 },
      },
    },
  ]);
  const res = reader.scan({ ...window, home });
  const active = res.rows.filter(r => r.requests > 0);
  assert.equal(active.length, 1);
  assert.equal(active[0].model, 'gpt-6.3-astra');
  assert.equal(active[0].freshInput, 80);
  assert.equal(active[0].output, 40);
});

test('Codex usage before turn_context reconciles across passes with zero tombstone and intact fallback retraction', t => {
  const home = fixture(t);
  const file = write(home, '.codex/sessions/rollout-late-model.jsonl', [
    { type: 'session_meta', payload: { id: 'codex-late-1' } },
    { type: 'event_msg', timestamp: stamp(0), payload: { type: 'task_started' } },
    tokenCount(0, 0),
    tokenCount(100, 2),
  ]);

  // Pass 1: no model yet -> strictly remains unknown.
  let state = reader.scan({ ...window, home }).state;
  const pass1Rows = Object.values(state.hours).filter(r => r.requests > 0);
  assert.equal(pass1Rows.length, 1);
  assert.equal(pass1Rows[0].model, 'unknown');
  assert.equal(pass1Rows[0].output, 50);

  // Pass 2: turn_context supplies the session's single model -> reconciles hours & velocity and tombstones unknown.
  state = restart(home, state);
  fs.appendFileSync(file, JSON.stringify({ type: 'turn_context', payload: { model: 'gpt-6.3-astra' } }) + '\n');
  state = reader.scan({ ...window, home, state }).state;
  const pass2Active = Object.values(state.hours).filter(r => r.requests > 0);
  const pass2Tombstones = Object.values(state.hours).filter(r => r.model === 'unknown' && r.requests === 0);
  assert.equal(pass2Active.length, 1);
  assert.equal(pass2Active[0].model, 'gpt-6.3-astra');
  assert.equal(pass2Active[0].output, 50);
  assert.equal(pass2Tombstones.length, 1);
  assert.equal(total(state, 'output'), 50);
  assert.equal(total(state, 'output', 'velocity'), 50);
  assert.ok(Object.values(state.velocity).filter(r => r.replies > 0).every(r => r.model === 'gpt-6.3-astra'));

  // Pass 3: named token_usage_record arrives -> fallback retracts cleanly from the reconciled model key (no double count).
  state = restart(home, state);
  fs.appendFileSync(
    file,
    JSON.stringify({
      type: 'token_usage_record',
      timestamp: stamp(2),
      payload: {
        response_id: 'resp-late-1',
        usage: { input_tokens: 100, cached_input_tokens: 10, output_tokens: 50 },
      },
    }) + '\n',
  );
  state = reader.scan({ ...window, home, state }).state;
  assert.equal(total(state, 'output'), 50);
  assert.equal(total(state, 'requests'), 1);
  assert.equal(total(state, 'output', 'velocity'), 50);
  assert.equal(total(state, 'replies', 'velocity'), 1);
});

test('multi-model sessions preserve unknown rows without guessing', t => {
  const home = fixture(t);
  write(home, '.codex/sessions/rollout-ambiguous.jsonl', [
    { type: 'session_meta', payload: { id: 'codex-ambig-1' } },
    {
      type: 'token_usage_record',
      timestamp: stamp(1),
      payload: { response_id: 'r0', usage: { input_tokens: 50, output_tokens: 10 } },
    },
    { type: 'turn_context', payload: { model: 'gpt-6-astra' } },
    {
      type: 'token_usage_record',
      timestamp: stamp(2),
      payload: { response_id: 'r1', usage: { input_tokens: 60, output_tokens: 20 } },
    },
    { type: 'turn_context', payload: { model: 'gpt-6.3-astra' } },
    {
      type: 'token_usage_record',
      timestamp: stamp(3),
      payload: { response_id: 'r2', usage: { input_tokens: 70, output_tokens: 30 } },
    },
  ]);
  const res = reader.scan({ ...window, home });
  const byModel = new Map(res.rows.filter(r => r.requests > 0).map(r => [r.model, r.output]));
  assert.equal(byModel.get('unknown'), 10);
  assert.equal(byModel.get('gpt-6-astra'), 20);
  assert.equal(byModel.get('gpt-6.3-astra'), 30);
});

test('unprovable Antigravity session preserves unknown; single-model Antigravity session reconciles model and effort', t => {
  const home = fixture(t);
  write(home, '.gemini/antigravity/brain/ag-unprovable/.system_generated/logs/transcript.jsonl', [
    { type: 'PLANNER_RESPONSE', step_index: 1, created_at: stamp(5), input_tokens: 100, output_tokens: 25 },
  ]);
  write(home, '.gemini/antigravity/brain/ag-provable/.system_generated/logs/transcript.jsonl', [
    { type: 'PLANNER_RESPONSE', step_index: 1, created_at: stamp(5), input_tokens: 100, output_tokens: 25 },
    { type: 'PLANNER_RESPONSE', step_index: 2, created_at: stamp(10), model: 'gemini-4-neon-xhigh', input_tokens: 200, output_tokens: 50 },
  ]);

  const res = reader.scan({ ...window, home });
  const unprovable = res.rows.filter(r => r.sessionKey === 'ag-unprovable' && r.requests > 0);
  assert.equal(unprovable.length, 1);
  assert.equal(unprovable[0].model, 'unknown');

  const provable = res.rows.filter(r => r.sessionKey === 'ag-provable' && r.requests > 0);
  assert.equal(provable.length, 1);
  assert.equal(provable[0].model, 'gemini-4-neon-xhigh');
  assert.equal(provable[0].requests, 2);
  assert.equal(provable[0].output, 75);

  const velProvable = Object.values(res.state.velocity).filter(r => r.sessionKey === 'ag-provable' && r.replies > 0);
  assert.equal(velProvable.length, 1);
  assert.equal(velProvable[0].model, 'gemini-4-neon-xhigh');
  assert.equal(velProvable[0].effort, 'xhigh');
  assert.equal(velProvable[0].replies, 2);
});

test('usage without a session id (sessionKey=unknown) is never reconciled across files', t => {
  const home = fixture(t);
  write(home, '.codex/sessions/rollout-nosid-a.jsonl', [
    { type: 'token_usage_record', timestamp: stamp(1), payload: { response_id: 'ns1', usage: { input_tokens: 40, output_tokens: 10 } } },
  ]);
  write(home, '.codex/sessions/rollout-nosid-b.jsonl', [
    { type: 'turn_context', payload: { model: 'gpt-6.3-astra' } },
    { type: 'token_usage_record', timestamp: stamp(2), payload: { response_id: 'ns2', usage: { input_tokens: 80, output_tokens: 20 } } },
  ]);
  const res = reader.scan({ ...window, home });
  const byModel = new Map(res.rows.filter(r => r.requests > 0).map(r => [r.model, r.output]));
  assert.equal(byModel.get('unknown'), 10);
  assert.equal(byModel.get('gpt-6.3-astra'), 20);
});

test('metadata-only model evidence survives restart and zero-byte rescan without reattributing unknown rows', t => {
  const home = fixture(t);
  write(home, '.codex/sessions/rollout-meta-restart.jsonl', [
    { type: 'session_meta', payload: { id: 'codex-meta-restart-1' } },
    { type: 'token_usage_record', timestamp: stamp(1), payload: { response_id: 'mr0', usage: { input_tokens: 50, output_tokens: 10 } } },
    { type: 'turn_context', payload: { model: 'gpt-6-astra' } },
    { type: 'turn_context', payload: { model: 'gpt-6.3-astra' } },
    { type: 'token_usage_record', timestamp: stamp(2), payload: { response_id: 'mr1', usage: { input_tokens: 70, output_tokens: 30 } } },
  ]);

  let state = reader.scan({ ...window, home }).state;
  const pass1 = new Map(Object.values(state.hours).filter(r => r.requests > 0).map(r => [r.model, r.output]));
  assert.equal(pass1.get('unknown'), 10);
  assert.equal(pass1.get('gpt-6.3-astra'), 30);

  // Zero-byte rescan after restart must preserve persisted ambiguity.
  state = restart(home, state);
  const res2 = reader.scan({ ...window, home, state });
  const pass2 = new Map(res2.rows.filter(r => r.requests > 0).map(r => [r.model, r.output]));
  assert.equal(pass2.get('unknown'), 10);
  assert.equal(pass2.get('gpt-6.3-astra'), 30);
  const vel2 = new Map(Object.values(res2.state.velocity).filter(r => r.replies > 0).map(r => [r.model, r.output]));
  assert.equal(vel2.get('unknown'), 10);
  assert.equal(vel2.get('gpt-6.3-astra'), 30);
});

test('incremental multi-model arrival retracts prior provisional reconciliation to match single-pass scan', t => {
  const home = fixture(t);
  const file = write(home, '.codex/sessions/rollout-split-ambig.jsonl', [
    { type: 'session_meta', payload: { id: 'codex-split-ambig-1' } },
    { type: 'token_usage_record', timestamp: stamp(1), payload: { response_id: 'sa0', usage: { input_tokens: 50, output_tokens: 10 } } },
    { type: 'turn_context', payload: { model: 'gpt-6-astra' } },
    { type: 'token_usage_record', timestamp: stamp(2), payload: { response_id: 'sa1', usage: { input_tokens: 60, output_tokens: 20 } } },
  ]);

  // Pass 1 sees only gpt-6-astra -> provisionally reconciles 10 into gpt-6-astra (total 30).
  let state = reader.scan({ ...window, home }).state;
  const pass1 = new Map(Object.values(state.hours).filter(r => r.requests > 0).map(r => [r.model, r.output]));
  assert.equal(pass1.get('gpt-6-astra'), 30);
  assert.equal(pass1.get('unknown'), undefined);

  // Pass 2 appends gpt-6.3-astra -> retracts provisional 10 back to unknown (exact single-pass parity).
  state = restart(home, state);
  fs.appendFileSync(
    file,
    [
      { type: 'turn_context', payload: { model: 'gpt-6.3-astra' } },
      { type: 'token_usage_record', timestamp: stamp(3), payload: { response_id: 'sa2', usage: { input_tokens: 70, output_tokens: 30 } } },
    ].map(row => JSON.stringify(row)).join('\n') + '\n',
  );
  const res2 = reader.scan({ ...window, home, state });
  const pass2 = new Map(res2.rows.filter(r => r.requests > 0).map(r => [r.model, r.output]));
  assert.equal(pass2.get('unknown'), 10);
  assert.equal(pass2.get('gpt-6-astra'), 20);
  assert.equal(pass2.get('gpt-6.3-astra'), 30);
  const vel2 = new Map(Object.values(res2.state.velocity).filter(r => r.replies > 0).map(r => [r.model, r.output]));
  assert.equal(vel2.get('unknown'), 10);
  assert.equal(vel2.get('gpt-6-astra'), 20);
  assert.equal(vel2.get('gpt-6.3-astra'), 30);
});

test('velocity-only replay after fallback reconciliation does not double-count named replacement', t => {
  const home = fixture(t);
  const file = write(home, '.codex/sessions/rollout-vel-replay.jsonl', [
    { type: 'session_meta', payload: { id: 'codex-vel-replay-1' } },
    { type: 'event_msg', timestamp: stamp(0), payload: { type: 'task_started' } },
    tokenCount(0, 0),
    tokenCount(100, 2),
  ]);

  // Pass 1: unknown 50-output fallback.
  let state = restart(home, reader.scan({ ...window, home }).state);
  assert.equal(total(state, 'output'), 50);
  assert.equal(total(state, 'output', 'velocity'), 50);

  // Append turn_context(gpt-6.3-astra), then run velocity-only replay before normal scan.
  fs.appendFileSync(file, JSON.stringify({ type: 'turn_context', payload: { model: 'gpt-6.3-astra' } }) + '\n');
  state = restart(home, reader.scan({ ...window, home, state, command: 'velocity-backfill', config: { sendVelocity: true } }).state);
  assert.equal(total(state, 'output', 'velocity'), 50);
  assert.equal(total(state, 'replies', 'velocity'), 1);

  // Append named 50-output replacement and run normal scan + restart rescan.
  fs.appendFileSync(
    file,
    JSON.stringify({
      type: 'token_usage_record',
      timestamp: stamp(2),
      payload: {
        response_id: 'resp-vel-replay-1',
        usage: { input_tokens: 100, cached_input_tokens: 10, output_tokens: 50 },
      },
    }) + '\n',
  );
  state = restart(home, reader.scan({ ...window, home, state }).state);
  assert.equal(total(state, 'output'), 50);
  assert.equal(total(state, 'requests'), 1);
  assert.equal(total(state, 'output', 'velocity'), 50);
  assert.equal(total(state, 'replies', 'velocity'), 1);

  // Subsequent model B arrival must NOT resurrect already-replaced fallback tokens.
  fs.appendFileSync(
    file,
    [
      { type: 'turn_context', payload: { model: 'gpt-6-astra' } },
      { type: 'token_usage_record', timestamp: stamp(4), payload: { response_id: 'resp-vel-replay-2', usage: { input_tokens: 40, output_tokens: 20 } } },
    ].map(row => JSON.stringify(row)).join('\n') + '\n',
  );
  state = restart(home, reader.scan({ ...window, home, state }).state);
  const finalHours = new Map(Object.values(state.hours).filter(r => r.requests > 0).map(r => [r.model, r.output]));
  assert.equal(finalHours.get('unknown'), undefined);
  assert.equal(finalHours.get('gpt-6.3-astra'), 50);
  assert.equal(finalHours.get('gpt-6-astra'), 20);
  assert.equal(total(state, 'output', 'velocity'), 70);
  assert.equal(total(state, 'replies', 'velocity'), 2);
});

test('MODEL_PLACEHOLDER identifiers never qualify as known model evidence and reconcile when a single real model exists', t => {
  const home = fixture(t);
  write(home, '.gemini/antigravity/brain/ag-placeholder-only/.system_generated/logs/transcript.jsonl', [
    { type: 'PLANNER_RESPONSE', step_index: 1, created_at: stamp(5), input_tokens: 100, output_tokens: 25 },
    { type: 'PLANNER_RESPONSE', step_index: 2, created_at: stamp(6), model: 'MODEL_PLACEHOLDER_M535', input_tokens: 100, output_tokens: 25 },
  ]);
  write(home, '.gemini/antigravity/brain/ag-placeholder-provable/.system_generated/logs/transcript.jsonl', [
    { type: 'PLANNER_RESPONSE', step_index: 1, created_at: stamp(5), model: 'MODEL_PLACEHOLDER_M535', input_tokens: 100, output_tokens: 25 },
    { type: 'PLANNER_RESPONSE', step_index: 2, created_at: stamp(6), model: 'gemini-4-neon-xhigh', input_tokens: 200, output_tokens: 50 },
  ]);

  const res = reader.scan({ ...window, home });
  const onlyRows = res.rows.filter(r => r.sessionKey === 'ag-placeholder-only' && r.requests > 0);
  assert.deepEqual(onlyRows.map(r => r.model).sort(), ['MODEL_PLACEHOLDER_M535', 'unknown']);

  const provableRows = res.rows.filter(r => r.sessionKey === 'ag-placeholder-provable' && r.requests > 0);
  assert.equal(provableRows.length, 1);
  assert.equal(provableRows[0].model, 'gemini-4-neon-xhigh');
  assert.equal(provableRows[0].output, 75);
});

test('velocity-backfill when model B arrives after fallback+A keeps usage and velocity identical after named replacement', t => {
  const home = fixture(t);
  const file = write(home, '.codex/sessions/rollout-vel-replay-ambig-fb.jsonl', [
    { type: 'session_meta', payload: { id: 'codex-vel-ambig-fb-1' } },
    { type: 'event_msg', timestamp: stamp(0), payload: { type: 'task_started' } },
    tokenCount(0, 0),
    tokenCount(100, 2),
    { type: 'turn_context', payload: { model: 'gpt-6-astra' } },
  ]);

  // Pass 1: unknown 50-output fallback provisionally reconciled onto gpt-6-astra.
  let state = restart(home, reader.scan({ ...window, home }).state);
  assert.equal(total(state, 'output'), 50);
  assert.equal(total(state, 'output', 'velocity'), 50);

  // Append context B, run velocity-backfill (rebuilds velocity with unknown=50, A=0), then append named 50-output replacement.
  fs.appendFileSync(file, JSON.stringify({ type: 'turn_context', payload: { model: 'gpt-6.3-astra' } }) + '\n');
  state = restart(home, reader.scan({ ...window, home, state, command: 'velocity-backfill', config: { sendVelocity: true } }).state);
  fs.appendFileSync(
    file,
    JSON.stringify({
      type: 'token_usage_record',
      timestamp: stamp(2),
      payload: {
        response_id: 'resp-vel-ambig-fb-1',
        usage: { input_tokens: 100, cached_input_tokens: 10, output_tokens: 50 },
      },
    }) + '\n',
  );
  state = restart(home, reader.scan({ ...window, home, state }).state);
  const h = new Map(Object.values(state.hours).filter(r => r.requests > 0).map(r => [r.model, r.output]));
  const v = new Map(Object.values(state.velocity).filter(r => r.replies > 0).map(r => [r.model, r.output]));
  assert.deepEqual([...h.entries()], [['gpt-6.3-astra', 50]]);
  assert.deepEqual([...v.entries()], [['gpt-6.3-astra', 50]]);
  assert.equal(Object.keys(state.velocityReplays ?? {}).length, 0);
});

test('velocity-backfill when B=30 arrives after unknown=10+A=20 does not double-retract velocity on normal catch-up', t => {
  const home = fixture(t);
  const file = write(home, '.codex/sessions/rollout-vel-replay-retract.jsonl', [
    { type: 'session_meta', payload: { id: 'codex-vel-retract-1' } },
    { type: 'token_usage_record', timestamp: stamp(1), payload: { response_id: 'vr0', usage: { input_tokens: 50, output_tokens: 10 } } },
    { type: 'turn_context', payload: { model: 'gpt-6-astra' } },
    { type: 'token_usage_record', timestamp: stamp(2), payload: { response_id: 'vr1', usage: { input_tokens: 60, output_tokens: 20 } } },
  ]);

  let state = restart(home, reader.scan({ ...window, home }).state);
  fs.appendFileSync(
    file,
    [
      { type: 'turn_context', payload: { model: 'gpt-6.3-astra' } },
      { type: 'token_usage_record', timestamp: stamp(3), payload: { response_id: 'vr2', usage: { input_tokens: 70, output_tokens: 30 } } },
    ].map(row => JSON.stringify(row)).join('\n') + '\n',
  );
  state = restart(home, reader.scan({ ...window, home, state, command: 'velocity-backfill', config: { sendVelocity: true } }).state);
  state = restart(home, reader.scan({ ...window, home, state }).state);

  const h = new Map(Object.values(state.hours).filter(r => r.requests > 0).map(r => [r.model, r.output]));
  const v = new Map(Object.values(state.velocity).filter(r => r.replies > 0).map(r => [r.model, r.output]));
  assert.equal(h.get('unknown'), 10);
  assert.equal(h.get('gpt-6-astra'), 20);
  assert.equal(h.get('gpt-6.3-astra'), 30);
  assert.equal(v.get('unknown'), 10);
  assert.equal(v.get('gpt-6-astra'), 20);
  assert.equal(v.get('gpt-6.3-astra'), 30);
});

test('wrong-origin model names on Codex never qualify as known model evidence', t => {
  const home = fixture(t);
  write(home, '.codex/sessions/rollout-wrong-origin.jsonl', [
    { type: 'session_meta', payload: { id: 'codex-wrong-origin-1' } },
    { type: 'token_usage_record', timestamp: stamp(1), payload: { response_id: 'wo0', usage: { input_tokens: 40, output_tokens: 10 } } },
    { type: 'turn_context', payload: { model: 'claude-test' } },
  ]);
  const res = reader.scan({ ...window, home });
  const active = res.rows.filter(r => r.requests > 0);
  assert.equal(active.length, 1);
  assert.equal(active[0].model, 'unknown');
});

test('delayed model B after 0-byte velocity-backfill retracts provisional velocity parity', t => {
  const home = fixture(t);
  const file = write(home, '.codex/sessions/rollout-delayed-b-after-replay.jsonl', [
    { type: 'session_meta', payload: { id: 'codex-delayed-b-1' } },
    { type: 'token_usage_record', timestamp: stamp(1), payload: { response_id: 'db0', usage: { input_tokens: 50, output_tokens: 10 } } },
    { type: 'turn_context', payload: { model: 'gpt-6-astra' } },
    { type: 'token_usage_record', timestamp: stamp(2), payload: { response_id: 'db1', usage: { input_tokens: 60, output_tokens: 20 } } },
  ]);

  // Pass 1: unknown=10 + A=20 provisionally reconciled to A=30.
  let state = restart(home, reader.scan({ ...window, home }).state);
  // 0-byte velocity-backfill without appending anything.
  state = restart(home, reader.scan({ ...window, home, state, command: 'velocity-backfill', config: { sendVelocity: true } }).state);
  // Restart, append B=30, then run normal scan -> BOTH usage and velocity retract unknown=10, A=20, B=30.
  fs.appendFileSync(
    file,
    [
      { type: 'turn_context', payload: { model: 'gpt-6.3-astra' } },
      { type: 'token_usage_record', timestamp: stamp(3), payload: { response_id: 'db2', usage: { input_tokens: 70, output_tokens: 30 } } },
    ].map(row => JSON.stringify(row)).join('\n') + '\n',
  );
  state = restart(home, reader.scan({ ...window, home, state }).state);
  const h = new Map(Object.values(state.hours).filter(r => r.requests > 0).map(r => [r.model, r.output]));
  const v = new Map(Object.values(state.velocity).filter(r => r.replies > 0).map(r => [r.model, r.output]));
  assert.deepEqual([...h.entries()].sort(), [['gpt-6-astra', 20], ['gpt-6.3-astra', 30], ['unknown', 10]]);
  assert.deepEqual([...v.entries()].sort(), [['gpt-6-astra', 20], ['gpt-6.3-astra', 30], ['unknown', 10]]);
  assert.equal(Object.keys(state.velocityReplays ?? {}).length, 0);
});

test('delayed model B after 0-byte velocity-backfill plus intermediate normal scan and simultaneous new unknown keeps exact parity', t => {
  const home = fixture(t);
  const file = write(home, '.codex/sessions/rollout-delayed-b-multi.jsonl', [
    { type: 'session_meta', payload: { id: 'codex-delayed-b-2' } },
    { type: 'token_usage_record', timestamp: stamp(1), payload: { response_id: 'dbm0', usage: { input_tokens: 50, output_tokens: 10 } } },
    { type: 'turn_context', payload: { model: 'gpt-6-astra' } },
    { type: 'token_usage_record', timestamp: stamp(2), payload: { response_id: 'dbm1', usage: { input_tokens: 60, output_tokens: 20 } } },
  ]);

  let state = restart(home, reader.scan({ ...window, home }).state);
  state = restart(home, reader.scan({ ...window, home, state, command: 'velocity-backfill', config: { sendVelocity: true } }).state);
  // Intermediate 0-byte normal scan clears velocityReplays while retaining reconciledVelocity.
  state = restart(home, reader.scan({ ...window, home, state }).state);
  assert.equal(Object.keys(state.velocityReplays ?? {}).length, 0);
  // Append both a new unknown=15 record (after clearing model via synthetic placeholder? No, use a second session or direct unknown) and B=30.
  fs.appendFileSync(
    file,
    [
      { type: 'turn_context', payload: { model: 'unknown' } },
      { type: 'token_usage_record', timestamp: stamp(3), payload: { response_id: 'dbm2', usage: { input_tokens: 55, output_tokens: 15 } } },
      { type: 'turn_context', payload: { model: 'gpt-6.3-astra' } },
      { type: 'token_usage_record', timestamp: stamp(4), payload: { response_id: 'dbm3', usage: { input_tokens: 70, output_tokens: 30 } } },
    ].map(row => JSON.stringify(row)).join('\n') + '\n',
  );
  state = restart(home, reader.scan({ ...window, home, state }).state);
  const h = new Map(Object.values(state.hours).filter(r => r.requests > 0).map(r => [r.model, r.output]));
  const v = new Map(Object.values(state.velocity).filter(r => r.replies > 0).map(r => [r.model, r.output]));
  assert.deepEqual([...h.entries()].sort(), [['gpt-6-astra', 20], ['gpt-6.3-astra', 30], ['unknown', 25]]);
  assert.deepEqual([...v.entries()].sort(), [['gpt-6-astra', 20], ['gpt-6.3-astra', 30], ['unknown', 25]]);
});

test('persisted sessionModels with wrong-origin model is stripped on reload and never relabels unknown rows', t => {
  const home = fixture(t);
  write(home, '.codex/sessions/rollout-persisted-poison.jsonl', [
    { type: 'session_meta', payload: { id: 'codex-poison-1' } },
    { type: 'token_usage_record', timestamp: stamp(1), payload: { response_id: 'pp0', usage: { input_tokens: 40, output_tokens: 10 } } },
  ]);
  let state = restart(home, reader.scan({ ...window, home }).state);
  // Inject poisoned wrong-origin model evidence into persisted sessionModels.
  state.sessionModels = { 'codex:codex-poison-1': ['claude-test'] };
  const res = reader.scan({ ...window, home, state });
  const h = res.rows.filter(r => r.requests > 0);
  const v = Object.values(res.state.velocity).filter(r => r.replies > 0);
  assert.equal(h.length, 1);
  assert.equal(h[0].model, 'unknown');
  assert.equal(v.length, 1);
  assert.equal(v[0].model, 'unknown');
  assert.equal(res.state.sessionModels?.['codex:codex-poison-1'], undefined);
});

test('partial velocity-backfill over H1 only does not leave unretracted H0 fallback in velocity', t => {
  const home = fixture(t);
  const file = write(home, '.codex/sessions/rollout-partial-replay-fb.jsonl', [
    { type: 'session_meta', payload: { id: 'codex-partial-fb-1' } },
    { type: 'event_msg', timestamp: '2026-10-20T00:00:00Z', payload: { type: 'task_started' } },
    tokenCount(0, 0),
    tokenCount(100, 2),
    { type: 'turn_context', payload: { model: 'gpt-oss' } },
  ]);

  let state = restart(home, reader.scan({ ...window, home }).state);
  assert.equal(total(state, 'output'), 50);
  assert.equal(total(state, 'output', 'velocity'), 50);

  // Append context B and named replacement=50 at H1 (01:00Z).
  fs.appendFileSync(
    file,
    [
      { type: 'turn_context', payload: { model: 'gpt-6' } },
      {
        type: 'token_usage_record',
        timestamp: '2026-10-20T01:00:03Z',
        payload: {
          response_id: 'resp-partial-fb-1',
          usage: { input_tokens: 100, cached_input_tokens: 10, output_tokens: 50 },
        },
      },
    ].map(row => JSON.stringify(row)).join('\n') + '\n',
  );

  // Run velocity-backfill over H1 ONLY (leaving H0 un-rebuilt), then restart and scan normally twice.
  state = restart(home, reader.scan({
    ...window, home, state, command: 'velocity-backfill',
    since: '2026-10-20T01:00:00Z', until: '2026-10-20T02:00:00Z',
    config: { sendVelocity: true },
  }).state);
  state = restart(home, reader.scan({ ...window, home, state }).state);
  state = restart(home, reader.scan({ ...window, home, state }).state);

  const h = Object.values(state.hours).filter(r => r.requests > 0).map(r => [r.hour, r.model, r.output]);
  const v = Object.values(state.velocity).filter(r => r.replies > 0).map(r => [r.hour, r.model, r.output]);
  assert.deepEqual(h, [['2026-10-20T01:00:00.000Z', 'gpt-6', 50]]);
  assert.deepEqual(v, [['2026-10-20T01:00:00.000Z', 'gpt-6', 50]]);
});

test('wrong-origin inline capture on Codex is normalized away from upload payloads and reconciles to valid session model', t => {
  const home = fixture(t);
  write(home, '.codex/sessions/rollout-wrong-origin-inline.jsonl', [
    { type: 'session_meta', payload: { id: 'codex-wo-inline-1' } },
    { type: 'token_usage_record', timestamp: stamp(1), payload: { response_id: 'woi1', model: 'claude-test', usage: { input_tokens: 50, output_tokens: 10 } } },
    { type: 'turn_context', payload: { model: 'gpt-oss' } },
    { type: 'token_usage_record', timestamp: stamp(2), payload: { response_id: 'woi2', usage: { input_tokens: 60, output_tokens: 20 } } },
  ]);
  const state = reader.scan({ ...window, home }).state;
  const batches = reader.makeBatches(state, '753a5a4f-c092-484b-b15e-0cfab3de4550', window.now, { sendVelocity: true });
  const emittedHours = batches.flatMap(b => b.body.hours).filter(r => r.requests > 0);
  const emittedVel = batches.flatMap(b => b.body.velocity ?? []).filter(r => r.replies > 0);
  assert.ok(!emittedHours.some(r => r.model === 'claude-test'));
  assert.ok(!emittedVel.some(r => r.model === 'claude-test'));
  assert.deepEqual(emittedHours.map(r => [r.model, r.output]), [['gpt-oss', 30]]);
  assert.deepEqual(emittedVel.map(r => [r.model, r.output]), [['gpt-oss', 30]]);
});

test('makeBatches keeps retraction rows sharing (tool, accountKey, sessionKey, hour) inside one HTTP batch', t => {
  const state = reader.emptyState();
  const baseHour = '2026-10-20T00:00:00.000Z';
  // 199 preceding velocity rows + 1999 preceding hour rows so the target session-hour lands right on BOTH batch boundaries.
  for (let i = 0; i < 1999; i++) {
    const hk = `h-${i}`;
    state.hours[hk] = {
      hour: baseHour, tool: 'codex', accountKey: 'acct-1', model: 'gpt-oss', sessionKey: `s-${i}`,
      projectHint: null, projectSource: 'none', requests: 1, freshInput: 10, cacheRead: 0, cacheWrite: 0, output: 1,
    };
    state.pending[hk] = true;
    if (i < 199) {
      const vk = `v-${i}`;
      state.velocity[vk] = {
        hour: baseHour, tool: 'codex', accountKey: 'acct-1', model: 'gpt-oss', sessionKey: `s-${i}`, tier: 'standard', effort: 'high',
        replies: 1, freshInput: 10, cacheRead: 0, cacheWrite: 0, output: 1, reasoning: 0, timed: 0,
        sOut: 0, sDur: 0, sOutDur: 0, sOut2: 0, sDur2: 0, hist: Array(16).fill(0), turns: 0, turnMs: 0, ttftMs: 0, ttftN: 0,
      };
      state.velocityPending[vk] = true;
    }
  }
  for (const [suffix, model, output, requests] of [['u', 'unknown', 10, 1], ['a', 'gpt-oss', 0, 0], ['b', 'gpt-6', 30, 1]]) {
    state.hours[`retract-h-${suffix}`] = {
      hour: baseHour, tool: 'codex', accountKey: 'acct-1', model, sessionKey: 's-retract',
      projectHint: null, projectSource: 'none', requests, freshInput: output * 2, cacheRead: 0, cacheWrite: 0, output,
    };
    state.pending[`retract-h-${suffix}`] = true;
    state.velocity[`retract-v-${suffix}`] = {
      hour: baseHour, tool: 'codex', accountKey: 'acct-1', model, sessionKey: 's-retract', tier: 'standard', effort: 'high',
      replies: requests, freshInput: output * 2, cacheRead: 0, cacheWrite: 0, output, reasoning: 0, timed: 0,
      sOut: 0, sDur: 0, sOutDur: 0, sOut2: 0, sDur2: 0, hist: Array(16).fill(0), turns: 0, turnMs: 0, ttftMs: 0, ttftN: 0,
    };
    state.velocityPending[`retract-v-${suffix}`] = true;
  }

  const batches = reader.makeBatches(state, '753a5a4f-c092-484b-b15e-0cfab3de4550', window.now, { sendVelocity: true });
  const retractHourBatches = batches.filter(b => b.body.hours.some(r => r.sessionKey === 's-retract'));
  const retractVelBatches = batches.filter(b => (b.body.velocity ?? []).some(r => r.sessionKey === 's-retract'));
  assert.equal(retractHourBatches.length, 1, 'all retraction hour rows must land in one HTTP batch');
  assert.equal(retractHourBatches[0].body.hours.filter(r => r.sessionKey === 's-retract').length, 3);
  assert.equal(retractVelBatches.length, 1, 'all retraction velocity rows must land in one HTTP batch');
  assert.equal(retractVelBatches[0].body.velocity.filter(r => r.sessionKey === 's-retract').length, 3);
});

test('consecutive partial velocity-backfills (H0 then H1, and mixed H0/H1 then H1/H2) retract fallback cleanly', t => {
  // Case 1: H0 fallback=50 + A -> backfill H0 -> append B + named=50 at H1 -> backfill H1 -> scan normally twice.
  const home1 = fixture(t);
  const file1 = write(home1, '.codex/sessions/rollout-consec-bf-1.jsonl', [
    { type: 'session_meta', payload: { id: 'codex-consec-bf-1' } },
    { type: 'event_msg', timestamp: '2026-10-20T00:00:00Z', payload: { type: 'task_started' } },
    tokenCount(0, 0),
    tokenCount(100, 2),
    { type: 'turn_context', payload: { model: 'gpt-oss' } },
  ]);
  let s1 = restart(home1, reader.scan({ ...window, home: home1 }).state);
  s1 = restart(home1, reader.scan({
    ...window, home: home1, state: s1, command: 'velocity-backfill',
    since: '2026-10-20T00:00:00Z', until: '2026-10-20T01:00:00Z', config: { sendVelocity: true },
  }).state);
  fs.appendFileSync(
    file1,
    [
      { type: 'turn_context', payload: { model: 'gpt-6' } },
      { type: 'token_usage_record', timestamp: '2026-10-20T01:00:03Z', payload: { response_id: 'cbf1', usage: { input_tokens: 100, cached_input_tokens: 10, output_tokens: 50 } } },
    ].map(r => JSON.stringify(r)).join('\n') + '\n',
  );
  s1 = restart(home1, reader.scan({
    ...window, home: home1, state: s1, command: 'velocity-backfill',
    since: '2026-10-20T01:00:00Z', until: '2026-10-20T02:00:00Z', config: { sendVelocity: true },
  }).state);
  s1 = restart(home1, reader.scan({ ...window, home: home1, state: s1 }).state);
  s1 = restart(home1, reader.scan({ ...window, home: home1, state: s1 }).state);
  assert.deepEqual(
    Object.values(s1.hours).filter(r => r.requests > 0).map(r => [r.hour, r.model, r.output]),
    [['2026-10-20T01:00:00.000Z', 'gpt-6', 50]],
  );
  assert.deepEqual(
    Object.values(s1.velocity).filter(r => r.replies > 0).map(r => [r.hour, r.model, r.output]),
    [['2026-10-20T01:00:00.000Z', 'gpt-6', 50]],
  );

  // Case 2: Mixed H0=20 / H1=30 fallback + A -> backfill H1 -> append B + named=50 at H2 -> backfill H2 -> scan normally twice.
  const home2 = fixture(t);
  const tcAt = (n, iso) => ({
    type: 'event_msg', timestamp: iso,
    payload: { type: 'token_count', info: { total_token_usage: { input_tokens: n, cached_input_tokens: n / 10, cache_write_input_tokens: 0, output_tokens: n / 2, reasoning_output_tokens: 0, total_tokens: n + n / 2 } } },
  });
  const file2 = write(home2, '.codex/sessions/rollout-consec-bf-2.jsonl', [
    { type: 'session_meta', payload: { id: 'codex-consec-bf-2' } },
    { type: 'event_msg', timestamp: '2026-10-20T00:00:00Z', payload: { type: 'task_started' } },
    tcAt(0, '2026-10-20T00:00:00Z'),
    tcAt(40, '2026-10-20T00:00:02Z'),
    tcAt(100, '2026-10-20T01:00:02Z'),
    { type: 'turn_context', payload: { model: 'gpt-oss' } },
  ]);
  let s2 = restart(home2, reader.scan({ ...window, home: home2 }).state);
  assert.equal(total(s2, 'output'), 50);
  s2 = restart(home2, reader.scan({
    ...window, home: home2, state: s2, command: 'velocity-backfill',
    since: '2026-10-20T01:00:00Z', until: '2026-10-20T02:00:00Z', config: { sendVelocity: true },
  }).state);
  fs.appendFileSync(
    file2,
    [
      { type: 'turn_context', payload: { model: 'gpt-6' } },
      { type: 'token_usage_record', timestamp: '2026-10-20T02:00:03Z', payload: { response_id: 'cbf2', usage: { input_tokens: 100, cached_input_tokens: 10, output_tokens: 50 } } },
    ].map(r => JSON.stringify(r)).join('\n') + '\n',
  );
  s2 = restart(home2, reader.scan({
    ...window, home: home2, state: s2, command: 'velocity-backfill',
    since: '2026-10-20T02:00:00Z', until: '2026-10-20T03:00:00Z', config: { sendVelocity: true },
  }).state);
  s2 = restart(home2, reader.scan({ ...window, home: home2, state: s2 }).state);
  s2 = restart(home2, reader.scan({ ...window, home: home2, state: s2 }).state);
  assert.deepEqual(
    Object.values(s2.hours).filter(r => r.requests > 0).map(r => [r.hour, r.model, r.output]),
    [['2026-10-20T02:00:00.000Z', 'gpt-6', 50]],
  );
  assert.deepEqual(
    Object.values(s2.velocity).filter(r => r.replies > 0).map(r => [r.hour, r.model, r.output]),
    [['2026-10-20T02:00:00.000Z', 'gpt-6', 50]],
  );
});

test('fallback first observed during partial velocity-backfill retracts cleanly when named replacement arrives (plus exhaustive partial-backfill matrix)', t => {
  const tcAt = (n, iso) => ({
    type: 'event_msg', timestamp: iso,
    payload: { type: 'token_count', info: { total_token_usage: { input_tokens: n, cached_input_tokens: n / 10, cache_write_input_tokens: 0, output_tokens: n / 2, reasoning_output_tokens: 0, total_tokens: n + n / 2 } } },
  });
  const namedAt = (id, n, iso) => ({
    type: 'token_usage_record', timestamp: iso,
    payload: { response_id: id, usage: { input_tokens: n, cached_input_tokens: n / 10, output_tokens: n / 2 } },
  });
  const hoursOf = s => Object.values(s.hours).filter(r => r.requests > 0).map(r => `${r.hour.slice(11, 13)}/${r.model}/${r.output}`).sort();
  const velOf = s => Object.values(s.velocity).filter(r => r.replies > 0).map(r => `${r.hour.slice(11, 13)}/${r.model}/${r.output}`).sort();

  // Exact R6 #1 repro: H0 fallback=20 -> append H1 fallback=30 + A -> backfill H1 -> append B + named=50 at H2 -> backfill H2 -> scan normally twice.
  const home = fixture(t);
  const file = write(home, '.codex/sessions/rollout-first-obs-bf.jsonl', [
    { type: 'session_meta', payload: { id: 'codex-first-obs-bf' } },
    { type: 'event_msg', timestamp: '2026-10-20T00:00:00Z', payload: { type: 'task_started' } },
    tcAt(0, '2026-10-20T00:00:00Z'),
    tcAt(40, '2026-10-20T00:00:02Z'),
  ]);
  let s = restart(home, reader.scan({ ...window, home }).state);
  fs.appendFileSync(file, [tcAt(100, '2026-10-20T01:00:02Z'), { type: 'turn_context', payload: { model: 'gpt-oss' } }].map(r => JSON.stringify(r)).join('\n') + '\n');
  s = restart(home, reader.scan({
    ...window, home, state: s, command: 'velocity-backfill',
    since: '2026-10-20T01:00:00Z', until: '2026-10-20T02:00:00Z', config: { sendVelocity: true },
  }).state);
  fs.appendFileSync(file, [{ type: 'turn_context', payload: { model: 'gpt-6' } }, namedAt('fob1', 100, '2026-10-20T02:00:03Z')].map(r => JSON.stringify(r)).join('\n') + '\n');
  s = restart(home, reader.scan({
    ...window, home, state: s, command: 'velocity-backfill',
    since: '2026-10-20T02:00:00Z', until: '2026-10-20T03:00:00Z', config: { sendVelocity: true },
  }).state);
  s = restart(home, reader.scan({ ...window, home, state: s }).state);
  s = restart(home, reader.scan({ ...window, home, state: s }).state);
  assert.deepEqual(hoursOf(s), ['02/gpt-6/50']);
  assert.deepEqual(velOf(s), ['02/gpt-6/50']);

  // Exhaustive matrix over partial backfill windows across 3-stage fallback + context A + context B + named replacement.
  const winOpts = [
    null,
    ['2026-10-20T00:00:00Z', '2026-10-20T01:00:00Z'],
    ['2026-10-20T01:00:00Z', '2026-10-20T02:00:00Z'],
    ['2026-10-20T02:00:00Z', '2026-10-20T03:00:00Z'],
    ['2026-10-20T00:00:00Z', '2026-10-20T02:00:00Z'],
    ['2026-10-20T01:00:00Z', '2026-10-20T03:00:00Z'],
  ];
  let checked = 0;
  for (const w1 of winOpts) {
    for (const w2 of winOpts) {
      for (const namedHour of ['01', '02']) {
        const h = fixture(t);
        const f = write(h, `.codex/sessions/rollout-m-${checked}.jsonl`, [
          { type: 'session_meta', payload: { id: `codex-m-${checked}` } },
          { type: 'event_msg', timestamp: '2026-10-20T00:00:00Z', payload: { type: 'task_started' } },
          tcAt(0, '2026-10-20T00:00:00Z'),
          tcAt(40, '2026-10-20T00:00:02Z'),
        ]);
        let st = restart(h, reader.scan({ ...window, home: h }).state);
        fs.appendFileSync(f, [tcAt(100, '2026-10-20T01:00:02Z'), { type: 'turn_context', payload: { model: 'gpt-oss' } }].map(r => JSON.stringify(r)).join('\n') + '\n');
        if (w1) {
          st = restart(h, reader.scan({ ...window, home: h, state: st, command: 'velocity-backfill', since: w1[0], until: w1[1], config: { sendVelocity: true } }).state);
        } else {
          st = restart(h, reader.scan({ ...window, home: h, state: st }).state);
        }
        fs.appendFileSync(f, [{ type: 'turn_context', payload: { model: 'gpt-6' } }, namedAt(`nm-${checked}`, 100, `2026-10-20T${namedHour}:00:03Z`)].map(r => JSON.stringify(r)).join('\n') + '\n');
        if (w2) {
          st = restart(h, reader.scan({ ...window, home: h, state: st, command: 'velocity-backfill', since: w2[0], until: w2[1], config: { sendVelocity: true } }).state);
        }
        st = restart(h, reader.scan({ ...window, home: h, state: st }).state);
        st = restart(h, reader.scan({ ...window, home: h, state: st }).state);
        const fresh = reader.scan({ ...window, home: h }).state;
        assert.deepEqual(hoursOf(st), hoursOf(fresh), `hours mismatch on case ${checked} w1=${JSON.stringify(w1)} w2=${JSON.stringify(w2)} h=${namedHour}`);
        assert.deepEqual(velOf(st), velOf(fresh), `velocity mismatch on case ${checked} w1=${JSON.stringify(w1)} w2=${JSON.stringify(w2)} h=${namedHour}`);
        checked++;
      }
    }
  }
  assert.equal(checked, 72);
});

test('saved-state retries preserve original scan observation sentAt while subsequent scans advance monotonically', t => {
  const home = fixture(t);
  const file = write(home, '.codex/sessions/rollout-sentat.jsonl', [
    { type: 'session_meta', payload: { id: 'codex-sentat' } },
    { type: 'turn_context', payload: { effort: 'low' } },
    { type: 'token_usage_record', timestamp: '2026-10-20T00:10:00Z', payload: { response_id: 'sa-1', usage: { input_tokens: 40, output_tokens: 4 } } },
    { type: 'turn_context', payload: { effort: 'high' } },
    { type: 'token_usage_record', timestamp: '2026-10-20T00:20:00Z', payload: { response_id: 'sa-2', usage: { input_tokens: 50, output_tokens: 6 } } },
  ]);
  const s1 = reader.scan({ ...window, home }).state;
  const savedS1 = JSON.parse(JSON.stringify(s1));
  const b1 = reader.makeBatches(s1, '753a5a4f-c092-484b-b15e-0cfab3de4550', window.now, { sendVelocity: true });
  const t1 = Date.parse(b1[0].body.sentAt);
  assert.equal(t1, window.now);

  // Even when regenerating batches from savedS1 at a much later wall clock,
  // sentAt preserves the original scan observation timestamp t1 (never forges t_later).
  const laterNow = window.now + 300_000;
  const retryBatches = reader.makeBatches(savedS1, '753a5a4f-c092-484b-b15e-0cfab3de4550', laterNow, { sendVelocity: true });
  assert.ok(retryBatches.every(b => Date.parse(b.body.sentAt) === t1), 'regenerated retries must keep original scan observation sentAt');

  // A subsequent scan on the live state at the SAME fixed wall clock advances
  // sentAt strictly monotonically (> t1), separating later responses from stale retries.
  fs.appendFileSync(
    file,
    [
      { type: 'turn_context', payload: { model: 'gpt-6.3-astra', effort: 'high' } },
      { type: 'token_usage_record', timestamp: '2026-10-20T01:10:00Z', payload: { response_id: 'sa-3', usage: { input_tokens: 90, output_tokens: 20 } } },
    ].map(r => JSON.stringify(r)).join('\n') + '\n',
  );
  const s2 = reader.scan({ ...window, home, state: s1 }).state;
  const b2 = reader.makeBatches(s2, '753a5a4f-c092-484b-b15e-0cfab3de4550', window.now, { sendVelocity: true });
  assert.ok(b2.every(b => Date.parse(b.body.sentAt) > t1), 'subsequent scan batches must advance sentAt strictly past earlier observation');
});

test('historical velocity replay retains observation timestamp across recent scans and consecutive fixed-clock replays, and legacy state upgrades safely', t => {
  const tenant = '753a5a4f-c092-484b-b15e-0cfab3de4550';
  const home = fixture(t);
  const file = write(home, '.codex/sessions/rollout-hist-obs.jsonl', [
    { type: 'session_meta', payload: { id: 'codex-hist-obs' } },
    { type: 'token_usage_record', timestamp: '2026-10-20T00:10:00Z', payload: { response_id: 'ho-1', usage: { input_tokens: 90, output_tokens: 10 } } },
  ]);
  const oct31 = Date.parse('2026-10-31T00:00:00Z');
  // Out-of-window historical velocity backfill (Oct 20 with clock fixed at Oct 31 -> cutoff Oct 23)
  let st = restart(home, reader.scan({
    home, env: {}, now: oct31, command: 'velocity-backfill',
    since: '2026-10-20T00:00:00Z', until: '2026-10-20T02:00:00Z', config: { sendVelocity: true },
  }).state);
  const b1 = reader.makeBatches(st, tenant, oct31, { sendVelocity: true }, true);
  assert.equal(Date.parse(b1[0].body.sentAt), oct31);

  // Consecutive historical velocity backfill at the SAME fixed clock with changed counters MUST advance sentAt strictly!
  fs.appendFileSync(
    file,
    JSON.stringify({ type: 'token_usage_record', timestamp: '2026-10-20T00:20:00Z', payload: { response_id: 'ho-2', usage: { input_tokens: 45, output_tokens: 5 } } }) + '\n',
  );
  st = restart(home, reader.scan({
    home, env: {}, state: st, now: oct31, command: 'velocity-backfill',
    since: '2026-10-20T00:00:00Z', until: '2026-10-20T02:00:00Z', config: { sendVelocity: true },
  }).state);
  const b2 = reader.makeBatches(st, tenant, oct31, { sendVelocity: true }, true);
  const t2 = Date.parse(b2[0].body.sentAt);
  assert.ok(t2 > oct31, 'consecutive historical velocity backfill must advance observation timestamp');

  // Normal recent-window scan 5 minutes later MUST retain the historical pending velocity timestamp (not forge oct31 + 5m)!
  const later = oct31 + 300_000;
  st = restart(home, reader.scan({ home, env: {}, state: st, now: later, config: { sendVelocity: true } }).state);
  const b3 = reader.makeBatches(st, tenant, later, { sendVelocity: true }, true);
  assert.equal(Date.parse(b3[0].body.sentAt), t2, 'normal scan after historical backfill must preserve historical velocity observation timestamp');

  // Pre-upgrade legacy state (no pendingAt/velocityPendingAt/lastObservedMs),
  // even when a transcript timestamp sits ahead of the scan clock (clock skew),
  // MUST order at epoch 0 so it never supersedes a post-upgrade confirmation.
  const home2 = fixture(t);
  write(home2, '.codex/sessions/rollout-legacy-upgrade.jsonl', [
    { type: 'session_meta', payload: { id: 'codex-legacy-upgrade' } },
    { type: 'token_usage_record', timestamp: '2026-10-20T01:01:00Z', payload: { response_id: 'lu-1', usage: { input_tokens: 90, output_tokens: 10 } } },
  ]);
  const skewScanNow = Date.parse('2026-10-20T01:00:05Z');
  const legacyState = JSON.parse(JSON.stringify(reader.scan({
    home: home2, env: {}, since: '2026-10-20T00:00:00Z', until: '2026-10-20T02:00:00Z', now: skewScanNow,
  }).state));
  delete legacyState.pendingAt;
  delete legacyState.velocityPendingAt;
  delete legacyState.lastObservedMs;
  const statePath = `${home2}/legacy-state.json`;
  fs.writeFileSync(statePath, JSON.stringify(legacyState));
  const loaded = reader.readState(statePath);
  const upgradedLater = skewScanNow + 300_000;
  const legacyBatches = reader.makeBatches(loaded, tenant, upgradedLater, { sendVelocity: true });
  assert.ok(legacyBatches.length >= 2);
  for (const b of legacyBatches) {
    assert.equal(Date.parse(b.body.sentAt), 0, `legacy retry sentAt ${b.body.sentAt} must order before any confirmation even under clock skew`);
  }
});

test('partial backfill preserves out-of-window explicit usage and heals pre-R28 polluted checkpoints (R27 B2)', t => {
  const tenant = '753a5a4f-c092-484b-b15e-0cfab3de4550';
  const A = 'gpt-6.3-astra';
  const B = 'gpt-6-astra';
  const X = 'unknown';
  const H1 = '2026-12-31T01:00:01Z';
  const H2 = '2026-12-31T02:00:01Z';
  const dayStart = '2026-12-31T00:00:00Z';
  const dayEnd = '2027-01-01T00:00:00Z';
  const partialEnd = '2026-12-31T02:00:00Z';
  const scanNow1 = Date.parse('2026-12-31T03:01:00Z');
  const scanNow2 = Date.parse('2026-12-31T03:02:00Z');
  const token = (id, model, n, timestamp) => ({
    type: 'token_usage_record',
    timestamp,
    payload: { response_id: id, model, usage: { input_tokens: 14 * n, cached_input_tokens: 0, cache_write_input_tokens: 0, output_tokens: n } },
  });
  const hoursOf = s => Object.values(s.hours).filter(r => r.requests > 0).map(r => `${r.hour.slice(11, 13)}/${r.model}/${r.output}`).sort();
  const velOf = s => Object.values(s.velocity).filter(r => r.replies > 0).map(r => `${r.hour.slice(11, 13)}/${r.model}/${r.output}`).sort();
  const ack = (s, batches) => {
    for (const b of batches) {
      for (const k of b.keys ?? []) delete s.pending[k];
      for (const k of b.velocityKeys ?? []) delete s.velocityPending[k];
    }
    return s;
  };

  // Case 1: H1/A=20 + H2/A=17 -> full-day scan + ack -> partial backfill [00:00, 02:00)
  // MUST keep H2/A=17 intact in both hours & velocity and emit NO H2/A=0 row.
  {
    const home = fixture(t);
    const file = fs.realpathSync(write(home, '.codex/sessions/rollout-r27-b2-both.jsonl', [
      { type: 'session_meta', payload: { id: 'codex-r27-b2-both' } },
      token('a', A, 20, H1),
      token('b', A, 17, H2),
    ]));
    let s1 = reader.scan({ home, env: {}, since: dayStart, until: dayEnd, now: scanNow1, config: { sendVelocity: true } }).state;
    assert.deepEqual(s1.files[file].fallback, {}, 'explicit token_usage_record must never populate file.fallback');
    const b1 = reader.makeBatches(s1, tenant, scanNow1, { sendVelocity: true });
    s1 = restart(home, ack(s1, b1));

    const s2 = reader.scan({ home, env: {}, state: s1, backfill: true, since: dayStart, until: partialEnd, now: scanNow2, config: { sendVelocity: true } }).state;
    const b2 = reader.makeBatches(s2, tenant, scanNow2, { sendVelocity: true });
    const u2Rows = b2.flatMap(b => b.body.hours ?? []);
    const v2Rows = b2.flatMap(b => b.body.velocity ?? []);
    assert.deepEqual(u2Rows.map(r => `${r.hour.slice(11, 13)}/${r.model}/${r.output}`), ['01/gpt-6.3-astra/20']);
    assert.deepEqual(v2Rows.map(r => `${r.hour.slice(11, 13)}/${r.model}/${r.output}`), ['01/gpt-6.3-astra/20']);
    assert.deepEqual(hoursOf(s2), ['01/gpt-6.3-astra/20', '02/gpt-6.3-astra/17']);
    assert.deepEqual(velOf(s2), ['01/gpt-6.3-astra/20', '02/gpt-6.3-astra/17']);
  }

  // Case 2: H2-only (H2/A=17) -> full-day scan + ack -> partial backfill [00:00, 02:00)
  // MUST emit zero usage/velocity rows for H2/A and keep all 255 tokens intact.
  {
    const home = fixture(t);
    write(home, '.codex/sessions/rollout-r27-b2-h2only.jsonl', [
      { type: 'session_meta', payload: { id: 'codex-r27-b2-h2only' } },
      token('b', A, 17, H2),
    ]);
    let s1 = reader.scan({ home, env: {}, since: dayStart, until: dayEnd, now: scanNow1, config: { sendVelocity: true } }).state;
    const b1 = reader.makeBatches(s1, tenant, scanNow1, { sendVelocity: true });
    s1 = restart(home, ack(s1, b1));

    const s2 = reader.scan({ home, env: {}, state: s1, backfill: true, since: dayStart, until: partialEnd, now: scanNow2, config: { sendVelocity: true } }).state;
    const b2 = reader.makeBatches(s2, tenant, scanNow2, { sendVelocity: true });
    assert.deepEqual(b2.flatMap(b => b.body.hours ?? []), []);
    assert.deepEqual(b2.flatMap(b => b.body.velocity ?? []), []);
    assert.deepEqual(hoursOf(s2), ['02/gpt-6.3-astra/17']);
    assert.deepEqual(velOf(s2), ['02/gpt-6.3-astra/17']);
  }

  // Case 3: Model-reconciliation variants (both multi-model tc(B) + X and single-model X->A)
  for (const withB of [true, false]) {
    const home = fixture(t);
    write(home, `.codex/sessions/rollout-r27-b2-rec-${withB}.jsonl`, [
      { type: 'session_meta', payload: { id: `codex-r27-b2-rec-${withB}` } },
      token('a', A, 20, H1),
      ...(withB ? [{ type: 'turn_context', payload: { model: B } }] : []),
      token('d', X, 5, H2),
    ]);
    let s1 = reader.scan({ home, env: {}, since: dayStart, until: dayEnd, now: scanNow1, config: { sendVelocity: true } }).state;
    const b1 = reader.makeBatches(s1, tenant, scanNow1, { sendVelocity: true });
    s1 = restart(home, ack(s1, b1));

    const s2 = reader.scan({ home, env: {}, state: s1, backfill: true, since: dayStart, until: partialEnd, now: scanNow2, config: { sendVelocity: true } }).state;
    const b2 = reader.makeBatches(s2, tenant, scanNow2, { sendVelocity: true });
    const u2Rows = b2.flatMap(b => b.body.hours ?? []);
    const v2Rows = b2.flatMap(b => b.body.velocity ?? []);
    assert.deepEqual(u2Rows.map(r => `${r.hour.slice(11, 13)}/${r.model}/${r.output}`), ['01/gpt-6.3-astra/20']);
    assert.deepEqual(v2Rows.map(r => `${r.hour.slice(11, 13)}/${r.model}/${r.output}`), ['01/gpt-6.3-astra/20']);
    const expH2 = withB ? '02/unknown/5' : '02/gpt-6.3-astra/5';
    assert.deepEqual(hoursOf(s2), ['01/gpt-6.3-astra/20', expH2]);
    assert.deepEqual(velOf(s2), ['01/gpt-6.3-astra/20', expH2]);
  }

  // Case 4: Pre-R28 polluted persisted checkpoint (context.records=true with explicit
  // H1/H2 entries lingering in file.fallback & file.reconciledFallback) heals cleanly
  // BOTH through readState() AND through direct scan({ state })!
  for (const viaDisk of [true, false]) {
    const home = fixture(t);
    const file = fs.realpathSync(write(home, `.codex/sessions/rollout-r27-b2-heal-${viaDisk}.jsonl`, [
      { type: 'session_meta', payload: { id: `codex-r27-b2-heal-${viaDisk}` } },
      token('a', A, 20, H1),
      token('b', A, 17, H2),
    ]));
    let s1 = reader.scan({ home, env: {}, since: dayStart, until: dayEnd, now: scanNow1, config: { sendVelocity: true } }).state;
    const b1 = reader.makeBatches(s1, tenant, scanNow1, { sendVelocity: true });
    s1 = ack(s1, b1);
    const polluted = JSON.parse(JSON.stringify(s1));
    assert.equal(polluted.files[file].context.records, true);
    for (const [k, row] of Object.entries(polluted.hours)) {
      polluted.files[file].fallback[k] = {
        requests: row.requests, freshInput: row.freshInput, cacheRead: row.cacheRead, cacheWrite: row.cacheWrite, output: row.output,
      };
      polluted.files[file].reconciledFallback = {
        ['fake-from-' + k]: {
          toKey: k,
          counts: { requests: row.requests, freshInput: row.freshInput, cacheRead: row.cacheRead, cacheWrite: row.cacheWrite, output: row.output },
        },
      };
    }
    let loaded = polluted;
    if (viaDisk) {
      const p = `${home}/polluted-state.json`;
      fs.writeFileSync(p, JSON.stringify(polluted));
      loaded = reader.readState(p);
      assert.deepEqual(loaded.files[file].fallback, {}, 'readState() must strip pre-R28 explicit-record fallback pollution');
      assert.equal(loaded.files[file].reconciledFallback, undefined);
    }
    const s2 = reader.scan({ home, env: {}, state: loaded, backfill: true, since: dayStart, until: partialEnd, now: scanNow2, config: { sendVelocity: true } }).state;
    const b2 = reader.makeBatches(s2, tenant, scanNow2, { sendVelocity: true });
    assert.deepEqual(b2.flatMap(b => b.body.hours ?? []).map(r => `${r.hour.slice(11, 13)}/${r.model}/${r.output}`), ['01/gpt-6.3-astra/20']);
    assert.deepEqual(hoursOf(s2), ['01/gpt-6.3-astra/20', '02/gpt-6.3-astra/17']);
    assert.deepEqual(velOf(s2), ['01/gpt-6.3-astra/20', '02/gpt-6.3-astra/17']);
  }

  // Case 5 (control): genuine token_count fallback (context.records=false) STILL
  // populates file.fallback and retracts cleanly when token_usage_record arrives!
  {
    const home = fixture(t);
    const tc = (n, ts) => ({
      type: 'event_msg', timestamp: ts,
      payload: { type: 'token_count', info: { total_token_usage: { input_tokens: 14 * n, cached_input_tokens: 0, cache_write_input_tokens: 0, output_tokens: n, reasoning_output_tokens: 0, total_tokens: 15 * n } } },
    });
    const file = fs.realpathSync(write(home, '.codex/sessions/rollout-r27-b2-fallback-ctrl.jsonl', [
      { type: 'session_meta', payload: { id: 'codex-r27-b2-fallback-ctrl' } },
      { type: 'turn_context', payload: { model: A } },
      tc(0, H2),
      tc(30, H2),
    ]));
    let s1 = reader.scan({ home, env: {}, since: dayStart, until: dayEnd, now: scanNow1, config: { sendVelocity: true } }).state;
    assert.equal(s1.files[file].context.records, false);
    assert.equal(Object.keys(s1.files[file].fallback).length, 1);
    const b1 = reader.makeBatches(s1, tenant, scanNow1, { sendVelocity: true });
    s1 = restart(home, ack(s1, b1));

    fs.appendFileSync(file, JSON.stringify(token('a', A, 20, H1)) + '\n');
    const s2 = reader.scan({ home, env: {}, state: s1, since: dayStart, until: dayEnd, now: scanNow2, config: { sendVelocity: true } }).state;
    assert.equal(s2.files[file].context.records, true);
    assert.deepEqual(s2.files[file].fallback, {});
    assert.deepEqual(hoursOf(s2), ['01/gpt-6.3-astra/20']);
    assert.deepEqual(velOf(s2), ['01/gpt-6.3-astra/20']);
  }
});

test('partial backfill preserves incremental cursor and out-of-window fallback for normal catch-up (R28 B1)', async t => {
  const tenant = '753a5a4f-c092-484b-b15e-0cfab3de4550';
  const A = 'gpt-6.3-astra';
  const B = 'gpt-6-astra';
  const X = 'unknown';
  const H1 = '2026-12-31T01:00:01Z';
  const H2 = '2026-12-31T02:00:01Z';
  const dayStart = '2026-12-31T00:00:00Z';
  const partialEnd = '2026-12-31T02:00:00Z';
  const t1 = Date.parse('2026-12-31T03:01:00Z');
  const t2 = Date.parse('2026-12-31T03:02:00Z');
  const t3 = Date.parse('2026-12-31T03:03:00Z');
  const tc = (n, ts) => ({
    type: 'event_msg', timestamp: ts,
    payload: { type: 'token_count', info: { total_token_usage: { input_tokens: 14 * n, cached_input_tokens: 0, cache_write_input_tokens: 0, output_tokens: n, reasoning_output_tokens: 0, total_tokens: 15 * n } } },
  });
  const token = (id, model, n, timestamp) => ({
    type: 'token_usage_record', timestamp,
    payload: { response_id: id, model, usage: { input_tokens: 14 * n, cached_input_tokens: 0, cache_write_input_tokens: 0, output_tokens: n } },
  });
  const hoursOf = s => Object.values(s.hours).filter(r => r.requests > 0).map(r => `${r.hour.slice(11, 13)}/${r.model}/${r.output}`).sort();
  const velOf = s => Object.values(s.velocity).filter(r => r.replies > 0).map(r => `${r.hour.slice(11, 13)}/${r.model}/${r.output}`).sort();
  const ack = (s, batches) => {
    for (const b of batches) {
      for (const k of b.keys ?? []) delete s.pending[k];
      for (const k of b.velocityKeys ?? []) delete s.velocityPending[k];
    }
    return s;
  };
  const applyCloud = (dbU, dbV, batches) => {
    for (const b of batches) {
      for (const r of b.body.hours ?? []) {
        const k = `${r.hour.slice(11, 13)}/${r.model}`;
        if (r.requests > 0) dbU.set(k, r.output); else dbU.delete(k);
      }
      for (const r of b.body.velocity ?? []) {
        const k = `${r.hour.slice(11, 13)}/${r.model}`;
        if (r.replies > 0) dbV.set(k, r.output); else dbV.delete(k);
      }
    }
  };
  const sortedMap = m => [...m.entries()].map(([k, v]) => `${k}/${v}`).sort();

  // Variant 1: Genuine H2 fallback (30) replaced by appended H2/A=17 BEFORE partial backfill [00:00, 02:00)
  // -> partial backfill keeps H2/A=30 intact & cursor at prior offset -> ordinary run catches up to H2/A=17 (255 tokens).
  {
    const home = fixture(t);
    const dbU = new Map(), dbV = new Map();
    const file = fs.realpathSync(write(home, '.codex/sessions/rollout-r28-v1.jsonl', [
      { type: 'session_meta', payload: { id: 'r28-v1' } },
      { type: 'turn_context', payload: { model: A } },
      tc(0, H2),
      tc(30, H2),
    ]));
    const initialSize = fs.statSync(file).size;
    let st = reader.scan({ home, env: {}, now: t1, config: { sendVelocity: true } }).state;
    const b1 = reader.makeBatches(st, tenant, t1, { sendVelocity: true });
    applyCloud(dbU, dbV, b1);
    st = restart(home, ack(st, b1));
    assert.deepEqual(sortedMap(dbU), ['02/gpt-6.3-astra/30']);
    assert.deepEqual(sortedMap(dbV), ['02/gpt-6.3-astra/30']);

    fs.appendFileSync(file, JSON.stringify(token('b', A, 17, H2)) + '\n');
    st = reader.scan({ home, env: {}, state: st, backfill: true, since: dayStart, until: partialEnd, now: t2, config: { sendVelocity: true } }).state;
    assert.equal(st.files[file].offset, initialSize, 'partial backfill must not advance cursor past unseen out-of-window record');
    const b2 = reader.makeBatches(st, tenant, t2, { sendVelocity: true });
    applyCloud(dbU, dbV, b2);
    st = restart(home, ack(st, b2));
    assert.deepEqual(sortedMap(dbU), ['02/gpt-6.3-astra/30']);
    assert.deepEqual(sortedMap(dbV), ['02/gpt-6.3-astra/30']);

    const r3 = reader.scan({ home, env: {}, state: st, now: t3, config: { sendVelocity: true } });
    assert.ok(r3.stats.bytesRead > 0, 'subsequent ordinary run must read newly appended out-of-window record');
    const b3 = reader.makeBatches(r3.state, tenant, t3, { sendVelocity: true });
    applyCloud(dbU, dbV, b3);
    st = restart(home, ack(r3.state, b3));
    assert.deepEqual(hoursOf(st), ['02/gpt-6.3-astra/17']);
    assert.deepEqual(velOf(st), ['02/gpt-6.3-astra/17']);
    assert.deepEqual(sortedMap(dbU), ['02/gpt-6.3-astra/17']);
    assert.deepEqual(sortedMap(dbV), ['02/gpt-6.3-astra/17']);
  }

  // Variant 2: Genuine H2 fallback (30) replaced by appended H1/A=20 + task_complete(H1) + H2/A=17
  // BEFORE partial backfill [00:00, 02:00) -> ordinary catch-up yields exact 555 tokens & turns=1 (zero double-count).
  {
    const home = fixture(t);
    const dbU = new Map(), dbV = new Map();
    const file = fs.realpathSync(write(home, '.codex/sessions/rollout-r28-v2.jsonl', [
      { type: 'session_meta', payload: { id: 'r28-v2' } },
      { type: 'turn_context', payload: { model: A } },
      tc(0, H2),
      tc(30, H2),
    ]));
    let st = reader.scan({ home, env: {}, now: t1, config: { sendVelocity: true } }).state;
    const b1 = reader.makeBatches(st, tenant, t1, { sendVelocity: true });
    applyCloud(dbU, dbV, b1);
    st = restart(home, ack(st, b1));

    fs.appendFileSync(file, [
      { type: 'event_msg', timestamp: '2026-12-31T01:00:05Z', payload: { type: 'task_complete', duration_ms: 1200, time_to_first_token_ms: 150 } },
      token('a', A, 20, H1),
      token('b', A, 17, H2),
    ].map(r => JSON.stringify(r)).join('\n') + '\n');

    st = reader.scan({ home, env: {}, state: st, backfill: true, since: dayStart, until: partialEnd, now: t2, config: { sendVelocity: true } }).state;
    const b2 = reader.makeBatches(st, tenant, t2, { sendVelocity: true });
    applyCloud(dbU, dbV, b2);
    st = restart(home, ack(st, b2));

    const r3 = reader.scan({ home, env: {}, state: st, now: t3, config: { sendVelocity: true } });
    const b3 = reader.makeBatches(r3.state, tenant, t3, { sendVelocity: true });
    applyCloud(dbU, dbV, b3);
    st = restart(home, ack(r3.state, b3));
    assert.deepEqual(hoursOf(st), ['01/gpt-6.3-astra/20', '02/gpt-6.3-astra/17']);
    assert.deepEqual(velOf(st), ['01/gpt-6.3-astra/20', '02/gpt-6.3-astra/17']);
    assert.deepEqual(sortedMap(dbU), ['01/gpt-6.3-astra/20', '02/gpt-6.3-astra/17']);
    assert.deepEqual(sortedMap(dbV), ['01/gpt-6.3-astra/20', '02/gpt-6.3-astra/17']);
    const h1Vel = Object.values(st.velocity).find(r => r.hour.startsWith('2026-12-31T01:'));
    assert.equal(h1Vel.turns, 1, 'in-window task_complete must not double-count on ordinary catch-up');
    assert.equal(h1Vel.turnMs, 1200);
    assert.equal(st.velocityReplays, undefined, 'replayProgress must clean up after ordinary catch-up reaches EOF');
  }

  // Variant 3: Existing explicit H1/A=20 followed by appended tc(B) + H2/X=5 BEFORE partial backfill [00:00, 02:00)
  // (no fallback transition!) -> ordinary run catches up to H1/A=20 + H2/X=5 (375 tokens) in BOTH tables!
  {
    const home = fixture(t);
    const dbU = new Map(), dbV = new Map();
    const file = fs.realpathSync(write(home, '.codex/sessions/rollout-r28-v3.jsonl', [
      { type: 'session_meta', payload: { id: 'r28-v3' } },
      token('a', A, 20, H1),
    ]));
    let st = reader.scan({ home, env: {}, now: t1, config: { sendVelocity: true } }).state;
    const b1 = reader.makeBatches(st, tenant, t1, { sendVelocity: true });
    applyCloud(dbU, dbV, b1);
    st = restart(home, ack(st, b1));

    fs.appendFileSync(file, [
      { type: 'turn_context', payload: { model: B } },
      token('d', X, 5, H2),
    ].map(r => JSON.stringify(r)).join('\n') + '\n');

    st = reader.scan({ home, env: {}, state: st, backfill: true, since: dayStart, until: partialEnd, now: t2, config: { sendVelocity: true } }).state;
    const b2 = reader.makeBatches(st, tenant, t2, { sendVelocity: true });
    applyCloud(dbU, dbV, b2);
    st = restart(home, ack(st, b2));

    const r3 = reader.scan({ home, env: {}, state: st, now: t3, config: { sendVelocity: true } });
    assert.ok(r3.stats.bytesRead > 0);
    const b3 = reader.makeBatches(r3.state, tenant, t3, { sendVelocity: true });
    applyCloud(dbU, dbV, b3);
    st = restart(home, ack(r3.state, b3));
    assert.deepEqual(hoursOf(st), ['01/gpt-6.3-astra/20', '02/unknown/5']);
    assert.deepEqual(velOf(st), ['01/gpt-6.3-astra/20', '02/unknown/5']);
    assert.deepEqual(sortedMap(dbU), ['01/gpt-6.3-astra/20', '02/unknown/5']);
    assert.deepEqual(sortedMap(dbV), ['01/gpt-6.3-astra/20', '02/unknown/5']);
  }

  // Variant 4: Brand-new file with H1/A=20 + H2/A=17 seen FIRST by partial backfill [00:00, 02:00),
  // AND end-to-end runPass() checkpoint persistence through backfill -> ordinary run!
  {
    const home = fixture(t);
    const dbU = new Map(), dbV = new Map();
    const file = fs.realpathSync(write(home, '.codex/sessions/rollout-r28-v4.jsonl', [
      { type: 'session_meta', payload: { id: 'r28-v4' } },
      token('a', A, 20, H1),
      token('b', A, 17, H2),
    ]));
    const st1 = reader.scan({ home, env: {}, backfill: true, since: dayStart, until: partialEnd, now: t2, config: { sendVelocity: true } }).state;
    assert.equal(st1.files[file].offset, 0, 'brand-new file with out-of-window record must stay at offset 0 for ordinary catch-up');
    const b1 = reader.makeBatches(st1, tenant, t2, { sendVelocity: true });
    applyCloud(dbU, dbV, b1);
    const st1Saved = restart(home, ack(st1, b1));

    const r2 = reader.scan({ home, env: {}, state: st1Saved, now: t3, config: { sendVelocity: true } });
    const b2 = reader.makeBatches(r2.state, tenant, t3, { sendVelocity: true });
    applyCloud(dbU, dbV, b2);
    assert.deepEqual(hoursOf(r2.state), ['01/gpt-6.3-astra/20', '02/gpt-6.3-astra/17']);
    assert.deepEqual(velOf(r2.state), ['01/gpt-6.3-astra/20', '02/gpt-6.3-astra/17']);
    assert.deepEqual(sortedMap(dbU), ['01/gpt-6.3-astra/20', '02/gpt-6.3-astra/17']);
    assert.deepEqual(sortedMap(dbV), ['01/gpt-6.3-astra/20', '02/gpt-6.3-astra/17']);

    // End-to-end runPass() (persisted state.json on disk) with Variant 1:
    const home5 = fixture(t);
    const f5 = fs.realpathSync(write(home5, '.codex/sessions/rollout-r28-runpass.jsonl', [
      { type: 'session_meta', payload: { id: 'r28-runpass' } },
      { type: 'turn_context', payload: { model: A } },
      tc(0, H2),
      tc(30, H2),
    ]));
    const cfg = { sendVelocity: true, dryRun: true };
    await reader.runPass({ home: home5, env: {}, now: t1, command: 'run', config: cfg });
    fs.appendFileSync(f5, JSON.stringify(token('b', A, 17, H2)) + '\n');
    await reader.runPass({ home: home5, env: {}, now: t2, command: 'backfill', since: dayStart, until: partialEnd, config: cfg });
    const catchup = await reader.runPass({ home: home5, env: {}, now: t3, command: 'run', config: cfg });
    assert.ok(catchup.stats.bytesRead > 0);
    assert.deepEqual(hoursOf(catchup.state), ['02/gpt-6.3-astra/17']);
    assert.deepEqual(velOf(catchup.state), ['02/gpt-6.3-astra/17']);
  }
});

test('reset files preserve same-session out-of-window fallback, Antigravity pendingAg keeps velocity, and task_complete dedups across inode replacement (R29 B1/B2/S6)', async t => {
  const tenant = '753a5a4f-c092-484b-b15e-0cfab3de4550';
  const A = 'gpt-6.3-astra';
  const H1 = '2026-12-31T01:00:01Z';
  const H2 = '2026-12-31T02:00:01Z';
  const dayStart = '2026-12-31T00:00:00Z';
  const partialEnd = '2026-12-31T02:00:00Z';
  const t1 = Date.parse('2026-12-31T03:01:00Z');
  const t2 = Date.parse('2026-12-31T03:02:00Z');
  const t3 = Date.parse('2026-12-31T03:03:00Z');
  const t4 = Date.parse('2026-12-31T03:04:00Z');
  const tc = (n, ts) => ({
    type: 'event_msg', timestamp: ts,
    payload: { type: 'token_count', info: { total_token_usage: { input_tokens: 14 * n, cached_input_tokens: 0, cache_write_input_tokens: 0, output_tokens: n, reasoning_output_tokens: 0, total_tokens: 15 * n } } },
  });
  const token = (id, model, n, timestamp) => ({
    type: 'token_usage_record', timestamp,
    payload: { response_id: id, model, usage: { input_tokens: 14 * n, cached_input_tokens: 0, cache_write_input_tokens: 0, output_tokens: n } },
  });
  const hoursOf = s => Object.values(s.hours).filter(r => r.requests > 0).map(r => `${r.sessionKey}/${r.hour.slice(11, 13)}/${r.model}/${r.output}/${r.requests}`).sort();
  const velOf = s => Object.values(s.velocity).filter(r => r.replies > 0).map(r => `${r.sessionKey}/${r.hour.slice(11, 13)}/${r.model}/${r.output}/${r.replies}`).sort();
  const ack = (s, batches) => {
    for (const b of batches) {
      for (const k of b.keys ?? []) delete s.pending[k];
      for (const k of b.velocityKeys ?? []) delete s.velocityPending[k];
    }
    return s;
  };
  const replaceAtomic = (file, lines) => {
    const tmp = `${file}.tmp.${process.pid}.${Math.random().toString(16).slice(2)}`;
    fs.writeFileSync(tmp, lines.map(r => JSON.stringify(r)).join('\n') + '\n');
    fs.renameSync(tmp, file);
  };

  // R29 B1a: New-inode atomic replacement with appended explicit H2/A=17 before partial backfill [00:00, 02:00)
  // MUST withdraw prior H2/A=30 fallback and converge to exact 255 tokens (1 req / 1 reply) on ordinary catch-up!
  for (const mode of ['new-inode', 'same-inode-truncate', 'truncate-to-in-window']) {
    const home = fixture(t);
    const initialRows = [
      { type: 'session_meta', payload: { id: `r29-${mode}` } },
      { type: 'turn_context', payload: { model: A } },
      tc(0, H2),
      tc(30, H2),
    ];
    const file = fs.realpathSync(write(home, `.codex/sessions/rollout-r29-${mode}.jsonl`, initialRows));
    let st = reader.scan({ home, env: {}, now: t1, config: { sendVelocity: true } }).state;
    st = restart(home, ack(st, reader.makeBatches(st, tenant, t1, { sendVelocity: true })));
    assert.deepEqual(hoursOf(st), [`r29-${mode}/02/gpt-6.3-astra/30/1`]);

    if (mode === 'new-inode') {
      replaceAtomic(file, [...initialRows, token('b', A, 17, H2)]);
    } else if (mode === 'same-inode-truncate') {
      fs.writeFileSync(file, [initialRows[0], token('b', A, 17, H2)].map(r => JSON.stringify(r)).join('\n') + '\n');
    } else {
      fs.writeFileSync(file, [initialRows[0], token('a', A, 20, H1)].map(r => JSON.stringify(r)).join('\n') + '\n');
    }

    st = reader.scan({ home, env: {}, state: st, backfill: true, since: dayStart, until: partialEnd, now: t2, config: { sendVelocity: true } }).state;
    st = restart(home, ack(st, reader.makeBatches(st, tenant, t2, { sendVelocity: true })));

    const r3 = reader.scan({ home, env: {}, state: st, now: t3, config: { sendVelocity: true } });
    st = restart(home, ack(r3.state, reader.makeBatches(r3.state, tenant, t3, { sendVelocity: true })));
    const r4 = reader.scan({ home, env: {}, state: st, now: t4, config: { sendVelocity: true } });
    assert.equal(r4.stats.bytesRead, 0);

    const exp = mode === 'truncate-to-in-window'
      ? [`r29-${mode}/01/gpt-6.3-astra/20/1`]
      : [`r29-${mode}/02/gpt-6.3-astra/17/1`];
    assert.deepEqual(hoursOf(r4.state), exp, `R29 B1 ${mode} usage mismatch`);
    assert.deepEqual(velOf(r4.state), exp, `R29 B1 ${mode} velocity mismatch`);
  }

  // R29 B1b: Unrelated replacement session overwriting the same file path MUST NOT
  // withdraw the prior session's out-of-window fallback (both via partial backfill AND direct ordinary run)!
  for (const viaBackfill of [true, false]) {
    const home = fixture(t);
    const file = fs.realpathSync(write(home, `.codex/sessions/rollout-r29-unrel-${viaBackfill}.jsonl`, [
      { type: 'session_meta', payload: { id: 'r29-orig' } },
      { type: 'turn_context', payload: { model: A } },
      tc(0, H2),
      tc(30, H2),
    ]));
    let st = reader.scan({ home, env: {}, now: t1, config: { sendVelocity: true } }).state;
    st = restart(home, ack(st, reader.makeBatches(st, tenant, t1, { sendVelocity: true })));

    replaceAtomic(file, [
      { type: 'session_meta', payload: { id: 'r29-other' } },
      token('c', A, 10, H2),
    ]);
    if (viaBackfill) {
      st = reader.scan({ home, env: {}, state: st, backfill: true, since: dayStart, until: partialEnd, now: t2, config: { sendVelocity: true } }).state;
      st = restart(home, ack(st, reader.makeBatches(st, tenant, t2, { sendVelocity: true })));
    }
    st = reader.scan({ home, env: {}, state: st, now: t3, config: { sendVelocity: true } }).state;
    assert.deepEqual(hoursOf(st), ['r29-orig/02/gpt-6.3-astra/30/1', 'r29-other/02/gpt-6.3-astra/10/1']);
    assert.deepEqual(velOf(st), ['r29-orig/02/gpt-6.3-astra/30/1', 'r29-other/02/gpt-6.3-astra/10/1']);
  }

  // R29 B2: Antigravity deferred tool-calling PLANNER_RESPONSE (< 120s old) during partial backfill [02:00, 03:00)
  // MUST retain BOTH usage AND velocity (555 tokens, 2 requests / 2 replies) across ordinary catch-up,
  // GENERIC arrival, and delayed zero-byte flush!
  const plan = (i, ts, n, calls = []) => ({
    step_index: i, source: 'MODEL', type: 'PLANNER_RESPONSE', status: 'DONE',
    created_at: ts, model: 'gemini-4-neon-xhigh',
    input_tokens: 14 * n, cache_read_tokens: 0, output_tokens: n, tool_calls: calls,
  });
  for (const agMode of ['stale-flush', 'generic-append', 'early-catchup-then-flush']) {
    const home = fixture(t);
    const agFile = fs.realpathSync(write(home, `.gemini/antigravity/brain/r29-${agMode}/.system_generated/logs/transcript.jsonl`, [
      plan(1, '2026-12-31T01:00:01Z', 20),
      plan(2, '2026-12-31T02:59:30Z', 17, [{ name: 'read_file' }]),
    ]));
    // 03:01 UTC -> plan(2) is 90s old (< 120s threshold)
    let st = reader.scan({ home, env: {}, backfill: true, since: '2026-12-31T02:00:00Z', until: '2026-12-31T03:00:00Z', now: t1, config: { sendVelocity: true } }).state;
    st = restart(home, ack(st, reader.makeBatches(st, tenant, t1, { sendVelocity: true })));
    assert.deepEqual(hoursOf(st), []);
    assert.deepEqual(velOf(st), []);

    if (agMode === 'generic-append') {
      fs.appendFileSync(agFile, JSON.stringify({ step_index: 3, source: 'TOOL', type: 'GENERIC', status: 'DONE', created_at: '2026-12-31T02:59:35Z' }) + '\n');
      st = reader.scan({ home, env: {}, state: st, now: t2, config: { sendVelocity: true } }).state;
    } else if (agMode === 'early-catchup-then-flush') {
      // Catch up at 03:01:10 (< 120s old -> still pendingAg), then zero-byte pass at 03:03 flushes it!
      st = reader.scan({ home, env: {}, state: st, now: t1 + 10_000, config: { sendVelocity: true } }).state;
      st = restart(home, ack(st, reader.makeBatches(st, tenant, t1 + 10_000, { sendVelocity: true })));
      st = reader.scan({ home, env: {}, state: st, now: t3, config: { sendVelocity: true } }).state;
    } else {
      st = reader.scan({ home, env: {}, state: st, now: t3, config: { sendVelocity: true } }).state;
    }
    st = restart(home, ack(st, reader.makeBatches(st, tenant, t3, { sendVelocity: true })));
    st = reader.scan({ home, env: {}, state: st, now: t4, config: { sendVelocity: true } }).state;

    const expAg = [
      `r29-${agMode}/01/gemini-4-neon-xhigh/20/1`,
      `r29-${agMode}/02/gemini-4-neon-xhigh/17/1`,
    ];
    assert.deepEqual(hoursOf(st), expAg, `R29 B2 ${agMode} usage mismatch`);
    assert.deepEqual(velOf(st), expAg, `R29 B2 ${agMode} velocity mismatch`);
  }

  // Section 6: Atomic new-inode replacement of a byte-identical Codex transcript containing
  // task_complete MUST NOT duplicate completed turns (both after partial backfill AND after ordinary run)!
  for (const startWithBackfill of [true, false]) {
    const home = fixture(t);
    const rows = [
      { type: 'session_meta', payload: { id: `r29-turn-${startWithBackfill}` } },
      token('a', A, 20, H1),
      { type: 'event_msg', timestamp: H1, payload: { type: 'task_complete', duration_ms: 1300, time_to_first_token_ms: 200 } },
      token('b', A, 17, H2),
    ];
    const file = fs.realpathSync(write(home, `.codex/sessions/rollout-r29-turn-${startWithBackfill}.jsonl`, rows));
    let st = startWithBackfill
      ? reader.scan({ home, env: {}, backfill: true, since: dayStart, until: partialEnd, now: t1, config: { sendVelocity: true } }).state
      : reader.scan({ home, env: {}, now: t1, config: { sendVelocity: true } }).state;
    st = restart(home, ack(st, reader.makeBatches(st, tenant, t1, { sendVelocity: true })));

    replaceAtomic(file, rows);
    st = reader.scan({ home, env: {}, state: st, now: t2, config: { sendVelocity: true } }).state;
    st = restart(home, ack(st, reader.makeBatches(st, tenant, t2, { sendVelocity: true })));
    st = reader.scan({ home, env: {}, state: st, now: t3, config: { sendVelocity: true } }).state;

    assert.deepEqual(hoursOf(st), [
      `r29-turn-${startWithBackfill}/01/gpt-6.3-astra/20/1`,
      `r29-turn-${startWithBackfill}/02/gpt-6.3-astra/17/1`,
    ]);
    assert.deepEqual(velOf(st), [
      `r29-turn-${startWithBackfill}/01/gpt-6.3-astra/20/1`,
      `r29-turn-${startWithBackfill}/02/gpt-6.3-astra/17/1`,
    ]);
    const h1Vel = Object.values(st.velocity).find(r => r.hour.startsWith('2026-12-31T01:'));
    assert.equal(h1Vel.turns, 1, `R29 S6 startWithBackfill=${startWithBackfill} must retain exactly 1 completed turn`);
    assert.equal(h1Vel.turnMs, 1300);
    assert.equal(h1Vel.ttftN, 1);
    assert.equal(h1Vel.ttftMs, 200);
  }
});

test('empty resets, returning sessions, unrelated replacement sessions, and velocity-only replay inode replacement stay exact (R30 B1–B4)', t => {
  const tenant = '753a5a4f-c092-484b-b15e-0cfab3de4550';
  const A = 'gpt-6.3-astra';
  const H1 = '2026-12-31T01:00:01Z';
  const H2 = '2026-12-31T02:00:01Z';
  const dayStart = '2026-12-31T00:00:00Z';
  const partialEnd = '2026-12-31T02:00:00Z';
  const t1 = Date.parse('2026-12-31T03:01:00Z');
  const t2 = Date.parse('2026-12-31T03:02:00Z');
  const t3 = Date.parse('2026-12-31T03:03:00Z');
  const t4 = Date.parse('2026-12-31T03:04:00Z');
  const t5 = Date.parse('2026-12-31T03:05:00Z');
  const meta = id => ({ type: 'session_meta', payload: { id } });
  const ctx = { type: 'turn_context', payload: { model: A } };
  const usage = n => ({ input_tokens: 14 * n, cached_input_tokens: 0, output_tokens: n, total_tokens: 15 * n });
  const count = n => ({ type: 'event_msg', timestamp: H2, payload: { type: 'token_count', info: { total_token_usage: usage(n) } } });
  const F = id => [meta(id), ctx, count(0), count(30)];
  const E = (id, n, timestamp = H2) => ({ type: 'token_usage_record', timestamp, payload: { model: A, response_id: id, usage: usage(n) } });
  const turn = { type: 'event_msg', timestamp: H1, payload: { type: 'task_complete', duration_ms: 1300, time_to_first_token_ms: 200 } };
  const ack = (s, batches) => {
    for (const b of batches) {
      for (const k of b.keys ?? []) delete s.pending[k];
      for (const k of b.velocityKeys ?? []) delete s.velocityPending[k];
    }
    return s;
  };
  const replaceAtomic = (file, lines) => {
    const tmp = `${file}.tmp.${process.pid}.${Math.random().toString(16).slice(2)}`;
    fs.writeFileSync(tmp, typeof lines === 'string' ? lines : lines.map(r => JSON.stringify(r)).join('\n') + '\n');
    fs.renameSync(tmp, file);
  };
  const totU = s => Object.values(s.hours).reduce((n, r) => n + r.freshInput + r.cacheRead + r.cacheWrite + r.output, 0);
  const totV = s => Object.values(s.velocity).reduce((n, r) => n + r.freshInput + r.cacheRead + r.cacheWrite + r.output, 0);
  const reqU = s => Object.values(s.hours).reduce((n, r) => n + r.requests, 0);
  const repV = s => Object.values(s.velocity).reduce((n, r) => n + r.replies, 0);
  const turnsV = s => Object.values(s.velocity).reduce((n, r) => n + r.turns, 0);

  // R30 B1: Empty truncation & atomic empty replacement before partial backfill [00:00, 02:00)
  for (const emptyMode of ['truncate', 'atomic-empty']) {
    const home = fixture(t);
    const file = fs.realpathSync(write(home, `.codex/sessions/rollout-b1-${emptyMode}.jsonl`, F('s')));
    let st = reader.scan({ home, env: {}, now: t1, config: { sendVelocity: true } }).state;
    st = restart(home, ack(st, reader.makeBatches(st, tenant, t1, { sendVelocity: true })));
    assert.equal(totU(st), 450);

    if (emptyMode === 'truncate') fs.truncateSync(file, 0);
    else replaceAtomic(file, '');

    st = reader.scan({ home, env: {}, state: st, backfill: true, since: dayStart, until: partialEnd, now: t2, config: { sendVelocity: true } }).state;
    st = restart(home, ack(st, reader.makeBatches(st, tenant, t2, { sendVelocity: true })));

    fs.appendFileSync(file, [meta('s'), E('b', 17)].map(r => JSON.stringify(r)).join('\n') + '\n');
    st = reader.scan({ home, env: {}, state: st, now: t3, config: { sendVelocity: true } }).state;
    st = restart(home, ack(st, reader.makeBatches(st, tenant, t3, { sendVelocity: true })));
    st = reader.scan({ home, env: {}, state: st, now: t4, config: { sendVelocity: true } }).state;
    assert.equal(totU(st), 255, `R30 B1 ${emptyMode} usage`);
    assert.equal(totV(st), 255, `R30 B1 ${emptyMode} velocity`);
    assert.equal(reqU(st), 1);
    assert.equal(repV(st), 1);
  }

  // R30 B2: Returning session "s" after unrelated session "x" reused path (with and without partial backfill)
  for (const withBackfill of [false, true]) {
    const home = fixture(t);
    const file = fs.realpathSync(write(home, `.codex/sessions/rollout-b2-${withBackfill}.jsonl`, F('s')));
    let st = reader.scan({ home, env: {}, now: t1, config: { sendVelocity: true } }).state;
    st = restart(home, ack(st, reader.makeBatches(st, tenant, t1, { sendVelocity: true })));
    assert.equal(totU(st), 450);

    replaceAtomic(file, [meta('x'), E('z', 20)]);
    if (withBackfill) {
      st = reader.scan({ home, env: {}, state: st, backfill: true, since: dayStart, until: partialEnd, now: t2, config: { sendVelocity: true } }).state;
      st = restart(home, ack(st, reader.makeBatches(st, tenant, t2, { sendVelocity: true })));
    }
    st = reader.scan({ home, env: {}, state: st, now: t3, config: { sendVelocity: true } }).state;
    st = restart(home, ack(st, reader.makeBatches(st, tenant, t3, { sendVelocity: true })));
    assert.equal(totU(st), 750);
    assert.equal(totV(st), 750);

    replaceAtomic(file, [meta('s'), E('b', 17)]);
    st = reader.scan({ home, env: {}, state: st, now: t4, config: { sendVelocity: true } }).state;
    st = restart(home, ack(st, reader.makeBatches(st, tenant, t4, { sendVelocity: true })));
    st = reader.scan({ home, env: {}, state: st, now: t5, config: { sendVelocity: true } }).state;
    assert.equal(totU(st), 555, `R30 B2 withBackfill=${withBackfill} usage`);
    assert.equal(totV(st), 555, `R30 B2 withBackfill=${withBackfill} velocity`);
  }

  // R30 B3: Unrelated replacement sessions F("x") after [meta("s"), E("a",20,H1)] OR after F("s")
  for (const [label, initial, expected] of [
    ['explicit-then-fallback', [meta('s'), E('a', 20, H1)], 750],
    ['fallback-then-fallback', F('s'), 900],
  ]) {
    const home = fixture(t);
    const file = fs.realpathSync(write(home, `.codex/sessions/rollout-b3-${label}.jsonl`, initial));
    let st = reader.scan({ home, env: {}, now: t1, config: { sendVelocity: true } }).state;
    st = restart(home, ack(st, reader.makeBatches(st, tenant, t1, { sendVelocity: true })));

    replaceAtomic(file, F('x'));
    st = reader.scan({ home, env: {}, state: st, now: t2, config: { sendVelocity: true } }).state;
    st = restart(home, ack(st, reader.makeBatches(st, tenant, t2, { sendVelocity: true })));
    st = reader.scan({ home, env: {}, state: st, now: t3, config: { sendVelocity: true } }).state;
    assert.equal(totU(st), expected, `R30 B3 ${label} usage`);
    assert.equal(totV(st), expected, `R30 B3 ${label} velocity`);
  }

  // R30 B4: velocity-backfill followed by atomic inode replacement + ordinary runs
  // (Codex explicit+turn, Codex turn-only, Codex fallback+explicit, and Antigravity)
  for (const [label, rows, expU, expV, expRep, expTurns] of [
    ['codex-explicit-and-turn', [meta('s'), E('a', 20, H1), turn], 300, 300, 1, 1],
    ['codex-turn-only', [meta('s'), ctx, turn], 0, 0, 0, 1],
    ['codex-fallback-and-explicit', [...F('s'), E('b', 17, H1)], 255, 255, 1, 0],
  ]) {
    const home = fixture(t);
    const file = fs.realpathSync(write(home, `.codex/sessions/rollout-b4-${label}.jsonl`, rows));
    let st = reader.scan({ home, env: {}, command: 'velocity-backfill', since: dayStart, until: partialEnd, now: t1, config: { sendVelocity: true } }).state;
    st = restart(home, ack(st, reader.makeBatches(st, tenant, t1, { sendVelocity: true }, true)));

    replaceAtomic(file, rows);
    st = reader.scan({ home, env: {}, state: st, now: t2, config: { sendVelocity: true } }).state;
    st = restart(home, ack(st, reader.makeBatches(st, tenant, t2, { sendVelocity: true })));
    st = reader.scan({ home, env: {}, state: st, now: t3, config: { sendVelocity: true } }).state;
    assert.equal(totU(st), expU, `R30 B4 ${label} usage`);
    assert.equal(totV(st), expV, `R30 B4 ${label} velocity`);
    assert.equal(repV(st), expRep, `R30 B4 ${label} replies`);
    assert.equal(turnsV(st), expTurns, `R30 B4 ${label} turns`);
  }

  // R30 B4 Antigravity variant: velocity-backfill [02:00, 03:00) -> identical atomic replace -> ordinary runs
  {
    const home = fixture(t);
    const plan = (i, ts, n, calls = []) => ({
      step_index: i, source: 'MODEL', type: 'PLANNER_RESPONSE', status: 'DONE',
      created_at: ts, model: 'gemini-4-neon-xhigh',
      input_tokens: 14 * n, cache_read_tokens: 0, output_tokens: n, tool_calls: calls,
    });
    const agRows = [
      plan(1, '2026-12-31T01:00:01Z', 20),
      plan(2, '2026-12-31T02:59:30Z', 17, [{ name: 'read_file' }]),
    ];
    const agFile = fs.realpathSync(write(home, '.gemini/antigravity/brain/r30-b4-ag/.system_generated/logs/transcript.jsonl', agRows));
    let st = reader.scan({ home, env: {}, command: 'velocity-backfill', since: '2026-12-31T02:00:00Z', until: '2026-12-31T03:00:00Z', now: t1, config: { sendVelocity: true } }).state;
    st = restart(home, ack(st, reader.makeBatches(st, tenant, t1, { sendVelocity: true }, true)));

    replaceAtomic(agFile, agRows);
    st = reader.scan({ home, env: {}, state: st, now: t3, config: { sendVelocity: true } }).state;
    st = restart(home, ack(st, reader.makeBatches(st, tenant, t3, { sendVelocity: true })));
    st = reader.scan({ home, env: {}, state: st, now: t4, config: { sendVelocity: true } }).state;
    assert.equal(totU(st), 555, 'R30 B4 Antigravity usage');
    assert.equal(totV(st), 555, 'R30 B4 Antigravity velocity');
    assert.equal(reqU(st), 2);
    assert.equal(repV(st), 2);
  }
});

test('in-transcript session switches, legacy checkpoint upgrades, intervening empty scans, velocity-only fallback retraction, and bounded backfill suppression stay exact (R31 B1–B5)', t => {
  const tenant = '753a5a4f-c092-484b-b15e-0cfab3de4550';
  const A = 'gpt-6.3-astra';
  const BModel = 'gpt-6-astra';
  const H1 = '2026-12-31T01:00:01Z';
  const H2 = '2026-12-31T02:00:01Z';
  const dayStart = '2026-12-31T00:00:00Z';
  const t1 = Date.parse('2026-12-31T03:01:00Z');
  const t2 = Date.parse('2026-12-31T03:02:00Z');
  const t3 = Date.parse('2026-12-31T03:03:00Z');
  const t4 = Date.parse('2026-12-31T03:04:00Z');
  const meta = id => ({ type: 'session_meta', payload: { id } });
  const ctx = (model = A) => ({ type: 'turn_context', payload: { model } });
  const usage = n => ({ input_tokens: 14 * n, cached_input_tokens: 0, output_tokens: n, total_tokens: 15 * n });
  const count = n => ({ type: 'event_msg', timestamp: H2, payload: { type: 'token_count', info: { total_token_usage: usage(n) } } });
  const F = id => [meta(id), ctx(A), count(0), count(30)];
  const E = (id, n, timestamp = H2) => ({ type: 'token_usage_record', timestamp, payload: { model: A, response_id: id, usage: usage(n) } });
  const turn = { type: 'event_msg', timestamp: H1, payload: { type: 'task_complete', duration_ms: 1300, time_to_first_token_ms: 200 } };
  const ack = (s, batches) => {
    for (const b of batches) {
      for (const k of b.keys ?? []) delete s.pending[k];
      for (const k of b.velocityKeys ?? []) delete s.velocityPending[k];
    }
    return s;
  };
  const replaceAtomic = (file, lines) => {
    const tmp = `${file}.tmp.${process.pid}.${Math.random().toString(16).slice(2)}`;
    fs.writeFileSync(tmp, typeof lines === 'string' ? lines : lines.map(r => JSON.stringify(r)).join('\n') + '\n');
    fs.renameSync(tmp, file);
  };
  const totU = s => Object.values(s.hours).reduce((n, r) => n + r.freshInput + r.cacheRead + r.cacheWrite + r.output, 0);
  const totV = s => Object.values(s.velocity).reduce((n, r) => n + r.freshInput + r.cacheRead + r.cacheWrite + r.output, 0);
  const repV = s => Object.values(s.velocity).reduce((n, r) => n + r.replies, 0);
  const turnsV = s => Object.values(s.velocity).reduce((n, r) => n + r.turns, 0);

  // R31 B1a: Session switch within same transcript must NOT leak model from session s -> x!
  {
    const home = fixture(t);
    const file = fs.realpathSync(write(home, '.codex/sessions/rollout-r31-b1a.jsonl', [meta('s'), ctx(A), meta('x'), count(0), count(30)]));
    let st = reader.scan({ home, env: {}, now: t1, config: { sendVelocity: true } }).state;
    st = restart(home, ack(st, reader.makeBatches(st, tenant, t1, { sendVelocity: true })));
    st = reader.scan({ home, env: {}, state: st, now: t2, config: { sendVelocity: true } }).state;
    const xHours = Object.values(st.hours).filter(r => r.sessionKey === 'x' && r.requests > 0);
    assert.deepEqual(xHours.map(r => [r.model, r.output]), [['unknown', 30]]);
    const xVel = Object.values(st.velocity).filter(r => r.sessionKey === 'x' && r.replies > 0);
    assert.deepEqual(xVel.map(r => [r.model, r.output]), [['unknown', 30]]);
    // Appending turn_context(gpt-6-astra) + count(40) reconciles ALL 600 tokens of x to gpt-6-astra!
    fs.appendFileSync(file, [ctx(BModel), count(40)].map(r => JSON.stringify(r)).join('\n') + '\n');
    st = reader.scan({ home, env: {}, state: st, now: t3, config: { sendVelocity: true } }).state;
    const xHoursAfter = Object.values(st.hours).filter(r => r.sessionKey === 'x' && r.requests > 0);
    assert.deepEqual(xHoursAfter.map(r => [r.model, r.output]), [[BModel, 40]]);
    const xVelAfter = Object.values(st.velocity).filter(r => r.sessionKey === 'x' && r.replies > 0);
    assert.deepEqual(xVelAfter.map(r => [r.model, r.output]), [[BModel, 40]]);
  }

  // R31 B1b: Same-inode appends across session switches: U -> append F("x") = 750; S -> append X -> append B = 555!
  {
    const home = fixture(t);
    const file = fs.realpathSync(write(home, '.codex/sessions/rollout-r31-b1b.jsonl', [meta('s'), E('a', 20, H1)]));
    let st = reader.scan({ home, env: {}, now: t1, config: { sendVelocity: true } }).state;
    st = restart(home, ack(st, reader.makeBatches(st, tenant, t1, { sendVelocity: true })));
    fs.appendFileSync(file, F('x').map(r => JSON.stringify(r)).join('\n') + '\n');
    st = reader.scan({ home, env: {}, state: st, now: t2, config: { sendVelocity: true } }).state;
    assert.equal(totU(st), 750);
    assert.equal(totV(st), 750);

    const home2 = fixture(t);
    const file2 = fs.realpathSync(write(home2, '.codex/sessions/rollout-r31-b1c.jsonl', F('s')));
    let st2 = reader.scan({ home: home2, env: {}, now: t1, config: { sendVelocity: true } }).state;
    st2 = restart(home2, ack(st2, reader.makeBatches(st2, tenant, t1, { sendVelocity: true })));
    fs.appendFileSync(file2, [meta('x'), E('z', 20)].map(r => JSON.stringify(r)).join('\n') + '\n');
    st2 = reader.scan({ home: home2, env: {}, state: st2, now: t2, config: { sendVelocity: true } }).state;
    st2 = restart(home2, ack(st2, reader.makeBatches(st2, tenant, t2, { sendVelocity: true })));
    fs.appendFileSync(file2, [meta('s'), E('b', 17)].map(r => JSON.stringify(r)).join('\n') + '\n');
    st2 = reader.scan({ home: home2, env: {}, state: st2, now: t3, config: { sendVelocity: true } }).state;
    assert.equal(totU(st2), 555);
    assert.equal(totV(st2), 555);
  }

  // R31 B2: Upgrading a pre-R31 checkpoint (legacy [file, ts, current] seen ID) + atomic identical replacement
  // MUST stay at 450 tokens while unrelated F("x") replacement MUST still count both (900 tokens)!
  {
    const legacyDigest = x => crypto.createHash('sha256').update(x).digest('hex').slice(0, 24);
    const home = fixture(t);
    const file = fs.realpathSync(write(home, '.codex/sessions/rollout-r31-b2.jsonl', F('s')));
    let st = reader.scan({ home, env: {}, now: t1, config: { sendVelocity: true } }).state;
    st = ack(st, reader.makeBatches(st, tenant, t1, { sendVelocity: true }));
    // Simulate a pre-R31 checkpoint where seen holds ONLY legacy [file, timestamp, current]!
    const legacyKey = legacyDigest('codex:' + JSON.stringify([file, H2, usage(30)]));
    st.seen = { [legacyKey]: Math.floor(Date.parse(H2) / 3_600_000) };
    delete st.seenPacked;
    delete st.seenFormat;
    delete st.legacyFallbackFiles;
    st = restart(home, st);

    replaceAtomic(file, F('s'));
    st = reader.scan({ home, env: {}, state: st, now: t2, config: { sendVelocity: true } }).state;
    st = restart(home, ack(st, reader.makeBatches(st, tenant, t2, { sendVelocity: true })));
    st = reader.scan({ home, env: {}, state: st, now: t3, config: { sendVelocity: true } }).state;
    assert.equal(totU(st), 450, 'legacy checkpoint upgrade must not double-count same-session replacement');
    assert.equal(totV(st), 450);

    // Unrelated F("x") replacement after legacy checkpoint MUST still count both (900)!
    replaceAtomic(file, F('x'));
    st = reader.scan({ home, env: {}, state: st, now: t4, config: { sendVelocity: true } }).state;
    assert.equal(totU(st), 900);
    assert.equal(totV(st), 900);
  }

  // R31 B3: Intervening empty scan (and unrelated session scan) between velocity-backfill and restore
  // MUST retain durable velocity replay protection across Codex, Claude Code, Grok, and Antigravity!
  {
    const home = fixture(t);
    const rowsT = [meta('s'), E('a', 20, H1), turn];
    const file = fs.realpathSync(write(home, '.codex/sessions/rollout-r31-b3.jsonl', rowsT));
    let st = reader.scan({ home, env: {}, command: 'velocity-backfill', since: dayStart, until: '2026-12-31T02:00:00Z', now: t1, config: { sendVelocity: true } }).state;
    st = restart(home, ack(st, reader.makeBatches(st, tenant, t1, { sendVelocity: true }, true)));

    replaceAtomic(file, '');
    st = reader.scan({ home, env: {}, state: st, now: t2, config: { sendVelocity: true } }).state;
    st = restart(home, ack(st, reader.makeBatches(st, tenant, t2, { sendVelocity: true })));

    replaceAtomic(file, rowsT);
    st = reader.scan({ home, env: {}, state: st, now: t3, config: { sendVelocity: true } }).state;
    st = restart(home, ack(st, reader.makeBatches(st, tenant, t3, { sendVelocity: true })));
    st = reader.scan({ home, env: {}, state: st, now: t4, config: { sendVelocity: true } }).state;
    assert.equal(totU(st), 300, 'R31 B3 Codex usage');
    assert.equal(totV(st), 300, 'R31 B3 Codex velocity must not double after intervening empty scan');
    assert.equal(repV(st), 1);
    assert.equal(turnsV(st), 1);
    assert.equal(Object.keys(st.velocityReplays ?? {}).length, 0, 'caught-up replay markers must clean up');

    // Antigravity intervening empty scan variant
    const homeAg = fixture(t);
    const plan = (i, ts, n, calls = []) => ({
      step_index: i, source: 'MODEL', type: 'PLANNER_RESPONSE', status: 'DONE',
      created_at: ts, model: 'gemini-4-neon-xhigh',
      input_tokens: 14 * n, cache_read_tokens: 0, output_tokens: n, tool_calls: calls,
    });
    const agRows = [plan(1, '2026-12-31T01:00:01Z', 20), plan(2, '2026-12-31T02:59:30Z', 17, [{ name: 'read_file' }])];
    const agFile = fs.realpathSync(write(homeAg, '.gemini/antigravity/brain/r31-b3-ag/.system_generated/logs/transcript.jsonl', agRows));
    let stAg = reader.scan({ home: homeAg, env: {}, command: 'velocity-backfill', since: '2026-12-31T02:00:00Z', until: '2026-12-31T03:00:00Z', now: t1, config: { sendVelocity: true } }).state;
    stAg = restart(homeAg, ack(stAg, reader.makeBatches(stAg, tenant, t1, { sendVelocity: true }, true)));
    replaceAtomic(agFile, '');
    stAg = reader.scan({ home: homeAg, env: {}, state: stAg, now: t2, config: { sendVelocity: true } }).state;
    stAg = restart(homeAg, ack(stAg, reader.makeBatches(stAg, tenant, t2, { sendVelocity: true })));
    replaceAtomic(agFile, agRows);
    stAg = reader.scan({ home: homeAg, env: {}, state: stAg, now: t3, config: { sendVelocity: true } }).state;
    stAg = restart(homeAg, ack(stAg, reader.makeBatches(stAg, tenant, t3, { sendVelocity: true })));
    stAg = reader.scan({ home: homeAg, env: {}, state: stAg, now: t4, config: { sendVelocity: true } }).state;
    assert.equal(totU(stAg), 555);
    assert.equal(totV(stAg), 555);
    assert.equal(repV(stAg), 2);
  }

  // R31 B4: Velocity-only fallback (`S`) replaced with explicit-only (`B`) before ordinary catch-up
  // MUST retract the 450 velocity fallback tokens and converge to 255 in both tables!
  for (const interveningEmpty of [false, true]) {
    const home = fixture(t);
    const file = fs.realpathSync(write(home, `.codex/sessions/rollout-r31-b4-${interveningEmpty}.jsonl`, F('s')));
    let st = reader.scan({ home, env: {}, command: 'velocity-backfill', since: '2026-12-31T02:00:00Z', until: '2026-12-31T03:00:00Z', now: t1, config: { sendVelocity: true } }).state;
    st = restart(home, ack(st, reader.makeBatches(st, tenant, t1, { sendVelocity: true }, true)));
    assert.equal(totV(st), 450);

    if (interveningEmpty) {
      replaceAtomic(file, '');
      st = reader.scan({ home, env: {}, state: st, now: t2, config: { sendVelocity: true } }).state;
      st = restart(home, ack(st, reader.makeBatches(st, tenant, t2, { sendVelocity: true })));
    }

    replaceAtomic(file, [meta('s'), E('b', 17)]);
    st = reader.scan({ home, env: {}, state: st, now: t3, config: { sendVelocity: true } }).state;
    st = restart(home, ack(st, reader.makeBatches(st, tenant, t3, { sendVelocity: true })));
    st = reader.scan({ home, env: {}, state: st, now: t4, config: { sendVelocity: true } }).state;
    assert.equal(totU(st), 255, `R31 B4 empty=${interveningEmpty} usage`);
    assert.equal(totV(st), 255, `R31 B4 empty=${interveningEmpty} velocity`);
    assert.equal(repV(st), 1);
  }

  // R31 B5: Bounded backfill AND velocity-backfill over [02:00, 03:00) MUST NOT resurrect suppressed
  // same-session fallback (`S`) when explicit H1 usage (`U`, 300 tokens) remains outside the window!
  for (const mode of ['bounded-backfill', 'velocity-backfill', 'ordinary-then-bounded-backfill']) {
    const home = fixture(t);
    const file = fs.realpathSync(write(home, `.codex/sessions/rollout-r31-b5-${mode}.jsonl`, [meta('s'), E('a', 20, H1)]));
    let st = reader.scan({ home, env: {}, now: t1, config: { sendVelocity: true } }).state;
    st = restart(home, ack(st, reader.makeBatches(st, tenant, t1, { sendVelocity: true })));
    assert.equal(totU(st), 300);

    replaceAtomic(file, F('s'));
    if (mode === 'ordinary-then-bounded-backfill') {
      st = reader.scan({ home, env: {}, state: st, now: t2, config: { sendVelocity: true } }).state;
      st = restart(home, ack(st, reader.makeBatches(st, tenant, t2, { sendVelocity: true })));
      st = reader.scan({ home, env: {}, state: st, backfill: true, since: '2026-12-31T02:00:00Z', until: '2026-12-31T03:00:00Z', now: t3, config: { sendVelocity: true } }).state;
      st = restart(home, ack(st, reader.makeBatches(st, tenant, t3, { sendVelocity: true })));
    } else if (mode === 'velocity-backfill') {
      st = reader.scan({ home, env: {}, state: st, command: 'velocity-backfill', since: '2026-12-31T02:00:00Z', until: '2026-12-31T03:00:00Z', now: t2, config: { sendVelocity: true } }).state;
      st = restart(home, ack(st, reader.makeBatches(st, tenant, t2, { sendVelocity: true }, true)));
    } else {
      st = reader.scan({ home, env: {}, state: st, backfill: true, since: '2026-12-31T02:00:00Z', until: '2026-12-31T03:00:00Z', now: t2, config: { sendVelocity: true } }).state;
      st = restart(home, ack(st, reader.makeBatches(st, tenant, t2, { sendVelocity: true })));
    }
    st = reader.scan({ home, env: {}, state: st, now: t4, config: { sendVelocity: true } }).state;
    st = restart(home, ack(st, reader.makeBatches(st, tenant, t4, { sendVelocity: true })));
    st = reader.scan({ home, env: {}, state: st, now: t4 + 60_000, config: { sendVelocity: true } }).state;
    assert.equal(totU(st), 300, `R31 B5 ${mode} usage must stay 300`);
    assert.equal(totV(st), 300, `R31 B5 ${mode} velocity must stay 300`);
  }

  // Extra R32 edge checks:
  // (a) already-caught-up fallback+named -> velocity-backfill -> ordinary scan cleans velocityReplays completely
  {
    const home = fixture(t);
    const rows = [meta('s'), ctx(A), count(0), count(30), E('b', 17), turn];
    write(home, '.codex/sessions/rollout-r32-clean.jsonl', rows);
    let st = reader.scan({ home, env: {}, now: t1, config: { sendVelocity: true } }).state;
    st = restart(home, ack(st, reader.makeBatches(st, tenant, t1, { sendVelocity: true })));
    st = reader.scan({ home, env: {}, state: st, command: 'velocity-backfill', since: dayStart, until: '2026-12-31T03:00:00Z', now: t2, config: { sendVelocity: true } }).state;
    st = restart(home, ack(st, reader.makeBatches(st, tenant, t2, { sendVelocity: true }, true)));
    st = reader.scan({ home, env: {}, state: st, now: t3, config: { sendVelocity: true } }).state;
    assert.equal(totU(st), 255);
    assert.equal(totV(st), 255);
    assert.equal(Object.keys(st.velocityReplays ?? {}).length, 0);
  }
  // (b) velocity-backfill on unattributed fallback -> intervening empty scan -> explicit B retracts unknown velocity cleanly
  {
    const home = fixture(t);
    const file = fs.realpathSync(write(home, '.codex/sessions/rollout-r32-unk-fb.jsonl', [meta('s'), count(0), count(30)]));
    let st = reader.scan({ home, env: {}, command: 'velocity-backfill', since: '2026-12-31T02:00:00Z', until: '2026-12-31T03:00:00Z', now: t1, config: { sendVelocity: true } }).state;
    st = restart(home, ack(st, reader.makeBatches(st, tenant, t1, { sendVelocity: true }, true)));
    assert.equal(totV(st), 450);
    replaceAtomic(file, '');
    st = reader.scan({ home, env: {}, state: st, now: t2, config: { sendVelocity: true } }).state;
    st = restart(home, ack(st, reader.makeBatches(st, tenant, t2, { sendVelocity: true })));
    replaceAtomic(file, [meta('s'), E('b', 17)]);
    st = reader.scan({ home, env: {}, state: st, now: t3, config: { sendVelocity: true } }).state;
    assert.equal(totU(st), 255);
    assert.equal(totV(st), 255);
    assert.equal(Object.values(st.velocity).filter(r => r.model === 'unknown' && r.replies > 0).length, 0);
  }
  // (c) velocity-backfill on unread fallback(H1)+named(H2) -> empty scan -> restore converges cleanly with zero velocityReplays
  {
    const home = fixture(t);
    const rows = [
      meta('s'), ctx(A),
      { type: 'event_msg', timestamp: H1, payload: { type: 'token_count', info: { total_token_usage: usage(0) } } },
      { type: 'event_msg', timestamp: H1, payload: { type: 'token_count', info: { total_token_usage: usage(30) } } },
      E('b', 17, H2),
    ];
    const file = fs.realpathSync(write(home, '.codex/sessions/rollout-r32-xhour-fb.jsonl', rows));
    let st = reader.scan({ home, env: {}, command: 'velocity-backfill', since: dayStart, until: '2026-12-31T03:00:00Z', now: t1, config: { sendVelocity: true } }).state;
    st = restart(home, ack(st, reader.makeBatches(st, tenant, t1, { sendVelocity: true }, true)));
    assert.equal(totV(st), 255);
    replaceAtomic(file, '');
    st = reader.scan({ home, env: {}, state: st, now: t2, config: { sendVelocity: true } }).state;
    st = restart(home, ack(st, reader.makeBatches(st, tenant, t2, { sendVelocity: true })));
    replaceAtomic(file, rows);
    st = reader.scan({ home, env: {}, state: st, now: t3, config: { sendVelocity: true } }).state;
    assert.equal(totU(st), 255);
    assert.equal(totV(st), 255);
    assert.equal(Object.keys(st.velocityReplays ?? {}).length, 0);
  }
});

test('returning session baselines, legacy split migration & packed dedup, backfill multi-session/full-window/velocity-only records, and extended velocity fallback retraction stay exact (R32 B1–B8)', t => {
  const tenant = '753a5a4f-c092-484b-b15e-0cfab3de4550';
  const A = 'gpt-6.3-astra';
  const H1 = '2026-12-31T01:00:01Z';
  const H2 = '2026-12-31T02:00:01Z';
  const H2b = '2026-12-31T02:00:02Z';
  const dayStart = '2026-12-31T00:00:00Z';
  const t1 = Date.parse('2026-12-31T03:01:00Z');
  const t2 = Date.parse('2026-12-31T03:02:00Z');
  const t3 = Date.parse('2026-12-31T03:03:00Z');
  const t4 = Date.parse('2026-12-31T03:04:00Z');
  const t5 = Date.parse('2026-12-31T03:05:00Z');
  const meta = id => ({ type: 'session_meta', payload: { id } });
  const ctx = (model = A) => ({ type: 'turn_context', payload: { model } });
  const usage = n => ({ input_tokens: 14 * n, cached_input_tokens: 0, output_tokens: n, total_tokens: 15 * n });
  const count = (n, ts = H2) => ({ type: 'event_msg', timestamp: ts, payload: { type: 'token_count', info: { total_token_usage: usage(n) } } });
  const C40 = count(40, H2b);
  const F = id => [meta(id), ctx(A), count(0), count(30)];
  const S = F('s');
  const E = (id, n, timestamp = H2) => ({ type: 'token_usage_record', timestamp, payload: { model: A, response_id: id, usage: usage(n) } });
  const U = [meta('s'), E('a', 20, H1)];
  const B = [meta('s'), E('b', 17, H2)];
  const X = [meta('x'), E('z', 20, H2)];
  const ack = (s, batches) => {
    for (const b of batches) {
      for (const k of b.keys ?? []) delete s.pending[k];
      for (const k of b.velocityKeys ?? []) delete s.velocityPending[k];
    }
    return s;
  };
  const replaceAtomic = (file, lines) => {
    const tmp = `${file}.tmp.${process.pid}.${Math.random().toString(16).slice(2)}`;
    fs.writeFileSync(tmp, typeof lines === 'string' ? lines : lines.map(r => JSON.stringify(r)).join('\n') + '\n');
    fs.renameSync(tmp, file);
  };
  const totU = s => Object.values(s.hours).reduce((n, r) => n + r.freshInput + r.cacheRead + r.cacheWrite + r.output, 0);
  const totV = s => Object.values(s.velocity).reduce((n, r) => n + r.freshInput + r.cacheRead + r.cacheWrite + r.output, 0);
  const reqU = s => Object.values(s.hours).reduce((n, r) => n + r.requests, 0);
  const repV = s => Object.values(s.velocity).reduce((n, r) => n + r.replies, 0);
  const packedCount = s => Object.values(s.seenPacked ?? {}).reduce((n, b64) => n + Buffer.from(b64, 'base64').length / 8, 0);

  // R32 B1: Returning sessions preserve their cumulative baseline across session switches
  {
    const home = fixture(t);
    const file = fs.realpathSync(write(home, '.codex/sessions/rollout-r32-b1.jsonl', S));
    let st = reader.scan({ home, env: {}, now: t1, config: { sendVelocity: true } }).state;
    st = restart(home, ack(st, reader.makeBatches(st, tenant, t1, { sendVelocity: true })));
    fs.appendFileSync(file, X.map(r => JSON.stringify(r)).join('\n') + '\n');
    st = reader.scan({ home, env: {}, state: st, now: t2, config: { sendVelocity: true } }).state;
    st = restart(home, ack(st, reader.makeBatches(st, tenant, t2, { sendVelocity: true })));
    fs.appendFileSync(file, [meta('s'), ctx(A), C40].map(r => JSON.stringify(r)).join('\n') + '\n');
    st = reader.scan({ home, env: {}, state: st, now: t3, config: { sendVelocity: true } }).state;
    st = restart(home, ack(st, reader.makeBatches(st, tenant, t3, { sendVelocity: true })));
    st = reader.scan({ home, env: {}, state: st, now: t4, config: { sendVelocity: true } }).state;
    assert.equal(totU(st), 900, 'R32 B1 usage');
    assert.equal(totV(st), 900, 'R32 B1 velocity');
    assert.equal(reqU(st), 3);
    assert.equal(repV(st), 3);
  }

  // R32 B2: Legacy checkpoint migration never suppresses split replacement session x,
  // AND repeated identical replacements never grow packed ID count
  {
    const legacyDigest = x => crypto.createHash('sha256').update(x).digest('hex').slice(0, 24);
    const home = fixture(t);
    const file = fs.realpathSync(write(home, '.codex/sessions/rollout-r32-b2-split.jsonl', S));
    let st = reader.scan({ home, env: {}, now: t1, config: { sendVelocity: true } }).state;
    st = ack(st, reader.makeBatches(st, tenant, t1, { sendVelocity: true }));
    const legacyKey = legacyDigest('codex:' + JSON.stringify([file, H2, usage(30)]));
    st.seen = { [legacyKey]: Math.floor(Date.parse(H2) / 3_600_000) };
    delete st.seenPacked;
    delete st.seenFormat;
    delete st.legacyFallbackFiles;
    st = restart(home, st);

    // Split replacement: header first, counts appended on next scan
    replaceAtomic(file, [meta('x'), ctx(A)]);
    st = reader.scan({ home, env: {}, state: st, now: t2, config: { sendVelocity: true } }).state;
    st = restart(home, ack(st, reader.makeBatches(st, tenant, t2, { sendVelocity: true })));
    fs.appendFileSync(file, [count(0), count(30)].map(r => JSON.stringify(r)).join('\n') + '\n');
    st = reader.scan({ home, env: {}, state: st, now: t3, config: { sendVelocity: true } }).state;
    st = restart(home, ack(st, reader.makeBatches(st, tenant, t3, { sendVelocity: true })));
    assert.equal(totU(st), 900, 'R32 B2 split replacement usage');
    assert.equal(totV(st), 900, 'R32 B2 split replacement velocity');

    // Repeated identical replacements after legacy migration must NOT grow packed ID count
    const home2 = fixture(t);
    const file2 = fs.realpathSync(write(home2, '.codex/sessions/rollout-r32-b2-repeat.jsonl', S));
    let st2 = reader.scan({ home: home2, env: {}, now: t1, config: { sendVelocity: true } }).state;
    st2 = ack(st2, reader.makeBatches(st2, tenant, t1, { sendVelocity: true }));
    const legacyKey2 = legacyDigest('codex:' + JSON.stringify([file2, H2, usage(30)]));
    st2.seen = { [legacyKey2]: Math.floor(Date.parse(H2) / 3_600_000) };
    delete st2.seenPacked;
    delete st2.seenFormat;
    delete st2.legacyFallbackFiles;
    st2 = restart(home2, st2);
    for (let i = 0; i < 4; i++) {
      replaceAtomic(file2, S);
      st2 = reader.scan({ home: home2, env: {}, state: st2, now: t2 + i * 60_000, config: { sendVelocity: true } }).state;
      st2 = restart(home2, ack(st2, reader.makeBatches(st2, tenant, t2 + i * 60_000, { sendVelocity: true })));
    }
    assert.equal(totU(st2), 450, 'R32 B2 repeated replacement stays 450');
    assert.equal(totV(st2), 450);
    assert.equal(packedCount(st2), 1, 'R32 B2 packed ID count must stay 1 across repeated replacements');
  }

  // R32 B3: Backfill preserves explicit-record suppression for earlier sessions in multi-session files
  {
    const home = fixture(t);
    const file = fs.realpathSync(write(home, '.codex/sessions/rollout-r32-b3.jsonl', [...U, ...X]));
    let st = reader.scan({ home, env: {}, backfill: true, since: dayStart, until: '2026-12-31T03:00:00Z', now: t1, config: { sendVelocity: true } }).state;
    st = restart(home, ack(st, reader.makeBatches(st, tenant, t1, { sendVelocity: true })));
    fs.appendFileSync(file, S.map(r => JSON.stringify(r)).join('\n') + '\n');
    st = reader.scan({ home, env: {}, state: st, now: t2, config: { sendVelocity: true } }).state;
    st = restart(home, ack(st, reader.makeBatches(st, tenant, t2, { sendVelocity: true })));
    st = reader.scan({ home, env: {}, state: st, now: t3, config: { sendVelocity: true } }).state;
    assert.equal(totU(st), 600, 'R32 B3 usage');
    assert.equal(totV(st), 600, 'R32 B3 velocity');
  }

  // R32 B4: Backfill retracts earlier session fallback even with trailing meta("x")
  {
    const home = fixture(t);
    write(home, '.codex/sessions/rollout-r32-b4.jsonl', [...S, ...X, ...B, meta('x')]);
    let st = reader.scan({ home, env: {}, backfill: true, since: dayStart, until: '2026-12-31T03:00:00Z', now: t1, config: { sendVelocity: true } }).state;
    st = restart(home, ack(st, reader.makeBatches(st, tenant, t1, { sendVelocity: true })));
    assert.equal(totU(st), 555, 'R32 B4 immediate usage');
    assert.equal(totV(st), 555, 'R32 B4 immediate velocity');
    st = reader.scan({ home, env: {}, state: st, now: t2, config: { sendVelocity: true } }).state;
    assert.equal(totU(st), 555);
    assert.equal(totV(st), 555);
  }

  // R32 B5: Full-window recovery clears obsolete explicit-record suppression (both append C40 and velocity-backfill)
  for (const variant of ['append-c40', 'velocity-backfill']) {
    const home = fixture(t);
    const file = fs.realpathSync(write(home, `.codex/sessions/rollout-r32-b5-${variant}.jsonl`, U));
    let st = reader.scan({ home, env: {}, now: t1, config: { sendVelocity: true } }).state;
    st = restart(home, ack(st, reader.makeBatches(st, tenant, t1, { sendVelocity: true })));
    replaceAtomic(file, S);
    st = reader.scan({ home, env: {}, state: st, backfill: true, since: dayStart, until: '2026-12-31T03:00:00Z', now: t2, config: { sendVelocity: true } }).state;
    st = restart(home, ack(st, reader.makeBatches(st, tenant, t2, { sendVelocity: true })));
    assert.equal(totU(st), 450);
    assert.equal(totV(st), 450);
    if (variant === 'append-c40') {
      fs.appendFileSync(file, JSON.stringify(C40) + '\n');
      st = reader.scan({ home, env: {}, state: st, now: t3, config: { sendVelocity: true } }).state;
      st = restart(home, ack(st, reader.makeBatches(st, tenant, t3, { sendVelocity: true })));
      assert.equal(totU(st), 600, 'R32 B5 append-c40 usage');
      assert.equal(totV(st), 600, 'R32 B5 append-c40 velocity');
    } else {
      st = reader.scan({ home, env: {}, state: st, command: 'velocity-backfill', since: '2026-12-31T02:00:00Z', until: '2026-12-31T03:00:00Z', now: t3, config: { sendVelocity: true } }).state;
      st = restart(home, ack(st, reader.makeBatches(st, tenant, t3, { sendVelocity: true }, true)));
      assert.equal(totU(st), 450, 'R32 B5 velocity-backfill usage');
      assert.equal(totV(st), 450, 'R32 B5 velocity-backfill velocity');
    }
  }

  // R32 B6: Extended velocity fallback (S -> append C40 -> velocity-backfill -> replace B) retracts full 600
  for (const variant of ['direct', 'empty-scan', 'unknown-reconciled', 'catchup-then-c50']) {
    const home = fixture(t);
    const initRows = variant === 'unknown-reconciled' ? [meta('s'), count(0), count(30)] : S;
    const file = fs.realpathSync(write(home, `.codex/sessions/rollout-r32-b6-${variant}.jsonl`, initRows));
    let st = reader.scan({ home, env: {}, now: t1, config: { sendVelocity: true } }).state;
    st = restart(home, ack(st, reader.makeBatches(st, tenant, t1, { sendVelocity: true })));
    fs.appendFileSync(file, (variant === 'unknown-reconciled' ? [ctx(A), C40] : [C40]).map(r => JSON.stringify(r)).join('\n') + '\n');
    st = reader.scan({ home, env: {}, state: st, command: 'velocity-backfill', since: '2026-12-31T02:00:00Z', until: '2026-12-31T03:00:00Z', now: t2, config: { sendVelocity: true } }).state;
    st = restart(home, ack(st, reader.makeBatches(st, tenant, t2, { sendVelocity: true }, true)));
    assert.equal(totU(st), 450);
    assert.equal(totV(st), 600);
    if (variant === 'empty-scan') {
      replaceAtomic(file, '');
      st = reader.scan({ home, env: {}, state: st, now: t3, config: { sendVelocity: true } }).state;
      st = restart(home, ack(st, reader.makeBatches(st, tenant, t3, { sendVelocity: true })));
    } else if (variant === 'catchup-then-c50') {
      st = reader.scan({ home, env: {}, state: st, now: t3, config: { sendVelocity: true } }).state;
      st = restart(home, ack(st, reader.makeBatches(st, tenant, t3, { sendVelocity: true })));
      assert.equal(totU(st), 600);
      assert.equal(totV(st), 600);
      fs.appendFileSync(file, JSON.stringify(count(50, '2026-12-31T02:00:03Z')) + '\n');
      st = reader.scan({ home, env: {}, state: st, now: t3 + 30_000, config: { sendVelocity: true } }).state;
      st = restart(home, ack(st, reader.makeBatches(st, tenant, t3 + 30_000, { sendVelocity: true })));
      assert.equal(totU(st), 750);
      assert.equal(totV(st), 750);
    }
    replaceAtomic(file, B);
    st = reader.scan({ home, env: {}, state: st, now: t4, config: { sendVelocity: true } }).state;
    st = restart(home, ack(st, reader.makeBatches(st, tenant, t4, { sendVelocity: true })));
    st = reader.scan({ home, env: {}, state: st, now: t5, config: { sendVelocity: true } }).state;
    assert.equal(totU(st), 255, `R32 B6 ${variant} usage`);
    assert.equal(totV(st), 255, `R32 B6 ${variant} velocity`);
    assert.equal(repV(st), 1, `R32 B6 ${variant} replies`);
  }

  // R32 B7: Ordinary bounded backfill [00:00, 02:00) after velocity-backfill [02:00, 03:00) retracts velocity-only fallback
  {
    const home = fixture(t);
    const file = fs.realpathSync(write(home, '.codex/sessions/rollout-r32-b7.jsonl', S));
    let st = reader.scan({ home, env: {}, command: 'velocity-backfill', since: '2026-12-31T02:00:00Z', until: '2026-12-31T03:00:00Z', now: t1, config: { sendVelocity: true } }).state;
    st = restart(home, ack(st, reader.makeBatches(st, tenant, t1, { sendVelocity: true }, true)));
    replaceAtomic(file, U);
    st = reader.scan({ home, env: {}, state: st, backfill: true, since: dayStart, until: '2026-12-31T02:00:00Z', now: t2, config: { sendVelocity: true } }).state;
    st = restart(home, ack(st, reader.makeBatches(st, tenant, t2, { sendVelocity: true })));
    st = reader.scan({ home, env: {}, state: st, now: t3, config: { sendVelocity: true } }).state;
    st = restart(home, ack(st, reader.makeBatches(st, tenant, t3, { sendVelocity: true })));
    st = reader.scan({ home, env: {}, state: st, now: t4, config: { sendVelocity: true } }).state;
    assert.equal(totU(st), 300, 'R32 B7 usage');
    assert.equal(totV(st), 300, 'R32 B7 velocity');
    assert.equal(repV(st), 1, 'R32 B7 replies');
  }

  // R32 B8: Velocity-only explicit evidence suppresses later fallback across second replay, bounded backfill, and ordinary scans
  for (const step4 of ['velocity-backfill', 'bounded-backfill', 'ordinary']) {
    const home = fixture(t);
    const file = fs.realpathSync(write(home, `.codex/sessions/rollout-r32-b8-${step4}.jsonl`, U));
    let st = reader.scan({ home, env: {}, command: 'velocity-backfill', since: dayStart, until: '2026-12-31T02:00:00Z', now: t1, config: { sendVelocity: true } }).state;
    st = restart(home, ack(st, reader.makeBatches(st, tenant, t1, { sendVelocity: true }, true)));
    assert.equal(totU(st), 0);
    assert.equal(totV(st), 300);
    replaceAtomic(file, S);
    if (step4 === 'velocity-backfill') {
      st = reader.scan({ home, env: {}, state: st, command: 'velocity-backfill', since: '2026-12-31T02:00:00Z', until: '2026-12-31T03:00:00Z', now: t2, config: { sendVelocity: true } }).state;
      st = restart(home, ack(st, reader.makeBatches(st, tenant, t2, { sendVelocity: true }, true)));
    } else if (step4 === 'bounded-backfill') {
      st = reader.scan({ home, env: {}, state: st, backfill: true, since: '2026-12-31T02:00:00Z', until: '2026-12-31T03:00:00Z', now: t2, config: { sendVelocity: true } }).state;
      st = restart(home, ack(st, reader.makeBatches(st, tenant, t2, { sendVelocity: true })));
    } else {
      st = reader.scan({ home, env: {}, state: st, now: t2, config: { sendVelocity: true } }).state;
      st = restart(home, ack(st, reader.makeBatches(st, tenant, t2, { sendVelocity: true })));
    }
    assert.equal(totV(st), 300, `R32 B8 ${step4} velocity after step 4`);
    st = reader.scan({ home, env: {}, state: st, now: t3, config: { sendVelocity: true } }).state;
    st = restart(home, ack(st, reader.makeBatches(st, tenant, t3, { sendVelocity: true })));
    st = reader.scan({ home, env: {}, state: st, now: t4, config: { sendVelocity: true } }).state;
    assert.equal(totU(st), 0, `R32 B8 ${step4} usage after catch-up`);
    assert.equal(totV(st), 300, `R32 B8 ${step4} velocity after catch-up`);
  }

  // Extra R33 adversarial checks:
  // (a) Back-to-back velocity-backfills: S in [02,03) -> replaced with U -> velocity-backfill [00,02) -> empty scan keeps velocity=300
  {
    const home = fixture(t);
    const file = fs.realpathSync(write(home, '.codex/sessions/rollout-r33-combo.jsonl', S));
    let st = reader.scan({ home, env: {}, command: 'velocity-backfill', since: '2026-12-31T02:00:00Z', until: '2026-12-31T03:00:00Z', now: t1, config: { sendVelocity: true } }).state;
    st = restart(home, ack(st, reader.makeBatches(st, tenant, t1, { sendVelocity: true }, true)));
    replaceAtomic(file, U);
    st = reader.scan({ home, env: {}, state: st, command: 'velocity-backfill', since: dayStart, until: '2026-12-31T02:00:00Z', now: t2, config: { sendVelocity: true } }).state;
    st = restart(home, ack(st, reader.makeBatches(st, tenant, t2, { sendVelocity: true }, true)));
    assert.equal(totV(st), 300, 'back-to-back velocity-backfill retracts prior velocity-only fallback');
    replaceAtomic(file, '');
    st = reader.scan({ home, env: {}, state: st, now: t3, config: { sendVelocity: true } }).state;
    assert.equal(totV(st), 300);
  }
});

test('returning child hierarchy, cross-file retraction, legacy ownership/boolean upgrades, bounded multi-session backfill, velocity-only out-of-window retraction, sessionless isolation, and no-response-id dedup stay exact (R33 B1–B8)', t => {
  const tenant = '753a5a4f-c092-484b-b15e-0cfab3de4550';
  const A = 'gpt-6.3-astra';
  const BModel = 'gpt-6-astra';
  const H1 = '2026-12-31T01:00:01Z';
  const H2 = '2026-12-31T02:00:01Z';
  const H2a = '2026-12-31T02:00:00Z';
  const dayStart = '2026-12-31T00:00:00Z';
  const t1 = Date.parse('2026-12-31T03:01:00Z');
  const t2 = Date.parse('2026-12-31T03:02:00Z');
  const t3 = Date.parse('2026-12-31T03:03:00Z');
  const t4 = Date.parse('2026-12-31T03:04:00Z');
  const meta = (id, extra = {}) => ({ type: 'session_meta', payload: { id, ...extra } });
  const ctx = (model = A) => ({ type: 'turn_context', payload: { model } });
  const usage = n => ({ input_tokens: 14 * n, cached_input_tokens: 0, output_tokens: n, total_tokens: 15 * n });
  const count = (n, ts = H2) => ({ type: 'event_msg', timestamp: ts, payload: { type: 'token_count', info: { total_token_usage: usage(n) } } });
  const S = [meta('s'), ctx(A), count(0), count(30)];
  const E = (id, n, timestamp = H2, model = A) => ({
    type: 'token_usage_record', timestamp,
    payload: { ...(model ? { model } : {}), ...(id !== undefined ? { response_id: id } : {}), usage: usage(n) },
  });
  const U = [meta('s'), E('a', 20, H1)];
  const B = [meta('s'), E('b', 17, H2)];
  const ack = (s, batches) => {
    for (const b of batches) {
      for (const k of b.keys ?? []) delete s.pending[k];
      for (const k of b.velocityKeys ?? []) delete s.velocityPending[k];
    }
    return s;
  };
  const replaceAtomic = (file, lines) => {
    const tmp = `${file}.tmp.${process.pid}.${Math.random().toString(16).slice(2)}`;
    fs.writeFileSync(tmp, typeof lines === 'string' ? lines : lines.map(r => JSON.stringify(r)).join('\n') + '\n');
    fs.renameSync(tmp, file);
  };
  const totU = s => Object.values(s.hours).reduce((n, r) => n + r.freshInput + r.cacheRead + r.cacheWrite + r.output, 0);
  const totV = s => Object.values(s.velocity).reduce((n, r) => n + r.freshInput + r.cacheRead + r.cacheWrite + r.output, 0);
  const reqU = s => Object.values(s.hours).reduce((n, r) => n + r.requests, 0);
  const repV = s => Object.values(s.velocity).reduce((n, r) => n + r.replies, 0);

  // R33 B1: Returning child session preserves parentSessionKey so inherited parent header cannot hijack model/account/session
  {
    const home = fixture(t);
    const file = fs.realpathSync(write(home, '.codex/sessions/rollout-r33-b1.jsonl', [
      meta('s', { parent_thread_id: 'p', creator_account_id: 'child-acct' }),
      ctx(A),
    ]));
    let st = reader.scan({ home, env: {}, now: t1, config: { sendVelocity: true } }).state;
    st = restart(home, ack(st, reader.makeBatches(st, tenant, t1, { sendVelocity: true })));
    fs.appendFileSync(file, [
      meta('x'),
      meta('s'),
      meta('p', { creator_account_id: 'parent-acct', base_instructions: { provenance: { model: BModel } } }),
      { type: 'token_usage_record', timestamp: H2, payload: { response_id: 'child-r1', thread_id: 's', session_id: 'p', usage: usage(20) } },
    ].map(r => JSON.stringify(r)).join('\n') + '\n');
    st = reader.scan({ home, env: {}, state: st, now: t2, config: { sendVelocity: true } }).state;
    st = restart(home, ack(st, reader.makeBatches(st, tenant, t2, { sendVelocity: true })));
    const hRows = Object.values(st.hours).filter(r => r.requests > 0);
    const vRows = Object.values(st.velocity).filter(r => r.replies > 0);
    assert.deepEqual(hRows.map(r => [r.sessionKey, r.model, r.output]), [['s', A, 20]], 'R33 B1 usage attribution');
    assert.deepEqual(vRows.map(r => [r.sessionKey, r.model, r.output]), [['s', A, 20]], 'R33 B1 velocity attribution');
    assert.notEqual(hRows[0].accountKey, crypto.createHash('sha256').update('parent-acct').digest('hex').slice(0, 16));
  }

  // R33 B2: Explicit records in rollout-t.jsonl retract active fallback owned by rollout-s.jsonl across all modes
  for (const mode of ['ordinary', 'backfill', 'velocity-backfill']) {
    const home = fixture(t);
    write(home, `.codex/sessions/rollout-s-${mode}.jsonl`, S);
    write(home, `.codex/sessions/rollout-t-${mode}.jsonl`, U);
    let st;
    if (mode === 'ordinary') {
      st = reader.scan({ home, env: {}, now: t1, config: { sendVelocity: true } }).state;
      st = restart(home, ack(st, reader.makeBatches(st, tenant, t1, { sendVelocity: true })));
    } else if (mode === 'backfill') {
      st = reader.scan({ home, env: {}, backfill: true, since: dayStart, until: '2026-12-31T03:00:00Z', now: t1, config: { sendVelocity: true } }).state;
      st = restart(home, ack(st, reader.makeBatches(st, tenant, t1, { sendVelocity: true })));
    } else {
      st = reader.scan({ home, env: {}, command: 'velocity-backfill', since: dayStart, until: '2026-12-31T03:00:00Z', now: t1, config: { sendVelocity: true } }).state;
      st = restart(home, ack(st, reader.makeBatches(st, tenant, t1, { sendVelocity: true }, true)));
    }
    st = reader.scan({ home, env: {}, state: st, now: t2, config: { sendVelocity: true } }).state;
    st = restart(home, ack(st, reader.makeBatches(st, tenant, t2, { sendVelocity: true })));
    st = reader.scan({ home, env: {}, state: st, now: t3, config: { sendVelocity: true } }).state;
    assert.equal(totU(st), 300, `R33 B2 ${mode} usage`);
    assert.equal(totV(st), 300, `R33 B2 ${mode} velocity`);
  }

  // R33 B3: Legacy migration never consumes an unrelated cumulative observation for replacement session x
  {
    const legacyDigest = x => crypto.createHash('sha256').update(x).digest('hex').slice(0, 24);
    const home = fixture(t);
    const file = fs.realpathSync(write(home, '.codex/sessions/rollout-r33-b3.jsonl', S));
    let st = reader.scan({ home, env: {}, now: t1, config: { sendVelocity: true } }).state;
    st = ack(st, reader.makeBatches(st, tenant, t1, { sendVelocity: true }));
    const legacyKey = legacyDigest('codex:' + JSON.stringify([file, H2, usage(30)]));
    st.seen = { [legacyKey]: Math.floor(Date.parse(H2) / 3_600_000) };
    delete st.seenPacked;
    delete st.seenFormat;
    delete st.legacyFallbackFiles;
    st = restart(home, st);

    replaceAtomic(file, [meta('x'), ctx(A), count(0, H2a), count(10, H2a)]);
    st = reader.scan({ home, env: {}, state: st, now: t2, config: { sendVelocity: true } }).state;
    st = restart(home, ack(st, reader.makeBatches(st, tenant, t2, { sendVelocity: true })));
    replaceAtomic(file, [meta('x'), ctx(A), count(0, H2a), count(10, H2a), count(30, H2)]);
    st = reader.scan({ home, env: {}, state: st, now: t3, config: { sendVelocity: true } }).state;
    st = restart(home, ack(st, reader.makeBatches(st, tenant, t3, { sendVelocity: true })));
    st = reader.scan({ home, env: {}, state: st, now: t4, config: { sendVelocity: true } }).state;
    assert.equal(totU(st), 900, 'R33 B3 usage');
    assert.equal(totV(st), 900, 'R33 B3 velocity');
  }

  // R33 B4: Legacy R32 boolean sessionRecords[k]=true preserves H1 when H2 explicit arrives and [02,03) backfills
  {
    const home = fixture(t);
    const file = fs.realpathSync(write(home, '.codex/sessions/rollout-r33-b4.jsonl', U));
    let st = reader.scan({ home, env: {}, now: t1, config: { sendVelocity: true } }).state;
    st = ack(st, reader.makeBatches(st, tenant, t1, { sendVelocity: true }));
    st.sessionRecords = { 'codex:s': true };
    st = restart(home, st);

    replaceAtomic(file, B);
    st = reader.scan({ home, env: {}, state: st, now: t2, config: { sendVelocity: true } }).state;
    st = restart(home, ack(st, reader.makeBatches(st, tenant, t2, { sendVelocity: true })));
    replaceAtomic(file, S);
    st = reader.scan({ home, env: {}, state: st, backfill: true, since: '2026-12-31T02:00:00Z', until: '2026-12-31T03:00:00Z', now: t3, config: { sendVelocity: true } }).state;
    st = restart(home, ack(st, reader.makeBatches(st, tenant, t3, { sendVelocity: true })));
    st = reader.scan({ home, env: {}, state: st, now: t4, config: { sendVelocity: true } }).state;
    assert.equal(totU(st), 300, 'R33 B4 usage');
    assert.equal(totV(st), 300, 'R33 B4 velocity');
  }

  // R33 B5: Bounded backfill over [02,03) preserves fallback ownership for appended session s even when priorTracked is session x with records=true
  {
    const home = fixture(t);
    const file = fs.realpathSync(write(home, '.codex/sessions/rollout-r33-b5.jsonl', [meta('x'), E('z', 20, H1)]));
    let st = reader.scan({ home, env: {}, now: t1, config: { sendVelocity: true } }).state;
    st = restart(home, ack(st, reader.makeBatches(st, tenant, t1, { sendVelocity: true })));
    fs.appendFileSync(file, S.map(r => JSON.stringify(r)).join('\n') + '\n');
    st = reader.scan({ home, env: {}, state: st, backfill: true, since: '2026-12-31T02:00:00Z', until: '2026-12-31T03:00:00Z', now: t2, config: { sendVelocity: true } }).state;
    st = restart(home, ack(st, reader.makeBatches(st, tenant, t2, { sendVelocity: true })));
    fs.appendFileSync(file, B.map(r => JSON.stringify(r)).join('\n') + '\n');
    st = reader.scan({ home, env: {}, state: st, now: t3, config: { sendVelocity: true } }).state;
    st = restart(home, ack(st, reader.makeBatches(st, tenant, t3, { sendVelocity: true })));
    st = reader.scan({ home, env: {}, state: st, now: t4, config: { sendVelocity: true } }).state;
    assert.equal(totU(st), 555, 'R33 B5 usage');
    assert.equal(totV(st), 555, 'R33 B5 velocity');
  }

  // R33 B6: Velocity replay retracts ordinary fallback outside its window even if file becomes empty before ordinary catch-up
  {
    const home = fixture(t);
    const file = fs.realpathSync(write(home, '.codex/sessions/rollout-r33-b6.jsonl', S));
    let st = reader.scan({ home, env: {}, now: t1, config: { sendVelocity: true } }).state;
    st = restart(home, ack(st, reader.makeBatches(st, tenant, t1, { sendVelocity: true })));
    replaceAtomic(file, U);
    st = reader.scan({ home, env: {}, state: st, command: 'velocity-backfill', since: dayStart, until: '2026-12-31T02:00:00Z', now: t2, config: { sendVelocity: true } }).state;
    st = restart(home, ack(st, reader.makeBatches(st, tenant, t2, { sendVelocity: true }, true)));
    assert.equal(totV(st), 300, 'R33 B6 velocity right after replay');
    replaceAtomic(file, '');
    st = reader.scan({ home, env: {}, state: st, now: t3, config: { sendVelocity: true } }).state;
    st = restart(home, ack(st, reader.makeBatches(st, tenant, t3, { sendVelocity: true })));
    st = reader.scan({ home, env: {}, state: st, now: t4, config: { sendVelocity: true } }).state;
    assert.equal(totU(st), 450, 'R33 B6 usage');
    assert.equal(totV(st), 300, 'R33 B6 velocity after empty catch-up');
  }

  // R33 B7: Unrelated sessionless files never retract each other's fallback (after velocity-backfill or reset)
  {
    const home = fixture(t);
    write(home, '.codex/sessions/rollout-s-nosess.jsonl', [ctx(A), count(0), count(30)]);
    let st = reader.scan({ home, env: {}, command: 'velocity-backfill', since: '2026-12-31T02:00:00Z', until: '2026-12-31T03:00:00Z', now: t1, config: { sendVelocity: true } }).state;
    st = restart(home, ack(st, reader.makeBatches(st, tenant, t1, { sendVelocity: true }, true)));
    write(home, '.codex/sessions/rollout-t-nosess.jsonl', [E('b', 17, H2, BModel)]);
    st = reader.scan({ home, env: {}, state: st, now: t2, config: { sendVelocity: true } }).state;
    st = restart(home, ack(st, reader.makeBatches(st, tenant, t2, { sendVelocity: true })));
    st = reader.scan({ home, env: {}, state: st, now: t3, config: { sendVelocity: true } }).state;
    assert.equal(totU(st), 705, 'R33 B7 usage');
    assert.equal(totV(st), 705, 'R33 B7 velocity');
    assert.equal(repV(st), 2, 'R33 B7 replies');
  }

  // R33 B8: Explicit records without response_id never collide across sessions regardless of ordinal (0, 1, or absent)
  for (const ord of [0, 1, undefined]) {
    const home = fixture(t);
    const recA = { type: 'token_usage_record', timestamp: H1, ...(ord !== undefined ? { ordinal: ord } : {}), payload: { model: A, usage: usage(20) } };
    const recB = { type: 'token_usage_record', timestamp: H2, ...(ord !== undefined ? { ordinal: ord } : {}), payload: { model: BModel, usage: usage(17) } };
    write(home, `.codex/sessions/rollout-r33-b8-${String(ord)}.jsonl`, [meta('s'), recA, meta('x'), recB]);
    let st = reader.scan({ home, env: {}, now: t1, config: { sendVelocity: true } }).state;
    st = restart(home, ack(st, reader.makeBatches(st, tenant, t1, { sendVelocity: true })));
    st = reader.scan({ home, env: {}, state: st, now: t2, config: { sendVelocity: true } }).state;
    assert.equal(totU(st), 555, `R33 B8 ord=${String(ord)} usage`);
    assert.equal(totV(st), 555, `R33 B8 ord=${String(ord)} velocity`);
    assert.equal(reqU(st), 2, `R33 B8 ord=${String(ord)} requests`);
    assert.equal(repV(st), 2, `R33 B8 ord=${String(ord)} replies`);
  }
});

test('grandparent protection, sessionless prefix isolation, explicit legacy migration, multi-model replay retraction, bounded backfill same-file retraction, literal unknown isolation, file-scoped legacy boolean, turn-only filter, and reused-ordinal turns stay exact (R34 B1–B9)', t => {
  const tenant = '753a5a4f-c092-484b-b15e-0cfab3de4550';
  const A = 'gpt-6.3-astra';
  const D = 'gpt-6-astra';
  const H1 = '2026-12-31T01:00:01Z';
  const H2 = '2026-12-31T02:00:01Z';
  const H2b = '2026-12-31T02:00:02Z';
  const dayStart = '2026-12-31T00:00:00Z';
  const t1 = Date.parse('2026-12-31T03:01:00Z');
  const t2 = Date.parse('2026-12-31T03:02:00Z');
  const t3 = Date.parse('2026-12-31T03:03:00Z');
  const t4 = Date.parse('2026-12-31T03:04:00Z');
  const meta = (id, extra = {}) => ({ type: 'session_meta', payload: { id, ...extra } });
  const ctx = (model = A) => ({ type: 'turn_context', payload: { model } });
  const usage = n => ({ input_tokens: 14 * n, cached_input_tokens: 0, output_tokens: n, total_tokens: 15 * n });
  const count = (n, ts = H2) => ({ type: 'event_msg', timestamp: ts, payload: { type: 'token_count', info: { total_token_usage: usage(n) } } });
  const C40 = count(40, H2b);
  const S = [meta('s'), ctx(A), count(0), count(30)];
  const F1 = [meta('s'), ctx(A), count(0, H1), count(30, H1)];
  const E = (id, n, timestamp = H2, model = A) => ({
    type: 'token_usage_record', timestamp,
    payload: { ...(model ? { model } : {}), ...(id !== undefined ? { response_id: id } : {}), usage: usage(n) },
  });
  const U = [meta('s'), E('a', 20, H1)];
  const turn = (ts, turnId) => ({ type: 'event_msg', timestamp: ts, payload: { type: 'task_complete', ...(turnId ? { turn_id: turnId } : {}), duration_ms: 1300, time_to_first_token_ms: 200 } });
  const ack = (s, batches) => {
    for (const b of batches) {
      for (const k of b.keys ?? []) delete s.pending[k];
      for (const k of b.velocityKeys ?? []) delete s.velocityPending[k];
    }
    return s;
  };
  const replaceAtomic = (file, lines) => {
    const tmp = `${file}.tmp.${process.pid}.${Math.random().toString(16).slice(2)}`;
    fs.writeFileSync(tmp, typeof lines === 'string' ? lines : lines.map(r => JSON.stringify(r)).join('\n') + '\n');
    fs.renameSync(tmp, file);
  };
  const totU = s => Object.values(s.hours).reduce((n, r) => n + r.freshInput + r.cacheRead + r.cacheWrite + r.output, 0);
  const totV = s => Object.values(s.velocity).reduce((n, r) => n + r.freshInput + r.cacheRead + r.cacheWrite + r.output, 0);
  const reqU = s => Object.values(s.hours).reduce((n, r) => n + r.requests, 0);
  const repV = s => Object.values(s.velocity).reduce((n, r) => n + r.replies, 0);
  const turnsV = s => Object.values(s.velocity).reduce((n, r) => n + r.turns, 0);

  // R34 B1: Repeating the child's parent preserves grandparent protection across session switch
  {
    const home = fixture(t);
    const childHeader = meta('s', { parent_thread_id: 'p', creator_account_id: 'child-acct' });
    const file = fs.realpathSync(write(home, '.codex/sessions/rollout-r34-b1.jsonl', [
      childHeader,
      ctx(A),
      meta('p', { parent_thread_id: 'g' }),
    ]));
    let st = reader.scan({ home, env: {}, now: t1, config: { sendVelocity: true } }).state;
    st = restart(home, ack(st, reader.makeBatches(st, tenant, t1, { sendVelocity: true })));
    fs.appendFileSync(file, [
      meta('x'),
      childHeader,
      meta('g', { creator_account_id: 'grand-acct', base_instructions: { provenance: { model: D } } }),
      { type: 'token_usage_record', timestamp: H2, payload: { response_id: 'grand-test', thread_id: 's', session_id: 'g', usage: usage(20) } },
    ].map(r => JSON.stringify(r)).join('\n') + '\n');
    st = reader.scan({ home, env: {}, state: st, now: t2, config: { sendVelocity: true } }).state;
    st = restart(home, ack(st, reader.makeBatches(st, tenant, t2, { sendVelocity: true })));
    const hRows = Object.values(st.hours).filter(r => r.requests > 0);
    const vRows = Object.values(st.velocity).filter(r => r.replies > 0);
    assert.deepEqual(hRows.map(r => [r.sessionKey, r.model, r.output]), [['s', A, 20]], 'R34 B1 usage');
    assert.deepEqual(vRows.map(r => [r.sessionKey, r.model, r.output]), [['s', A, 20]], 'R34 B1 velocity');
    assert.notEqual(hRows[0].accountKey, crypto.createHash('sha256').update('grand-acct').digest('hex').slice(0, 16));
  }

  // R34 B2: Sessionless prefix never contaminates the first named session's model or records flag
  {
    const home = fixture(t);
    const file = fs.realpathSync(write(home, '.codex/sessions/rollout-r34-b2a.jsonl', [
      { type: 'token_usage_record', timestamp: H1, payload: { response_id: 'anon1', model: A, thread_id: 's', session_id: 's', usage: usage(20) } },
    ]));
    let st = reader.scan({ home, env: {}, now: t1, config: { sendVelocity: true } }).state;
    st = restart(home, ack(st, reader.makeBatches(st, tenant, t1, { sendVelocity: true })));
    fs.appendFileSync(file, [
      meta('x'),
      { type: 'token_usage_record', timestamp: H2, payload: { response_id: 'named-x', thread_id: 'x', session_id: 'x', usage: usage(17) } },
    ].map(r => JSON.stringify(r)).join('\n') + '\n');
    st = reader.scan({ home, env: {}, state: st, now: t2, config: { sendVelocity: true } }).state;
    st = restart(home, ack(st, reader.makeBatches(st, tenant, t2, { sendVelocity: true })));
    const xInitial = Object.values(st.hours).filter(r => r.sessionKey === 'x' && r.requests > 0);
    assert.deepEqual(xInitial.map(r => [r.model, r.output]), [['unknown', 17]], 'R34 B2 initial x must be unknown');
    fs.appendFileSync(file, JSON.stringify(ctx(D)) + '\n');
    st = reader.scan({ home, env: {}, state: st, now: t3, config: { sendVelocity: true } }).state;
    const xReconciled = Object.values(st.hours).filter(r => r.sessionKey === 'x' && r.requests > 0);
    assert.deepEqual(xReconciled.map(r => [r.model, r.output]), [[D, 17]], 'R34 B2 reconciled x must be D');

    // Cumulative variant: sessionless explicit 255 followed by appended S -> 705
    const home2 = fixture(t);
    const file2 = fs.realpathSync(write(home2, '.codex/sessions/rollout-r34-b2b.jsonl', [
      E('anon-exp', 17, H1, A),
    ]));
    let st2 = reader.scan({ home: home2, env: {}, now: t1, config: { sendVelocity: true } }).state;
    st2 = restart(home2, ack(st2, reader.makeBatches(st2, tenant, t1, { sendVelocity: true })));
    fs.appendFileSync(file2, S.map(r => JSON.stringify(r)).join('\n') + '\n');
    st2 = reader.scan({ home: home2, env: {}, state: st2, now: t2, config: { sendVelocity: true } }).state;
    assert.equal(totU(st2), 705, 'R34 B2 cumulative usage');
    assert.equal(totV(st2), 705, 'R34 B2 cumulative velocity');
  }

  // R34 B3: Explicit-record identity migration (legacy [turn_id, ordinal] -> session-qualified) never doubles usage or velocity
  for (const mode of ['ordinary', 'velocity-only']) {
    const legacyDigest = x => crypto.createHash('sha256').update(x).digest('hex').slice(0, 24);
    const home = fixture(t);
    const rows = [meta('s'), { type: 'token_usage_record', timestamp: H1, ordinal: 1, payload: { model: A, turn_id: 'turn1', usage: usage(20) } }];
    const file = fs.realpathSync(write(home, `.codex/sessions/rollout-r34-b3-${mode}.jsonl`, rows));
    const legacyKey = legacyDigest('codex:' + JSON.stringify(['turn1', 1]));
    const h1Num = Math.floor(Date.parse(H1) / 3_600_000);
    let st;
    if (mode === 'ordinary') {
      st = reader.scan({ home, env: {}, now: t1, config: { sendVelocity: true } }).state;
      st = ack(st, reader.makeBatches(st, tenant, t1, { sendVelocity: true }));
      st.seen = { [legacyKey]: h1Num };
      delete st.seenPacked;
    } else {
      st = reader.scan({ home, env: {}, command: 'velocity-backfill', since: dayStart, until: '2026-12-31T02:00:00Z', now: t1, config: { sendVelocity: true } }).state;
      st = ack(st, reader.makeBatches(st, tenant, t1, { sendVelocity: true }, true));
      // Replace packed velocitySeen with legacy 8-byte key
      st.velocityReplays.__velocity_rebuilt__.seenPacked = { [String(h1Num)]: Buffer.from(legacyKey.slice(0, 16), 'hex').toString('base64') };
      delete st.velocityReplays[file];
    }
    delete st.seenFormat;
    delete st.legacyFallbackFiles;
    delete st.legacyCodexSessions;
    st = restart(home, st);

    replaceAtomic(file, rows);
    st = reader.scan({ home, env: {}, state: st, now: t2, config: { sendVelocity: true } }).state;
    st = restart(home, ack(st, reader.makeBatches(st, tenant, t2, { sendVelocity: true })));
    st = reader.scan({ home, env: {}, state: st, now: t3, config: { sendVelocity: true } }).state;
    assert.equal(totU(st), 300, `R34 B3 ${mode} usage`);
    assert.equal(totV(st), 300, `R34 B3 ${mode} velocity`);
    assert.equal(Object.keys(st.velocityReplays ?? {}).length, 0, `R34 B3 ${mode} cleans velocityReplays`);
  }

  // R34 B4: Velocity replay retracts ALL models in the same session-hour (same file & separate files)
  for (const splitFiles of [false, true]) {
    const home = fixture(t);
    const file1 = fs.realpathSync(write(home, `.codex/sessions/rollout-r34-b4a-${splitFiles}.jsonl`, splitFiles ? S : [...S, ctx(D), C40]));
    if (splitFiles) write(home, `.codex/sessions/rollout-r34-b4b-${splitFiles}.jsonl`, [meta('s'), ctx(D), count(0, H2), count(10, H2b)]);
    let st = reader.scan({ home, env: {}, now: t1, config: { sendVelocity: true } }).state;
    st = restart(home, ack(st, reader.makeBatches(st, tenant, t1, { sendVelocity: true })));
    assert.equal(totU(st), 600);
    assert.equal(totV(st), 600);
    replaceAtomic(file1, U);
    st = reader.scan({ home, env: {}, state: st, command: 'velocity-backfill', since: dayStart, until: '2026-12-31T02:00:00Z', now: t2, config: { sendVelocity: true } }).state;
    st = restart(home, ack(st, reader.makeBatches(st, tenant, t2, { sendVelocity: true }, true)));
    assert.equal(totV(st), 300, `R34 B4 split=${splitFiles} velocity right after replay`);
    st = reader.scan({ home, env: {}, state: st, now: t3, config: { sendVelocity: true } }).state;
    st = restart(home, ack(st, reader.makeBatches(st, tenant, t3, { sendVelocity: true })));
    st = reader.scan({ home, env: {}, state: st, now: t4, config: { sendVelocity: true } }).state;
    assert.equal(totU(st), 300, `R34 B4 split=${splitFiles} final usage`);
    assert.equal(totV(st), 300, `R34 B4 split=${splitFiles} final velocity`);
  }

  // R34 B5: Bounded backfill [02,03) retracts same-file H1 fallback in priorTracked when H2 explicit is consumed
  {
    const home = fixture(t);
    const file = fs.realpathSync(write(home, '.codex/sessions/rollout-r34-b5.jsonl', F1));
    let st = reader.scan({ home, env: {}, now: t1, config: { sendVelocity: true } }).state;
    st = restart(home, ack(st, reader.makeBatches(st, tenant, t1, { sendVelocity: true })));
    fs.appendFileSync(file, JSON.stringify(E('b', 17, H2)) + '\n');
    st = reader.scan({ home, env: {}, state: st, backfill: true, since: '2026-12-31T02:00:00Z', until: '2026-12-31T03:00:00Z', now: t2, config: { sendVelocity: true } }).state;
    st = restart(home, ack(st, reader.makeBatches(st, tenant, t2, { sendVelocity: true })));
    replaceAtomic(file, '');
    st = reader.scan({ home, env: {}, state: st, now: t3, config: { sendVelocity: true } }).state;
    st = restart(home, ack(st, reader.makeBatches(st, tenant, t3, { sendVelocity: true })));
    st = reader.scan({ home, env: {}, state: st, now: t4, config: { sendVelocity: true } }).state;
    assert.equal(totU(st), 255, 'R34 B5 usage');
    assert.equal(totV(st), 255, 'R34 B5 velocity');
    assert.equal(reqU(st), 1);
    assert.equal(repV(st), 1);
  }

  // R34 B6: Literal "unknown" sessions never cross-retract or collide across separate files
  for (const mode of ['ordinary', 'backfill', 'velocity-backfill']) {
    const home = fixture(t);
    write(home, `.codex/sessions/rollout-s-unk-${mode}.jsonl`, [meta('unknown'), ctx(A), count(0), count(30)]);
    write(home, `.codex/sessions/rollout-t-unk-${mode}.jsonl`, [meta('unknown'), E('b', 17, H2, D)]);
    let st;
    if (mode === 'ordinary') {
      st = reader.scan({ home, env: {}, now: t1, config: { sendVelocity: true } }).state;
      st = restart(home, ack(st, reader.makeBatches(st, tenant, t1, { sendVelocity: true })));
    } else if (mode === 'backfill') {
      st = reader.scan({ home, env: {}, backfill: true, since: dayStart, until: '2026-12-31T03:00:00Z', now: t1, config: { sendVelocity: true } }).state;
      st = restart(home, ack(st, reader.makeBatches(st, tenant, t1, { sendVelocity: true })));
    } else {
      st = reader.scan({ home, env: {}, command: 'velocity-backfill', since: dayStart, until: '2026-12-31T03:00:00Z', now: t1, config: { sendVelocity: true } }).state;
      st = restart(home, ack(st, reader.makeBatches(st, tenant, t1, { sendVelocity: true }, true)));
    }
    st = reader.scan({ home, env: {}, state: st, now: t2, config: { sendVelocity: true } }).state;
    st = restart(home, ack(st, reader.makeBatches(st, tenant, t2, { sendVelocity: true })));
    assert.equal(totU(st), 705, `R34 B6 ${mode} usage`);
    assert.equal(totV(st), 705, `R34 B6 ${mode} velocity`);
  }
  {
    const home = fixture(t);
    write(home, '.codex/sessions/rollout-s-unk-ord.jsonl', [meta('unknown'), { type: 'token_usage_record', timestamp: H1, ordinal: 1, payload: { model: A, usage: usage(20) } }]);
    write(home, '.codex/sessions/rollout-t-unk-ord.jsonl', [meta('unknown'), { type: 'token_usage_record', timestamp: H2, ordinal: 1, payload: { model: D, usage: usage(17) } }]);
    const st = reader.scan({ home, env: {}, now: t1, config: { sendVelocity: true } }).state;
    assert.equal(totU(st), 555, 'R34 B6 ordinal variant usage');
    assert.equal(totV(st), 555, 'R34 B6 ordinal variant velocity');
  }

  // R34 B7: Legacy file-scoped boolean sessionRecords["codex:file:..."] = true survives bounded backfill [02,03)
  {
    const home = fixture(t);
    const file = fs.realpathSync(write(home, '.codex/sessions/rollout-r34-b7.jsonl', [E('a', 20, H1, A)]));
    let st = reader.scan({ home, env: {}, now: t1, config: { sendVelocity: true } }).state;
    st = ack(st, reader.makeBatches(st, tenant, t1, { sendVelocity: true }));
    st.sessionRecords = { [`codex:file:${file}`]: true };
    st = restart(home, st);
    replaceAtomic(file, [ctx(A), count(0), count(30)]);
    st = reader.scan({ home, env: {}, state: st, backfill: true, since: '2026-12-31T02:00:00Z', until: '2026-12-31T03:00:00Z', now: t2, config: { sendVelocity: true } }).state;
    st = restart(home, ack(st, reader.makeBatches(st, tenant, t2, { sendVelocity: true })));
    st = reader.scan({ home, env: {}, state: st, now: t3, config: { sendVelocity: true } }).state;
    assert.equal(totU(st), 300, 'R34 B7 usage');
    assert.equal(totV(st), 300, 'R34 B7 velocity');
  }

  // R34 B8: Completed turn alone at H2 never seeds false explicit-usage evidence during legacy boolean migration
  {
    const home = fixture(t);
    const file = fs.realpathSync(write(home, '.codex/sessions/rollout-r34-b8.jsonl', [...U, turn(H2)]));
    let st = reader.scan({ home, env: {}, now: t1, config: { sendVelocity: true } }).state;
    st = ack(st, reader.makeBatches(st, tenant, t1, { sendVelocity: true }));
    st.sessionRecords = { 'codex:s': true };
    st = restart(home, st);
    replaceAtomic(file, [...S, turn(H2)]);
    st = reader.scan({ home, env: {}, state: st, backfill: true, since: dayStart, until: '2026-12-31T02:00:00Z', now: t2, config: { sendVelocity: true } }).state;
    st = restart(home, ack(st, reader.makeBatches(st, tenant, t2, { sendVelocity: true })));
    st = reader.scan({ home, env: {}, state: st, now: t3, config: { sendVelocity: true } }).state;
    st = restart(home, ack(st, reader.makeBatches(st, tenant, t3, { sendVelocity: true })));
    assert.equal(totU(st), 450, 'R34 B8 usage');
    assert.equal(totV(st), 450, 'R34 B8 velocity');
    assert.equal(turnsV(st), 1);
    fs.appendFileSync(file, JSON.stringify(C40) + '\n');
    st = reader.scan({ home, env: {}, state: st, now: t4, config: { sendVelocity: true } }).state;
    assert.equal(totU(st), 600, 'R34 B8 after C40 usage');
    assert.equal(totV(st), 600, 'R34 B8 after C40 velocity');
  }

  // R34 B9: Reused ordinal 0 across distinct turns without response_id/turn_id keeps both explicit records
  {
    const home = fixture(t);
    write(home, '.codex/sessions/rollout-r34-b9.jsonl', [
      meta('s'),
      { type: 'event_msg', timestamp: H1, payload: { type: 'task_started', turn_id: 't1' } },
      { type: 'token_usage_record', timestamp: H1, ordinal: 0, payload: { model: A, usage: usage(20) } },
      turn(H1, 't1'),
      { type: 'event_msg', timestamp: H2, payload: { type: 'task_started', turn_id: 't2' } },
      { type: 'token_usage_record', timestamp: H2, ordinal: 0, payload: { model: D, usage: usage(17) } },
      turn(H2, 't2'),
    ]);
    let st = reader.scan({ home, env: {}, now: t1, config: { sendVelocity: true } }).state;
    st = restart(home, ack(st, reader.makeBatches(st, tenant, t1, { sendVelocity: true })));
    st = reader.scan({ home, env: {}, state: st, now: t2, config: { sendVelocity: true } }).state;
    assert.equal(totU(st), 555, 'R34 B9 usage');
    assert.equal(totV(st), 555, 'R34 B9 velocity');
    assert.equal(reqU(st), 2);
    assert.equal(repV(st), 2);
    assert.equal(turnsV(st), 2);
  }
});

test('repeated grandparent guard, inline thread_id isolation, R34/legacy explicit migrations, multi-call turn dedup, anonymous bounded replay isolation, multi-file boolean migration, sentinel normalization, and unusable explicit records stay exact (R35 B1–B9)', t => {
  const tenant = '753a5a4f-c092-484b-b15e-0cfab3de4550';
  const A = 'gpt-6.3-astra';
  const D = 'gpt-6-astra';
  const H1 = '2026-12-31T01:00:01Z';
  const H1b = '2026-12-31T01:01:00Z';
  const H1c = '2026-12-31T01:01:03Z';
  const H2 = '2026-12-31T02:00:01Z';
  const H2b = '2026-12-31T02:00:02Z';
  const dayStart = '2026-12-31T00:00:00Z';
  const t1 = Date.parse('2026-12-31T03:01:00Z');
  const t2 = Date.parse('2026-12-31T03:02:00Z');
  const t3 = Date.parse('2026-12-31T03:03:00Z');
  const t4 = Date.parse('2026-12-31T03:04:00Z');
  const meta = (id, extra = {}) => ({ type: 'session_meta', payload: { id, ...extra } });
  const ctx = (model = A) => ({ type: 'turn_context', payload: { model } });
  const usage = n => ({ input_tokens: 14 * n, cached_input_tokens: 0, output_tokens: n, total_tokens: 15 * n });
  const count = (n, ts = H2) => ({ type: 'event_msg', timestamp: ts, payload: { type: 'token_count', info: { total_token_usage: usage(n) } } });
  const F = (id, ts = H2) => [meta(id), ctx(A), count(0, ts), count(30, ts)];
  const E = (id, n, timestamp = H2, model = A, extraPayload = {}) => ({
    type: 'token_usage_record', timestamp,
    payload: { ...(model ? { model } : {}), ...(id !== undefined ? { response_id: id } : {}), ...extraPayload, usage: usage(n) },
  });
  const turn = (ts, turnId) => ({ type: 'event_msg', timestamp: ts, payload: { type: 'task_complete', ...(turnId ? { turn_id: turnId } : {}), duration_ms: 1300, time_to_first_token_ms: 200 } });
  const ack = (s, batches) => {
    for (const b of batches) {
      for (const k of b.keys ?? []) delete s.pending[k];
      for (const k of b.velocityKeys ?? []) delete s.velocityPending[k];
    }
    return s;
  };
  const replaceAtomic = (file, lines) => {
    const tmp = `${file}.tmp.${process.pid}.${Math.random().toString(16).slice(2)}`;
    fs.writeFileSync(tmp, typeof lines === 'string' ? lines : lines.map(r => JSON.stringify(r)).join('\n') + '\n');
    fs.renameSync(tmp, file);
  };
  const totU = s => Object.values(s.hours).reduce((n, r) => n + r.freshInput + r.cacheRead + r.cacheWrite + r.output, 0);
  const totV = s => Object.values(s.velocity).reduce((n, r) => n + r.freshInput + r.cacheRead + r.cacheWrite + r.output, 0);
  const reqU = s => Object.values(s.hours).reduce((n, r) => n + r.requests, 0);
  const repV = s => Object.values(s.velocity).reduce((n, r) => n + r.replies, 0);
  const turnsV = s => Object.values(s.velocity).reduce((n, r) => n + r.turns, 0);

  // R35 B1: Repeated grandparent header never hijacks child session, account, or model
  {
    const home = fixture(t);
    const grandHeader = meta('g', { creator_account_id: 'grand-acct', base_instructions: { provenance: { model: D } } });
    const file = fs.realpathSync(write(home, '.codex/sessions/rollout-r35-b1.jsonl', [
      meta('s', { parent_thread_id: 'p', creator_account_id: 'child-acct' }),
      ctx(A),
      meta('p', { parent_thread_id: 'g' }),
      grandHeader,
    ]));
    let st = reader.scan({ home, env: {}, now: t1, config: { sendVelocity: true } }).state;
    st = restart(home, ack(st, reader.makeBatches(st, tenant, t1, { sendVelocity: true })));
    fs.appendFileSync(file, [
      grandHeader,
      { type: 'token_usage_record', timestamp: H2, payload: { response_id: 'r35-b1', thread_id: 's', session_id: 'g', usage: usage(20) } },
    ].map(r => JSON.stringify(r)).join('\n') + '\n');
    st = reader.scan({ home, env: {}, state: st, now: t2, config: { sendVelocity: true } }).state;
    st = restart(home, ack(st, reader.makeBatches(st, tenant, t2, { sendVelocity: true })));
    const hRows = Object.values(st.hours).filter(r => r.requests > 0);
    const vRows = Object.values(st.velocity).filter(r => r.replies > 0);
    assert.deepEqual(hRows.map(r => [r.sessionKey, r.model, r.output]), [['s', A, 20]], 'R35 B1 usage');
    assert.deepEqual(vRows.map(r => [r.sessionKey, r.model, r.output]), [['s', A, 20]], 'R35 B1 velocity');
    assert.notEqual(hRows[0].accountKey, crypto.createHash('sha256').update('grand-acct').digest('hex').slice(0, 16));
  }

  // R35 B2: Distinct inline thread/session IDs reset model context without intervening session_meta
  {
    const home = fixture(t);
    const file = fs.realpathSync(write(home, '.codex/sessions/rollout-r35-b2.jsonl', [
      E('a', 20, H1, A, { thread_id: 's', session_id: 's' }),
    ]));
    let st = reader.scan({ home, env: {}, now: t1, config: { sendVelocity: true } }).state;
    st = restart(home, ack(st, reader.makeBatches(st, tenant, t1, { sendVelocity: true })));
    fs.appendFileSync(file, JSON.stringify(E('b', 17, H2, null, { thread_id: 'x', session_id: 'x' })) + '\n');
    st = reader.scan({ home, env: {}, state: st, now: t2, config: { sendVelocity: true } }).state;
    st = restart(home, ack(st, reader.makeBatches(st, tenant, t2, { sendVelocity: true })));
    const xPre = Object.values(st.hours).filter(r => r.sessionKey === 'x' && r.requests > 0);
    assert.deepEqual(xPre.map(r => [r.model, r.output]), [['unknown', 17]], 'R35 B2 pre-ctxD must be unknown');
    fs.appendFileSync(file, [meta('x'), ctx(D)].map(r => JSON.stringify(r)).join('\n') + '\n');
    st = reader.scan({ home, env: {}, state: st, now: t3, config: { sendVelocity: true } }).state;
    const xPost = Object.values(st.hours).filter(r => r.sessionKey === 'x' && r.requests > 0);
    const sPost = Object.values(st.hours).filter(r => r.sessionKey === 's' && r.requests > 0);
    assert.deepEqual(sPost.map(r => [r.model, r.output]), [[A, 20]], 'R35 B2 s stays A');
    assert.deepEqual(xPost.map(r => [r.model, r.output]), [[D, 17]], 'R35 B2 x reconciles to D');
  }

  // R35 B3: R34 checkpoint upgrade ([s, null, 1]) never doubles an unchanged explicit record (ordinary & velocity-only)
  for (const mode of ['ordinary', 'velocity-only']) {
    const legacyDigest = x => crypto.createHash('sha256').update(x).digest('hex').slice(0, 24);
    const home = fixture(t);
    const rows = [meta('s'), { type: 'token_usage_record', timestamp: H1, ordinal: 1, payload: { model: A, usage: usage(20) } }];
    const file = fs.realpathSync(write(home, `.codex/sessions/rollout-r35-b3-${mode}.jsonl`, rows));
    const r34Key = legacyDigest('codex:' + JSON.stringify(['s', null, 1]));
    const h1Num = Math.floor(Date.parse(H1) / 3_600_000);
    let st;
    if (mode === 'ordinary') {
      st = reader.scan({ home, env: {}, now: t1, config: { sendVelocity: true } }).state;
      st = ack(st, reader.makeBatches(st, tenant, t1, { sendVelocity: true }));
      st.seen = { [r34Key]: h1Num };
      delete st.seenPacked;
      st.seenFormat = 2;
    } else {
      st = reader.scan({ home, env: {}, command: 'velocity-backfill', since: dayStart, until: '2026-12-31T02:00:00Z', now: t1, config: { sendVelocity: true } }).state;
      st = ack(st, reader.makeBatches(st, tenant, t1, { sendVelocity: true }, true));
      st.velocityReplays.__velocity_rebuilt__.seenPacked = { [String(h1Num)]: Buffer.from(r34Key.slice(0, 16), 'hex').toString('base64') };
      delete st.velocityReplays[file];
      delete st.seenFormat;
    }
    delete st.legacyCodexSessions;
    st = restart(home, st);

    replaceAtomic(file, rows);
    st = reader.scan({ home, env: {}, state: st, now: t2, config: { sendVelocity: true } }).state;
    st = restart(home, ack(st, reader.makeBatches(st, tenant, t2, { sendVelocity: true })));
    st = reader.scan({ home, env: {}, state: st, now: t3, config: { sendVelocity: true } }).state;
    assert.equal(totU(st), 300, `R35 B3 ${mode} usage`);
    assert.equal(totV(st), 300, `R35 B3 ${mode} velocity`);
    assert.equal(Object.keys(st.velocityReplays ?? {}).length, 0);
  }

  // R35 B4: Legacy migration never consumes a different session's new ID-less record (both append & atomic replace)
  for (const replaceMode of [false, true]) {
    const legacyDigest = x => crypto.createHash('sha256').update(x).digest('hex').slice(0, 24);
    const home = fixture(t);
    const h1Num = Math.floor(Date.parse(H1) / 3_600_000);
    const sRows = [meta('s'), { type: 'token_usage_record', timestamp: H1, ordinal: 1, payload: { model: A, usage: usage(20) } }];
    const xInit = [meta('x'), E('resp-x-1', 10, H1, A)];
    const xNew = { type: 'token_usage_record', timestamp: H1b, ordinal: 1, payload: { model: D, usage: usage(17) } };
    write(home, `.codex/sessions/rollout-r35-b4-s-${replaceMode}.jsonl`, sRows);
    const fileX = fs.realpathSync(write(home, `.codex/sessions/rollout-r35-b4-x-${replaceMode}.jsonl`, xInit));
    let st = reader.scan({ home, env: {}, now: t1, config: { sendVelocity: true } }).state;
    st = ack(st, reader.makeBatches(st, tenant, t1, { sendVelocity: true }));
    // Simulate pre-R34 checkpoint: s has legacy [null, 1], x has response_id "resp-x-1"
    const legacyOrd1 = legacyDigest('codex:' + JSON.stringify([null, 1]));
    const respXKey = legacyDigest('codex:' + JSON.stringify('resp-x-1'));
    st.seen = { [legacyOrd1]: h1Num, [respXKey]: h1Num };
    delete st.seenPacked;
    delete st.seenFormat;
    delete st.legacyFallbackFiles;
    delete st.legacyCodexSessions;
    st = restart(home, st);

    if (replaceMode) replaceAtomic(fileX, [...xInit, xNew]);
    else fs.appendFileSync(fileX, JSON.stringify(xNew) + '\n');
    st = reader.scan({ home, env: {}, state: st, now: t2, config: { sendVelocity: true } }).state;
    st = restart(home, ack(st, reader.makeBatches(st, tenant, t2, { sendVelocity: true })));
    st = reader.scan({ home, env: {}, state: st, now: t3, config: { sendVelocity: true } }).state;
    assert.equal(totU(st), 705, `R35 B4 replace=${replaceMode} usage`);
    assert.equal(totV(st), 705, `R35 B4 replace=${replaceMode} velocity`);
  }

  // R35 B5: Multiple ID-less calls within one turn stay distinct
  {
    const home = fixture(t);
    write(home, '.codex/sessions/rollout-r35-b5.jsonl', [
      meta('s'),
      { type: 'event_msg', timestamp: H1, payload: { type: 'task_started', turn_id: 't' } },
      { type: 'token_usage_record', timestamp: H1, payload: { model: A, usage: usage(20) } },
      { type: 'token_usage_record', timestamp: H1b, payload: { model: D, usage: usage(17) } },
      turn(H1c, 't'),
    ]);
    let st = reader.scan({ home, env: {}, now: t1, config: { sendVelocity: true } }).state;
    st = restart(home, ack(st, reader.makeBatches(st, tenant, t1, { sendVelocity: true })));
    st = reader.scan({ home, env: {}, state: st, now: t2, config: { sendVelocity: true } }).state;
    assert.equal(totU(st), 555, 'R35 B5 usage');
    assert.equal(totV(st), 555, 'R35 B5 velocity');
    assert.equal(reqU(st), 2);
    assert.equal(repV(st), 2);
    assert.equal(turnsV(st), 1);
  }

  // R35 B6: Anonymous bounded backfill / velocity-backfill never retracts named-session fallback
  for (const mode of ['ordinary', 'bounded-backfill', 'velocity-backfill']) {
    const home = fixture(t);
    const file = fs.realpathSync(write(home, `.codex/sessions/rollout-r35-b6-${mode}.jsonl`, F('s', H1)));
    let st = reader.scan({ home, env: {}, now: t1, config: { sendVelocity: true } }).state;
    st = restart(home, ack(st, reader.makeBatches(st, tenant, t1, { sendVelocity: true })));
    fs.appendFileSync(file, [meta('unknown'), E('b', 17, H2, D)].map(r => JSON.stringify(r)).join('\n') + '\n');
    if (mode === 'ordinary') {
      st = reader.scan({ home, env: {}, state: st, now: t2, config: { sendVelocity: true } }).state;
      st = restart(home, ack(st, reader.makeBatches(st, tenant, t2, { sendVelocity: true })));
    } else if (mode === 'bounded-backfill') {
      st = reader.scan({ home, env: {}, state: st, backfill: true, since: '2026-12-31T02:00:00Z', until: '2026-12-31T03:00:00Z', now: t2, config: { sendVelocity: true } }).state;
      st = restart(home, ack(st, reader.makeBatches(st, tenant, t2, { sendVelocity: true })));
    } else {
      st = reader.scan({ home, env: {}, state: st, command: 'velocity-backfill', since: '2026-12-31T02:00:00Z', until: '2026-12-31T03:00:00Z', now: t2, config: { sendVelocity: true } }).state;
      st = restart(home, ack(st, reader.makeBatches(st, tenant, t2, { sendVelocity: true }, true)));
    }
    st = reader.scan({ home, env: {}, state: st, now: t3, config: { sendVelocity: true } }).state;
    st = restart(home, ack(st, reader.makeBatches(st, tenant, t3, { sendVelocity: true })));
    st = reader.scan({ home, env: {}, state: st, now: t4, config: { sendVelocity: true } }).state;
    assert.equal(totU(st), 705, `R35 B6 ${mode} usage`);
    assert.equal(totV(st), 705, `R35 B6 ${mode} velocity`);
  }

  // R35 B7: Legacy boolean migration never transfers H1 explicit hours from headerless file1 to headerless file2
  {
    const home = fixture(t);
    const f1 = fs.realpathSync(write(home, '.codex/sessions/rollout-r35-b7-1.jsonl', [E('e1', 20, H1, A)]));
    const f2 = fs.realpathSync(write(home, '.codex/sessions/rollout-r35-b7-2.jsonl', [E('e2', 17, H2, D)]));
    let st = reader.scan({ home, env: {}, now: t1, config: { sendVelocity: true } }).state;
    st = ack(st, reader.makeBatches(st, tenant, t1, { sendVelocity: true }));
    st.sessionRecords = { [`codex:file:${f1}`]: true, [`codex:file:${f2}`]: true };
    st = restart(home, st);

    replaceAtomic(f1, '');
    replaceAtomic(f2, [ctx(A), count(0, H2), count(30, H2)]);
    st = reader.scan({ home, env: {}, state: st, backfill: true, since: '2026-12-31T02:00:00Z', until: '2026-12-31T03:00:00Z', now: t2, config: { sendVelocity: true } }).state;
    st = restart(home, ack(st, reader.makeBatches(st, tenant, t2, { sendVelocity: true })));
    st = reader.scan({ home, env: {}, state: st, now: t3, config: { sendVelocity: true } }).state;
    assert.equal(totU(st), 750, 'R35 B7 usage');
    assert.equal(totV(st), 750, 'R35 B7 velocity');
  }

  // R35 B8: All normalized session sentinels stay file-isolated (fallback retraction & task_complete turns)
  for (const sentinel of ['unknown', 'UNKNOWN', '(unknown)', 'none', 'null', 'n/a', ' unknown ']) {
    const home = fixture(t);
    write(home, '.codex/sessions/rollout-s-sent.jsonl', F(sentinel));
    write(home, '.codex/sessions/rollout-t-sent.jsonl', [meta(sentinel), E('b', 17, H2, D)]);
    const st = reader.scan({ home, env: {}, now: t1, config: { sendVelocity: true } }).state;
    assert.equal(totU(st), 705, `R35 B8 sentinel=${JSON.stringify(sentinel)} usage`);
    assert.equal(totV(st), 705, `R35 B8 sentinel=${JSON.stringify(sentinel)} velocity`);
  }
  {
    const home = fixture(t);
    write(home, '.codex/sessions/rollout-s-turn.jsonl', [meta('unknown'), ctx(A), turn(H2)]);
    write(home, '.codex/sessions/rollout-t-turn.jsonl', [meta('unknown'), ctx(D), turn(H2)]);
    const st = reader.scan({ home, env: {}, now: t1, config: { sendVelocity: true } }).state;
    assert.equal(turnsV(st), 2, 'R35 B8 separate meta("unknown") files count both turns');
  }

  // R35 B9: Unusable explicit records (bad timestamp or missing usage) preserve valid fallback and subsequent C40
  for (const badRec of [
    { type: 'token_usage_record', timestamp: 'not-a-date', payload: { response_id: 'bad-ts', model: A, usage: usage(17) } },
    { type: 'token_usage_record', timestamp: H2, payload: { response_id: 'no-usage', model: A } },
  ]) {
    const home = fixture(t);
    const file = fs.realpathSync(write(home, '.codex/sessions/rollout-r35-b9.jsonl', F('s')));
    let st = reader.scan({ home, env: {}, now: t1, config: { sendVelocity: true } }).state;
    st = restart(home, ack(st, reader.makeBatches(st, tenant, t1, { sendVelocity: true })));
    fs.appendFileSync(file, JSON.stringify(badRec) + '\n');
    st = reader.scan({ home, env: {}, state: st, now: t2, config: { sendVelocity: true } }).state;
    st = restart(home, ack(st, reader.makeBatches(st, tenant, t2, { sendVelocity: true })));
    assert.equal(totU(st), 450, `R35 B9 ${badRec.payload.response_id} preserves 450 usage`);
    assert.equal(totV(st), 450, `R35 B9 ${badRec.payload.response_id} preserves 450 velocity`);
    fs.appendFileSync(file, JSON.stringify(count(40, H2b)) + '\n');
    st = reader.scan({ home, env: {}, state: st, now: t3, config: { sendVelocity: true } }).state;
    assert.equal(totU(st), 600, `R35 B9 ${badRec.payload.response_id} C40 advances to 600 usage`);
    assert.equal(totV(st), 600, `R35 B9 ${badRec.payload.response_id} C40 advances to 600 velocity`);
  }
});

test('evidence/oversized projection, inline sentinel fallthrough, synthetic target check, R33–R35 upgrades, multi-file boolean conservation, and future-record cursor preservation (R36 B1–B10)', t => {
  const tenant = '753a5a4f-c092-484b-b15e-0cfab3de4550';
  const A = 'gpt-6.3-astra';
  const D = 'gpt-6-astra';
  const H1 = '2026-12-31T01:00:01Z';
  const H1b = '2026-12-31T01:01:00Z';
  const H1c = '2026-12-31T01:01:03Z';
  const H2 = '2026-12-31T02:00:01Z';
  const H5 = '2026-12-31T05:00:01Z';
  const dayStart = '2026-12-31T00:00:00Z';
  const t1 = Date.parse('2026-12-31T03:01:00Z');
  const t2 = Date.parse('2026-12-31T03:02:00Z');
  const t3 = Date.parse('2026-12-31T03:03:00Z');
  const tLater1 = Date.parse('2026-12-31T06:01:00Z');
  const tLater2 = Date.parse('2026-12-31T06:02:00Z');
  const meta = (id, extra = {}) => ({ type: 'session_meta', payload: { id, ...extra } });
  const ctx = (model = A) => ({ type: 'turn_context', payload: { model } });
  const usage = n => ({ input_tokens: 14 * n, cached_input_tokens: 0, output_tokens: n, total_tokens: 15 * n });
  const count = (n, ts = H2) => ({ type: 'event_msg', timestamp: ts, payload: { type: 'token_count', info: { total_token_usage: usage(n) } } });
  const E = (id, n, timestamp = H2, model = A, extraPayload = {}, extraTop = {}) => ({
    type: 'token_usage_record', timestamp, ...extraTop,
    payload: { ...(model ? { model } : {}), ...(id !== undefined ? { response_id: id } : {}), ...extraPayload, usage: usage(n) },
  });
  const turn = (ts, turnId) => ({ type: 'event_msg', timestamp: ts, payload: { type: 'task_complete', ...(turnId ? { turn_id: turnId } : {}), duration_ms: 1300, time_to_first_token_ms: 200 } });
  const ack = (s, batches) => {
    for (const b of batches) {
      for (const k of b.keys ?? []) delete s.pending[k];
      for (const k of b.velocityKeys ?? []) delete s.velocityPending[k];
    }
    return s;
  };
  const replaceAtomic = (file, lines) => {
    const tmp = `${file}.tmp.${process.pid}.${Math.random().toString(16).slice(2)}`;
    fs.writeFileSync(tmp, typeof lines === 'string' ? lines : lines.map(r => JSON.stringify(r)).join('\n') + '\n');
    fs.renameSync(tmp, file);
  };
  const totU = s => Object.values(s.hours).reduce((n, r) => n + r.freshInput + r.cacheRead + r.cacheWrite + r.output, 0);
  const totV = s => Object.values(s.velocity).reduce((n, r) => n + r.freshInput + r.cacheRead + r.cacheWrite + r.output, 0);
  const turnsV = s => Object.values(s.velocity).reduce((n, r) => n + r.turns, 0);
  const legacyDigest = x => crypto.createHash('sha256').update(x).digest('hex').slice(0, 24);

  // R36 B1: sendEvidence & oversized (>1 MiB) projection preserve payload.thread_id / thread_id / session_id
  for (const variant of ['evidence', 'evidence-vel-first', 'oversized']) {
    const home = fixture(t);
    const sendEvidence = variant !== 'oversized';
    const bigPad = variant === 'oversized' ? 'x'.repeat(1_100_000) : undefined;
    const file = fs.realpathSync(write(home, `.codex/sessions/rollout-r36-b1-${variant}.jsonl`, [
      meta('s', { creator_account_id: 'acct-s' }),
      ctx(A),
      E('r1', 20, H1, A),
    ]));
    let st = reader.scan({ home, env: {}, now: t1, config: { sendVelocity: true, sendEvidence } }).state;
    st = restart(home, ack(st, reader.makeBatches(st, tenant, t1, { sendVelocity: true })));
    const inlineRec = {
      type: 'token_usage_record', timestamp: H2,
      payload: { response_id: 'r2', thread_id: 'x', usage: usage(17), ...(bigPad ? { ignored_blob: bigPad } : {}) },
    };
    fs.appendFileSync(file, JSON.stringify(inlineRec) + '\n');
    if (variant === 'evidence-vel-first') {
      st = reader.scan({ home, env: {}, state: st, command: 'velocity-backfill', since: dayStart, until: '2026-12-31T03:00:00Z', now: t2, config: { sendVelocity: true, sendEvidence } }).state;
      st = restart(home, ack(st, reader.makeBatches(st, tenant, t2, { sendVelocity: true }, true)));
    }
    st = reader.scan({ home, env: {}, state: st, now: t2, config: { sendVelocity: true, sendEvidence } }).state;
    st = restart(home, ack(st, reader.makeBatches(st, tenant, t2, { sendVelocity: true })));
    fs.appendFileSync(file, [meta('x'), ctx(D)].map(r => JSON.stringify(r)).join('\n') + '\n');
    st = reader.scan({ home, env: {}, state: st, now: t3, config: { sendVelocity: true, sendEvidence } }).state;
    const hRows = Object.values(st.hours).filter(r => r.requests > 0).sort((a, b) => a.sessionKey.localeCompare(b.sessionKey));
    const vRows = Object.values(st.velocity).filter(r => r.replies > 0).sort((a, b) => a.sessionKey.localeCompare(b.sessionKey));
    assert.deepEqual(hRows.map(r => [r.sessionKey, r.model, r.output]), [['s', A, 20], ['x', D, 17]], `R36 B1 ${variant} usage`);
    assert.deepEqual(vRows.map(r => [r.sessionKey, r.model, r.output]), [['s', A, 20], ['x', D, 17]], `R36 B1 ${variant} velocity`);
    assert.notEqual(hRows[1].accountKey, hRows[0].accountKey, `R36 B1 ${variant} resets account on inline switch`);
  }

  // R36 B2: Sentinel thread_id ("unknown", "n/a", whitespace) never masks valid session_id
  for (const badThread of ['unknown', 'n/a', '   ', '\u00A0']) {
    const home = fixture(t);
    const file = fs.realpathSync(write(home, '.codex/sessions/rollout-r36-b2.jsonl', [
      meta('s'), ctx(A),
      E('r2', 17, H2, null, { thread_id: badThread, session_id: 'x' }),
    ]));
    let st = reader.scan({ home, env: {}, now: t1, config: { sendVelocity: true } }).state;
    st = restart(home, ack(st, reader.makeBatches(st, tenant, t1, { sendVelocity: true })));
    fs.appendFileSync(file, [meta('x'), ctx(D)].map(r => JSON.stringify(r)).join('\n') + '\n');
    st = reader.scan({ home, env: {}, state: st, now: t2, config: { sendVelocity: true } }).state;
    const hRows = Object.values(st.hours).filter(r => r.requests > 0);
    const vRows = Object.values(st.velocity).filter(r => r.replies > 0);
    assert.deepEqual(hRows.map(r => [r.sessionKey, r.model, r.output]), [['x', D, 17]], `R36 B2 thread=${JSON.stringify(badThread)} usage`);
    assert.deepEqual(vRows.map(r => [r.sessionKey, r.model, r.output]), [['x', D, 17]], `R36 B2 thread=${JSON.stringify(badThread)} velocity`);
  }

  // R36 B3: Synthetic validation evaluates target session's model after inline resolution
  {
    const home = fixture(t);
    const file = fs.realpathSync(write(home, '.codex/sessions/rollout-r36-b3.jsonl', [
      meta('x'), ctx(D),
      meta('s'), ctx('<synthetic>'),
    ]));
    let st = reader.scan({ home, env: {}, now: t1, config: { sendVelocity: true } }).state;
    st = restart(home, ack(st, reader.makeBatches(st, tenant, t1, { sendVelocity: true })));
    fs.appendFileSync(file, JSON.stringify(E('r3', 17, H2, null, { thread_id: 'x' })) + '\n');
    st = reader.scan({ home, env: {}, state: st, now: t2, config: { sendVelocity: true } }).state;
    const hRows = Object.values(st.hours).filter(r => r.requests > 0);
    const vRows = Object.values(st.velocity).filter(r => r.replies > 0);
    assert.deepEqual(hRows.map(r => [r.sessionKey, r.model, r.output]), [['x', D, 17]], 'R36 B3 x/D restored across s/<synthetic> usage');
    assert.deepEqual(vRows.map(r => [r.sessionKey, r.model, r.output]), [['x', D, 17]], 'R36 B3 x/D restored across s/<synthetic> velocity');
    // Converse: returning inline to s/<synthetic> drops model-less record without clobbering x/D
    fs.appendFileSync(file, [
      E('r3-syn', 10, H2, null, { thread_id: 's' }),
      E('r3-x2', 10, H2, null),
    ].map(r => JSON.stringify(r)).join('\n') + '\n');
    st = reader.scan({ home, env: {}, state: st, now: t3, config: { sendVelocity: true } }).state;
    assert.equal(totU(st), 405, 'R36 B3 converse preserves x/D and ignores s/<synthetic>');
    assert.equal(totV(st), 405, 'R36 B3 converse velocity');
  }

  // R36 B4: Headerless ID-less record with inline owner s, ordinal 1 upgraded from R33/R34/R35 (ordinary & velocity-first)
  for (const prevVer of ['r33', 'r34', 'r35']) {
    for (const mode of ['ordinary', 'velocity-only']) {
      const home = fixture(t);
      const rows = [{ type: 'token_usage_record', timestamp: H1, ordinal: 1, payload: { model: A, thread_id: 's', usage: usage(20) } }];
      const file = fs.realpathSync(write(home, `.codex/sessions/rollout-r36-b4-${prevVer}-${mode}.jsonl`, rows));
      const h1Num = Math.floor(Date.parse(H1) / 3_600_000);
      const oldId = prevVer === 'r33' ? [null, 1] : [file, null, 1];
      const oldKey = legacyDigest('codex:' + JSON.stringify(oldId));
      // Simulate R33/R34/R35 checkpoint (which ignored inline thread_id so stored sessionKey='unknown')
      const baseRows = [{ type: 'token_usage_record', timestamp: H1, ordinal: 1, payload: { model: A, usage: usage(20) } }];
      replaceAtomic(file, baseRows);
      let st;
      if (mode === 'ordinary') {
        st = reader.scan({ home, env: {}, now: t1, config: { sendVelocity: true } }).state;
        st = ack(st, reader.makeBatches(st, tenant, t1, { sendVelocity: true }));
        st.seen = { [oldKey]: h1Num };
        delete st.seenPacked;
        if (prevVer === 'r33') delete st.seenFormat;
        else st.seenFormat = prevVer === 'r34' ? 2 : 3;
      } else {
        st = reader.scan({ home, env: {}, command: 'velocity-backfill', since: dayStart, until: '2026-12-31T02:00:00Z', now: t1, config: { sendVelocity: true } }).state;
        st = ack(st, reader.makeBatches(st, tenant, t1, { sendVelocity: true }, true));
        st.velocityReplays.__velocity_rebuilt__.seenPacked = { [String(h1Num)]: Buffer.from(oldKey.slice(0, 16), 'hex').toString('base64') };
        delete st.seenFormat;
      }
      delete st.legacyCodexSessions;
      delete st.legacyExplicitFiles;
      st = restart(home, st);

      replaceAtomic(file, rows);
      st = reader.scan({ home, env: {}, state: st, now: t2, config: { sendVelocity: true } }).state;
      st = restart(home, ack(st, reader.makeBatches(st, tenant, t2, { sendVelocity: true })));
      st = reader.scan({ home, env: {}, state: st, now: t3, config: { sendVelocity: true } }).state;
      const hRows = Object.values(st.hours).filter(r => r.requests > 0);
      const vRows = Object.values(st.velocity).filter(r => r.replies > 0);
      assert.deepEqual(hRows.map(r => [r.sessionKey, r.model, r.freshInput + r.output]), [['s', A, 300]], `R36 B4 ${prevVer}/${mode} usage ownership`);
      assert.deepEqual(vRows.map(r => [r.sessionKey, r.model, r.freshInput + r.output]), [['s', A, 300]], `R36 B4 ${prevVer}/${mode} velocity ownership`);
      assert.equal(totU(st), 300, `R36 B4 ${prevVer}/${mode} usage`);
      assert.equal(totV(st), 300, `R36 B4 ${prevVer}/${mode} velocity`);
      assert.equal(Object.keys(st.velocityReplays ?? {}).length, 0, `R36 B4 ${prevVer}/${mode} clean replays`);
    }
  }

  // R36 B5: session_meta("unknown") + task_complete upgraded from R33–R35 keeps 1 turn (ordinary & velocity-first)
  for (const mode of ['ordinary', 'velocity-only']) {
    const home = fixture(t);
    const rows = [meta('unknown'), ctx(A), turn(H2)];
    const file = fs.realpathSync(write(home, `.codex/sessions/rollout-r36-b5-${mode}.jsonl`, rows));
    const h2Num = Math.floor(Date.parse(H2) / 3_600_000);
    const legacyTurnKey = legacyDigest('codex:task_complete:' + JSON.stringify(['unknown', H2, 1300, 200, null]));
    let st;
    if (mode === 'ordinary') {
      st = reader.scan({ home, env: {}, now: t1, config: { sendVelocity: true } }).state;
      st = ack(st, reader.makeBatches(st, tenant, t1, { sendVelocity: true }));
      st.seen = { [legacyTurnKey]: h2Num };
      delete st.seenPacked;
      st.seenFormat = 2;
    } else {
      st = reader.scan({ home, env: {}, command: 'velocity-backfill', since: dayStart, until: '2026-12-31T03:00:00Z', now: t1, config: { sendVelocity: true } }).state;
      st = ack(st, reader.makeBatches(st, tenant, t1, { sendVelocity: true }, true));
      st.velocityReplays.__velocity_rebuilt__.seenPacked = { [String(h2Num)]: Buffer.from(legacyTurnKey.slice(0, 16), 'hex').toString('base64') };
      delete st.seenFormat;
    }
    delete st.legacyCodexSessions;
    delete st.legacyExplicitFiles;
    st = restart(home, st);

    replaceAtomic(file, rows);
    st = reader.scan({ home, env: {}, state: st, now: t2, config: { sendVelocity: true } }).state;
    st = restart(home, ack(st, reader.makeBatches(st, tenant, t2, { sendVelocity: true })));
    st = reader.scan({ home, env: {}, state: st, now: t3, config: { sendVelocity: true } }).state;
    assert.equal(turnsV(st), 1, `R36 B5 ${mode} preserves 1 turn`);
    assert.equal(Object.keys(st.velocityReplays ?? {}).length, 0, `R36 B5 ${mode} clean replays`);
  }

  // R36 B6: R34 active-turn task_started(t) + ID-less/ordinal-less record replayed under R37 keeps 300 (ordinary & velocity-first)
  for (const mode of ['ordinary', 'velocity-only']) {
    const home = fixture(t);
    const rows = [
      meta('s'),
      { type: 'event_msg', timestamp: H1, payload: { type: 'task_started', turn_id: 't' } },
      { type: 'token_usage_record', timestamp: H1, payload: { model: A, usage: usage(20) } },
    ];
    const file = fs.realpathSync(write(home, `.codex/sessions/rollout-r36-b6-${mode}.jsonl`, rows));
    const h1Num = Math.floor(Date.parse(H1) / 3_600_000);
    const r34TsKey = legacyDigest('codex:' + JSON.stringify(['s', null, null, H1]));
    let st;
    if (mode === 'ordinary') {
      st = reader.scan({ home, env: {}, now: t1, config: { sendVelocity: true } }).state;
      st = ack(st, reader.makeBatches(st, tenant, t1, { sendVelocity: true }));
      st.seen = { [r34TsKey]: h1Num };
      delete st.seenPacked;
      st.seenFormat = 2;
    } else {
      st = reader.scan({ home, env: {}, command: 'velocity-backfill', since: dayStart, until: '2026-12-31T02:00:00Z', now: t1, config: { sendVelocity: true } }).state;
      st = ack(st, reader.makeBatches(st, tenant, t1, { sendVelocity: true }, true));
      st.velocityReplays.__velocity_rebuilt__.seenPacked = { [String(h1Num)]: Buffer.from(r34TsKey.slice(0, 16), 'hex').toString('base64') };
      delete st.seenFormat;
    }
    delete st.legacyCodexSessions;
    delete st.legacyExplicitFiles;
    st = restart(home, st);

    replaceAtomic(file, rows);
    st = reader.scan({ home, env: {}, state: st, now: t2, config: { sendVelocity: true } }).state;
    st = restart(home, ack(st, reader.makeBatches(st, tenant, t2, { sendVelocity: true })));
    st = reader.scan({ home, env: {}, state: st, now: t3, config: { sendVelocity: true } }).state;
    assert.equal(totU(st), 300, `R36 B6 ${mode} usage`);
    assert.equal(totV(st), 300, `R36 B6 ${mode} velocity`);
    assert.equal(Object.keys(st.velocityReplays ?? {}).length, 0, `R36 B6 ${mode} clean replays`);
  }

  // R36 B7: R35 active-turn upgrade + appended 2nd call 59s later + full transcript replace stays 555 (300 A + 255 D)
  {
    const home = fixture(t);
    const initRows = [
      meta('s'),
      { type: 'event_msg', timestamp: H1, payload: { type: 'task_started', turn_id: 't' } },
      { type: 'token_usage_record', timestamp: H1, payload: { model: A, usage: usage(20) } },
    ];
    const appendRows = [
      { type: 'token_usage_record', timestamp: H1b, payload: { model: D, usage: usage(17) } },
      turn(H1c, 't'),
    ];
    const file = fs.realpathSync(write(home, '.codex/sessions/rollout-r36-b7.jsonl', initRows));
    const h1Num = Math.floor(Date.parse(H1) / 3_600_000);
    const r35TurnKey = legacyDigest('codex:' + JSON.stringify(['s', 't', null]));
    let st = reader.scan({ home, env: {}, now: t1, config: { sendVelocity: true } }).state;
    st = ack(st, reader.makeBatches(st, tenant, t1, { sendVelocity: true }));
    st.seen = { [r35TurnKey]: h1Num };
    delete st.seenPacked;
    st.seenFormat = 2;
    delete st.legacyCodexSessions;
    delete st.legacyExplicitFiles;
    st = restart(home, st);

    fs.appendFileSync(file, appendRows.map(r => JSON.stringify(r)).join('\n') + '\n');
    st = reader.scan({ home, env: {}, state: st, now: t2, config: { sendVelocity: true } }).state;
    st = restart(home, ack(st, reader.makeBatches(st, tenant, t2, { sendVelocity: true })));
    assert.equal(totU(st), 555, 'R36 B7 after append usage');
    assert.equal(totV(st), 555, 'R36 B7 after append velocity');

    replaceAtomic(file, [...initRows, ...appendRows]);
    st = reader.scan({ home, env: {}, state: st, now: t3, config: { sendVelocity: true } }).state;
    const byModelU = Object.fromEntries(Object.values(st.hours).filter(r => r.requests > 0).map(r => [r.model, r.freshInput + r.output]));
    const byModelV = Object.fromEntries(Object.values(st.velocity).filter(r => r.replies > 0).map(r => [r.model, r.freshInput + r.output]));
    assert.deepEqual(byModelU, { [A]: 300, [D]: 255 }, 'R36 B7 after replace usage');
    assert.deepEqual(byModelV, { [A]: 300, [D]: 255 }, 'R36 B7 after replace velocity');
    assert.equal(turnsV(st), 1);
  }

  // R36 B8: New file with x's first ID-less ordinal-1 record never consumes s's legacy [null, 1] from intact file
  {
    const home = fixture(t);
    const h1Num = Math.floor(Date.parse(H1) / 3_600_000);
    write(home, '.codex/sessions/rollout-r36-b8-intact.jsonl', [
      meta('s'), { type: 'token_usage_record', timestamp: H1, ordinal: 1, payload: { model: A, usage: usage(20) } },
      meta('x'), E('resp-x', 20, H1, A),
    ]);
    let st = reader.scan({ home, env: {}, now: t1, config: { sendVelocity: true } }).state;
    st = ack(st, reader.makeBatches(st, tenant, t1, { sendVelocity: true }));
    st.seen = {
      [legacyDigest('codex:' + JSON.stringify([null, 1]))]: h1Num,
      [legacyDigest('codex:' + JSON.stringify('resp-x'))]: h1Num,
    };
    delete st.seenPacked;
    delete st.seenFormat;
    delete st.legacyFallbackFiles;
    delete st.legacyCodexSessions;
    delete st.legacyExplicitFiles;
    st = restart(home, st);

    write(home, '.codex/sessions/rollout-r36-b8-new.jsonl', [
      meta('x'), { type: 'token_usage_record', timestamp: H1b, ordinal: 1, payload: { model: D, usage: usage(17) } },
    ]);
    st = reader.scan({ home, env: {}, state: st, now: t2, config: { sendVelocity: true } }).state;
    st = restart(home, ack(st, reader.makeBatches(st, tenant, t2, { sendVelocity: true })));
    st = reader.scan({ home, env: {}, state: st, now: t3, config: { sendVelocity: true } }).state;
    assert.equal(totU(st), 855, 'R36 B8 usage');
    assert.equal(totV(st), 855, 'R36 B8 velocity');
  }

  // R36 B9: Multi-file R32 boolean sessionRecords upgrade preserves file A's H1 explicit ownership
  {
    const home = fixture(t);
    const fA = fs.realpathSync(write(home, '.codex/sessions/rollout-r36-b9-a.jsonl', [
      E('a1', 20, H1, A),
      E('a2', 17, H2, D),
    ]));
    const fB = fs.realpathSync(write(home, '.codex/sessions/rollout-r36-b9-b.jsonl', [
      E('b1', 10, H1, A),
    ]));
    let st = reader.scan({ home, env: {}, now: t1, config: { sendVelocity: true } }).state;
    st = ack(st, reader.makeBatches(st, tenant, t1, { sendVelocity: true }));
    st.sessionRecords = { [`codex:file:${fA}`]: true, [`codex:file:${fB}`]: true };
    st = restart(home, st);

    replaceAtomic(fA, [ctx(A), count(0, H2), count(30, H2)]);
    replaceAtomic(fB, '');
    st = reader.scan({ home, env: {}, state: st, backfill: true, since: '2026-12-31T02:00:00Z', until: '2026-12-31T03:00:00Z', now: t2, config: { sendVelocity: true } }).state;
    st = restart(home, ack(st, reader.makeBatches(st, tenant, t2, { sendVelocity: true })));
    st = reader.scan({ home, env: {}, state: st, now: t3, config: { sendVelocity: true } }).state;
    assert.equal(totU(st), 450, 'R36 B9 usage');
    assert.equal(totV(st), 450, 'R36 B9 velocity');
  }

  // R36 B10: Future-dated explicit record preserves valid fallback and cursor until clock advances into window
  {
    const home = fixture(t);
    const file = fs.realpathSync(write(home, '.codex/sessions/rollout-r36-b10.jsonl', [
      meta('s'), ctx(A), count(0, H2), count(30, H2),
    ]));
    let st = reader.scan({ home, env: {}, now: t1, config: { sendVelocity: true } }).state;
    st = restart(home, ack(st, reader.makeBatches(st, tenant, t1, { sendVelocity: true })));
    assert.equal(totU(st), 450);
    assert.equal(totV(st), 450);

    fs.appendFileSync(file, JSON.stringify(E('fut', 17, H5, D)) + '\n');
    st = reader.scan({ home, env: {}, state: st, now: t2, config: { sendVelocity: true } }).state;
    st = restart(home, ack(st, reader.makeBatches(st, tenant, t2, { sendVelocity: true })));
    assert.equal(totU(st), 450, 'R36 B10 preserves 450 fallback before future horizon');
    assert.equal(totV(st), 450, 'R36 B10 preserves 450 velocity before future horizon');

    // Advance reader clock by 3 hours so H5 is in-window; run repeatedly
    st = reader.scan({ home, env: {}, state: st, now: tLater1, config: { sendVelocity: true } }).state;
    st = restart(home, ack(st, reader.makeBatches(st, tenant, tLater1, { sendVelocity: true })));
    assert.equal(totU(st), 255, 'R36 B10 transitions to 255 explicit once clock advances');
    assert.equal(totV(st), 255, 'R36 B10 transitions velocity to 255 once clock advances');

    st = reader.scan({ home, env: {}, state: st, now: tLater2, config: { sendVelocity: true } }).state;
    assert.equal(totU(st), 255, 'R36 B10 remains 255 on subsequent scan');
    assert.equal(totV(st), 255, 'R36 B10 velocity remains 255 on subsequent scan');
  }

  // R37 B2: Future-dated record before an in-window record never suppresses the later valid record
  // (both far-future 2039 timestamp AND near-future 05:00:01Z that enters window after clock advance)
  for (const futureTs of ['2039-12-31T05:00:01Z', H5]) {
    const home = fixture(t);
    write(home, `.codex/sessions/rollout-r37-b2-${futureTs.slice(0, 4)}.jsonl`, [
      meta('s'),
      ctx(A),
      E('later', 17, futureTs, D),
      E('now', 20, H1, A),
    ]);
    let st = reader.scan({ home, env: {}, now: Date.parse('2026-12-31T03:00:00Z'), config: { sendVelocity: true } }).state;
    st = restart(home, ack(st, reader.makeBatches(st, tenant, Date.parse('2026-12-31T03:00:00Z'), { sendVelocity: true })));
    assert.equal(totU(st), 300, `R37 B2 ${futureTs} at 03:00 usage`);
    assert.equal(totV(st), 300, `R37 B2 ${futureTs} at 03:00 velocity`);

    st = reader.scan({ home, env: {}, state: st, now: Date.parse('2026-12-31T04:00:00Z'), config: { sendVelocity: true } }).state;
    st = restart(home, ack(st, reader.makeBatches(st, tenant, Date.parse('2026-12-31T04:00:00Z'), { sendVelocity: true })));
    assert.equal(totU(st), 300, `R37 B2 ${futureTs} at 04:00 usage`);
    assert.equal(totV(st), 300, `R37 B2 ${futureTs} at 04:00 velocity`);

    st = reader.scan({ home, env: {}, state: st, now: Date.parse('2026-12-31T06:00:00Z'), config: { sendVelocity: true } }).state;
    st = restart(home, ack(st, reader.makeBatches(st, tenant, Date.parse('2026-12-31T06:00:00Z'), { sendVelocity: true })));
    const expectedAt06 = futureTs === H5 ? 555 : 300;
    assert.equal(totU(st), expectedAt06, `R37 B2 ${futureTs} at 06:00 usage`);
    assert.equal(totV(st), expectedAt06, `R37 B2 ${futureTs} at 06:00 velocity`);

    st = reader.scan({ home, env: {}, state: st, now: Date.parse('2026-12-31T06:05:00Z'), config: { sendVelocity: true } }).state;
    assert.equal(totU(st), expectedAt06, `R37 B2 ${futureTs} at 06:05 idempotent usage`);
    assert.equal(totV(st), expectedAt06, `R37 B2 ${futureTs} at 06:05 idempotent velocity`);
  }
});
