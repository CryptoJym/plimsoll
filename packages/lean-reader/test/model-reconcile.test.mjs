import { test } from 'node:test';
import assert from 'node:assert/strict';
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
