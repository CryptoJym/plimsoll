import { test } from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import crypto from 'node:crypto';
import * as reader from '../dist/plimsoll-lean.mjs';

const NOW = Date.parse('2026-12-05T00:10:00Z');
const sha256 = value => crypto.createHash('sha256').update(value).digest('hex');

function fixture(t) {
  const home = fs.mkdtempSync(path.join(os.tmpdir(), 'lean-ag-'));
  t.after(() => fs.rmSync(home, { recursive: true, force: true }));
  return home;
}

function writeTranscript(rootDir, sessionId, lines, mtimeMs = NOW) {
  const file = path.join(rootDir, sessionId, '.system_generated', 'logs', 'transcript.jsonl');
  fs.mkdirSync(path.dirname(file), { recursive: true });
  fs.writeFileSync(file, lines.map(l => (typeof l === 'string' ? l : JSON.stringify(l))).join('\n') + '\n');
  const sec = mtimeMs / 1000;
  fs.utimesSync(file, sec, sec);
  return file;
}

function planner(step, createdAt, opts = {}) {
  const rec = {
    step_index: step,
    source: 'MODEL',
    type: 'PLANNER_RESPONSE',
    status: 'DONE',
    created_at: createdAt,
    model: opts.model ?? 'gemini-4-neon-xhigh',
    input_tokens: opts.input ?? 1000,
    cache_read_tokens: opts.cache ?? 500,
    output_tokens: opts.output ?? 1200,
  };
  if (opts.toolCalls !== undefined) rec.tool_calls = opts.toolCalls;
  if (opts.content !== undefined) rec.content = opts.content;
  return rec;
}

const generic = (step, createdAt, content = 'tool output') => ({
  step_index: step, source: 'MODEL', type: 'GENERIC', status: 'DONE', created_at: createdAt, content,
});

const userInput = (step, createdAt, content = 'next prompt') => ({
  step_index: step, source: 'USER_EXPLICIT', type: 'USER_INPUT', status: 'DONE', created_at: createdAt, content,
});

test('Antigravity discovers desktop, CLI and T3 hash roots while skipping non-hash dirs', async t => {
  const home = fixture(t);
  const desktopBrain = path.join(home, '.gemini/antigravity/brain');
  const cliBrain = path.join(home, '.gemini/antigravity-cli/brain');
  const emailHash = sha256('antigravity-aiutlyze-gmail-com');
  const plainHash = sha256('antigravity');
  const unknownHash = sha256('deleted-profile');
  const t3Base = path.join(home, '.t3/userdata/providers/antigravity');

  fs.mkdirSync(path.join(home, '.gemini'), { recursive: true });
  fs.writeFileSync(path.join(home, '.gemini/installation_id'), 'desktop-install-uuid\n');
  fs.mkdirSync(path.join(home, '.gemini/antigravity-cli'), { recursive: true });
  fs.writeFileSync(path.join(home, '.gemini/antigravity-cli/installation_id'), 'cli-install-uuid\n');

  fs.mkdirSync(path.join(home, '.t3/userdata'), { recursive: true });
  fs.writeFileSync(path.join(home, '.t3/userdata/settings.json'), JSON.stringify({
    providerInstances: {
      'antigravity-aiutlyze-gmail-com': {
        driver: 'antigravity',
        displayName: 'Antigravity · aiutlyze@gmail.com',
        environment: [{ name: 'SECRET_API_KEY', value: 'super-secret-value-never-retained', sensitive: true }],
      },
      'antigravity': {
        driver: 'antigravity',
        displayName: 'Antigravity',
      },
    },
  }));

  writeTranscript(desktopBrain, 'sess-desktop', [planner(1, '2026-12-05T00:01:00Z', { output: 200 })]);
  writeTranscript(cliBrain, 'sess-cli', [planner(1, '2026-12-05T00:01:00Z', { output: 300 })]);
  writeTranscript(path.join(t3Base, emailHash, 'antigravity-acp/brain'), 'sess-t3-email', [planner(1, '2026-12-05T00:01:00Z', { output: 400 })]);
  writeTranscript(path.join(t3Base, plainHash, 'antigravity-acp/brain'), 'sess-t3-plain', [planner(1, '2026-12-05T00:01:00Z', { output: 500 })]);
  writeTranscript(path.join(t3Base, unknownHash, 'antigravity-acp/brain'), 'sess-t3-unknown', [planner(1, '2026-12-05T00:01:00Z', { output: 600 })]);
  // Non-hash backup directory must be ignored.
  writeTranscript(path.join(t3Base, '.backup-2026', 'antigravity-acp/brain'), 'sess-ignored', [planner(1, '2026-12-05T00:01:00Z', { output: 999 })]);

  const bySession = rows => Object.fromEntries(rows.map(r => [r.sessionKey, r]));

  const sync = reader.scan({ home, env: {}, now: NOW });
  const syncMap = bySession(sync.rows);
  assert.deepEqual(Object.keys(syncMap).sort(), ['sess-cli', 'sess-desktop', 'sess-t3-email', 'sess-t3-plain', 'sess-t3-unknown']);
  assert.equal(syncMap['sess-desktop'].accountKey, reader.accountKey('antigravity:desktop-install-uuid'));
  assert.equal(syncMap['sess-cli'].accountKey, reader.accountKey('antigravity:desktop-install-uuid'));
  assert.equal(syncMap['sess-t3-email'].accountKey, reader.accountKey('antigravity:aiutlyze@gmail.com'));
  assert.equal(syncMap['sess-t3-plain'].accountKey, reader.accountKey('antigravity-t3:antigravity'));
  assert.equal(syncMap['sess-t3-unknown'].accountKey, reader.accountKey(`antigravity-t3:${unknownHash.slice(0, 16)}`));
  assert.ok(!JSON.stringify(sync.state).includes('super-secret-value-never-retained'));

  // Without ~/.gemini/installation_id, CLI root falls back to its own parent installation_id.
  fs.unlinkSync(path.join(home, '.gemini/installation_id'));
  const fallbackMap = bySession(reader.scan({ home, env: {}, now: NOW }).rows);
  assert.equal(fallbackMap['sess-cli'].accountKey, reader.accountKey('antigravity:cli-install-uuid'));
  assert.equal(fallbackMap['sess-desktop'].accountKey, 'antigravity:default');

  // Async discovery via runPass must match sync discovery exactly.
  const stateDir = path.join(home, 'state');
  const asyncPass = await reader.runPass({ home, env: {}, now: NOW, stateDir, dryRun: true });
  assert.deepEqual(Object.keys(bySession(asyncPass.rows)).sort(), ['sess-cli', 'sess-desktop', 'sess-t3-email', 'sess-t3-plain', 'sess-t3-unknown']);
});

test('Antigravity times PLANNER_RESPONSE -> first GENERIC only, excludes tc=0 pauses and flushes on USER_INPUT or next PLANNER_RESPONSE', t => {
  const home = fixture(t);
  const brain = path.join(home, '.gemini/antigravity/brain');
  writeTranscript(brain, 'sess-timing', [
    userInput(0, '2026-12-05T00:00:00Z'),
    // Step 1: tc=2, 1200 tok, GENERIC #1 at +8s -> 150 tok/s; GENERIC #2 at +20s must be ignored.
    planner(1, '2026-12-05T00:00:00Z', { output: 1200, toolCalls: [{ name: 'run_command', args: { Cwd: '/tmp/ignored' } }, { name: 'read_file' }] }),
    generic(2, '2026-12-05T00:00:08Z'),
    generic(3, '2026-12-05T00:00:20Z'),
    // Step 4: tc=0 final reply, followed 400s later by USER_INPUT -> must be untimed.
    planner(4, '2026-12-05T00:00:21Z', { output: 900, toolCalls: [] }),
    userInput(5, '2026-12-05T00:07:01Z'),
    // Step 6: tc=1 followed directly by USER_INPUT (no GENERIC) -> flushed untimed.
    planner(6, '2026-12-05T00:07:01Z', { output: 700, toolCalls: [{ name: 'read_file' }] }),
    userInput(7, '2026-12-05T00:07:30Z'),
    // Step 8: tc=1 followed directly by Step 9 PLANNER_RESPONSE -> Step 8 flushed untimed; Step 9 timed by Step 10 GENERIC (+5s -> 100 tok/s).
    planner(8, '2026-12-05T00:07:30Z', { output: 600, toolCalls: [{ name: 'read_file' }] }),
    planner(9, '2026-12-05T00:07:45Z', { output: 500, toolCalls: [{ name: 'read_file' }] }),
    generic(10, '2026-12-05T00:07:50Z'),
    // Step 11: tc=1 with 0s diff (same second) -> tokens counted, untimed (< 0.3s).
    planner(11, '2026-12-05T00:08:00Z', { output: 400, toolCalls: [{ name: 'read_file' }] }),
    generic(12, '2026-12-05T00:08:00Z'),
  ]);

  const res = reader.scan({ home, env: {}, now: NOW });
  assert.equal(res.rows.length, 1);
  assert.equal(res.rows[0].requests, 6);
  assert.equal(res.rows[0].output, 1200 + 900 + 700 + 600 + 500 + 400);

  const vel = Object.values(res.state.velocity);
  assert.equal(vel.length, 1);
  assert.equal(vel[0].effort, 'xhigh');
  assert.equal(vel[0].model, 'gemini-4-neon-xhigh');
  assert.equal(vel[0].replies, 6);
  assert.equal(vel[0].timed, 2);
  assert.equal(vel[0].sOut, 1700);
  assert.equal(vel[0].sDur, 13);
});

test('Antigravity preserves in-flight pendingAg across ticks and flushes stale aborted turns after 120s', t => {
  const home = fixture(t);
  const brain = path.join(home, '.gemini/antigravity/brain');
  const t0 = Date.parse('2026-12-05T00:00:00Z');

  // Conversation 1: in-flight at t0+10s, GENERIC arrives before t0+25s.
  const f1 = writeTranscript(brain, 'sess-inflight', [
    planner(1, '2026-12-05T00:00:00Z', { model: 'gemini-4-neon-high', output: 1500, toolCalls: [{ name: 'run_command' }] }),
  ], t0);
  // Conversation 2: aborted (no GENERIC ever arrives).
  writeTranscript(brain, 'sess-aborted', [
    planner(1, '2026-12-05T00:00:00Z', { model: 'gemini-4-neon-high', output: 800, toolCalls: [{ name: 'run_command' }] }),
  ], t0);

  // Tick 1 at t0 + 10s: both held in pendingAg (< 120s).
  const realF1 = fs.realpathSync(f1);
  const tick1 = reader.scan({ home, env: {}, now: t0 + 10_000 });
  assert.equal(tick1.rows.length, 0);
  assert.ok(tick1.state.files[realF1].context.pendingAg);

  // Append GENERIC to Conversation 1 at t0 + 10s (dur = 10s -> 150 tok/s).
  fs.appendFileSync(f1, JSON.stringify(generic(2, '2026-12-05T00:00:10Z')) + '\n');
  fs.utimesSync(f1, (t0 + 15_000) / 1000, (t0 + 15_000) / 1000);

  // Tick 2 at t0 + 25s: Conversation 1 timed & flushed; Conversation 2 still held (< 120s).
  const tick2 = reader.scan({ home, env: {}, now: t0 + 25_000, state: JSON.parse(JSON.stringify(tick1.state)) });
  assert.equal(tick2.rows.length, 1);
  assert.equal(tick2.rows[0].sessionKey, 'sess-inflight');
  const v1 = Object.values(tick2.state.velocity)[0];
  assert.equal(v1.timed, 1);
  assert.equal(v1.sOut, 1500);
  assert.equal(v1.sDur, 10);
  assert.equal(tick2.state.files[realF1].context.pendingAg, undefined);

  // Tick 3 at t0 + 180s (file 2 unchanged!): Conversation 2 flushed untimed so tokens are not lost.
  const tick3 = reader.scan({ home, env: {}, now: t0 + 180_000, state: JSON.parse(JSON.stringify(tick2.state)) });
  assert.equal(tick3.rows.length, 2);
  const abortedVel = Object.values(tick3.state.velocity).find(v => v.sessionKey === 'sess-aborted');
  assert.ok(abortedVel);
  assert.equal(abortedVel.replies, 1);
  assert.equal(abortedVel.output, 800);
  assert.equal(abortedVel.timed, 0);

  // velocityOnly pass flushes EOF pending immediately even when < 120s.
  const replay = reader.scan({ home, env: {}, now: t0 + 10_000, velocityOnly: true });
  const replayAborted = Object.values(replay.state.velocity).find(v => v.sessionKey === 'sess-aborted');
  assert.equal(replayAborted.replies, 1);
  assert.equal(replayAborted.timed, 0);
});

test('Antigravity parses effort suffixes while preserving full model strings', t => {
  const home = fixture(t);
  const brain = path.join(home, '.gemini/antigravity/brain');
  const cases = [
    ['gemini-4-carbon-low', 'low'],
    ['gemini-4-neon-medium', 'medium'],
    ['gemini-4-hydrogen-tiered-high', 'high'],
    ['gemini-4-neon-xhigh', 'xhigh'],
    ['claude-opus-5-5-max', 'max'],
    ['MODEL_PLACEHOLDER_M535', 'unknown'],
  ];
  writeTranscript(brain, 'sess-effort', [
    ...cases.map(([model], i) => planner(i + 1, `2026-12-05T00:01:${String(i).padStart(2, '0')}Z`, { model, output: 100 })),
    // Older ACP transcripts omit model entirely; must still count as model='unknown', effort='unknown'.
    { step_index: 99, source: 'MODEL', type: 'PLANNER_RESPONSE', status: 'DONE', created_at: '2026-12-05T00:01:30Z', input_tokens: 500, cache_read_tokens: 0, output_tokens: 250 },
  ]);

  const res = reader.scan({ home, env: {}, now: NOW });
  const got = Object.fromEntries(Object.values(res.state.velocity).map(v => [v.model, v.effort]));
  assert.deepEqual(got, { ...Object.fromEntries(cases), unknown: 'unknown' });
});

test('Antigravity streams giant GENERIC (>64KiB and >1MiB) and giant PLANNER_RESPONSE (>1MiB) lines cleanly', t => {
  const home = fixture(t);
  const brain = path.join(home, '.gemini/antigravity/brain');
  writeTranscript(brain, 'sess-giant', [
    // Giant PLANNER_RESPONSE (> 1 MiB content) with tool_calls at tail.
    planner(1, '2026-12-05T00:01:00Z', {
      model: 'gemini-4-neon-xhigh',
      output: 1600,
      content: 'x'.repeat(1_100_000),
      toolCalls: [{ name: 'run_command', args: { Cwd: '/Users/test/proj' } }],
    }),
    // Giant GENERIC (> 100 KiB content) triggers streaming Projection (> 64 KiB).
    generic(2, '2026-12-05T00:01:10Z', 'y'.repeat(120_000)),
    // Second turn timed by a > 1.1 MiB GENERIC line.
    planner(3, '2026-12-05T00:01:11Z', {
      model: 'gemini-4-neon-xhigh',
      output: 900,
      toolCalls: [{ name: 'read_file' }],
    }),
    generic(4, '2026-12-05T00:01:20Z', 'z'.repeat(1_150_000)),
  ]);

  const res = reader.scan({ home, env: {}, now: NOW });
  const vel = Object.values(res.state.velocity);
  assert.equal(vel.length, 1);
  assert.equal(vel[0].replies, 2);
  assert.equal(vel[0].timed, 2);
  assert.equal(vel[0].sOut, 2500);
  assert.equal(vel[0].sDur, 19);
});

test('antigravity transcripts capture model tokens, git repo hints, dedup on rescan, ignore scratch/, and emit Background LaunchAgent', async t => {
  const home = fixture(t);
  const repo = path.join(home, 'Projects', 'second-string');
  fs.mkdirSync(path.join(repo, '.git'), { recursive: true });
  fs.mkdirSync(path.join(home, '.gemini'), { recursive: true });
  fs.writeFileSync(path.join(home, '.gemini', 'installation_id'), 'test-install-id-123\n');

  const conv = '11111111-2222-3333-4444-555555555555';
  const brain = path.join(home, '.gemini', 'antigravity', 'brain');
  const scratch = path.join(brain, conv, 'scratch', 'node_modules');
  fs.mkdirSync(scratch, { recursive: true });
  fs.writeFileSync(path.join(scratch, 'decoy.jsonl'), '{"type":"PLANNER_RESPONSE","created_at":"2026-11-21T18:10:00Z","model":"gemini-4-neon-xhigh","input_tokens":999,"output_tokens":999}\n');

  const now = Date.parse('2026-11-21T18:30:00Z');
  const targetFile = path.join(repo, 'src', 'index.ts');
  writeTranscript(brain, conv, [
    { step_index: 0, type: 'USER_INPUT', created_at: '2026-11-21T18:10:00Z', content: 'Fix feed' },
    {
      step_index: 1, type: 'PLANNER_RESPONSE', created_at: '2026-11-21T18:10:05Z',
      model: 'gemini-4-neon-xhigh', input_tokens: 12000, cache_read_tokens: 50000, output_tokens: 800,
      tool_calls: [{ name: 'read_file', args: { Path: JSON.stringify(targetFile) } }],
    },
    {
      step_index: 2, type: 'PLANNER_RESPONSE', created_at: '2026-11-21T18:10:15Z',
      model: 'gemini-4-hydrogen-tiered-high', input_tokens: 3000, cache_read_tokens: 20000, output_tokens: 400,
    },
  ], now);

  const stateDir = path.join(home, 'state');
  const first = await reader.runPass({ home, env: {}, now, stateDir, dryRun: true });
  const agRows = Object.values(first.state.hours).filter(r => r.tool === 'antigravity');
  assert.equal(agRows.length, 2);
  const neon = agRows.find(r => r.model === 'gemini-4-neon-xhigh');
  assert.ok(neon);
  assert.equal(neon.requests, 1);
  assert.equal(neon.freshInput, 12000);
  assert.equal(neon.cacheRead, 50000);
  assert.equal(neon.cacheWrite, 0);
  assert.equal(neon.output, 800);
  assert.equal(neon.projectHint, 'second-string');
  assert.equal(neon.projectSource, 'git_repo');
  assert.match(neon.accountKey, /^sha256:[0-9a-f]{16}$/);

  const second = await reader.runPass({ home, env: {}, now: now + 60_000, stateDir, dryRun: true });
  const agRows2 = Object.values(second.state.hours).filter(r => r.tool === 'antigravity');
  assert.equal(agRows2.find(r => r.model === 'gemini-4-neon-xhigh')?.requests, 1);

  const xml = reader.launchAgent(home, '/synthetic/plimsoll-lean.mjs');
  // Background alone is refused by the login session, so the reader never came back after a restart.
  assert.ok(xml.includes('<key>LimitLoadToSessionType</key><array><string>Aqua</string><string>Background</string></array>'));
});
