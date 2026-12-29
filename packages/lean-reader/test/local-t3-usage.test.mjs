import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import http from 'node:http';
import assert from 'node:assert/strict';
import { test } from 'node:test';
import { localT3Usage, runPass, nativeAccounts } from '../dist/plimsoll-lean.mjs';

const now = Date.parse('2026-12-29T17:10:00Z');
const timestamp = '2026-12-29T17:00:00Z';
const line = (type, payload) => JSON.stringify({ type, timestamp, payload }) + '\n';
const header = line('session_meta', { id: 'synced-example', originator: 'T3 Code', creator_account_id: 'local-fixture' });
const record = (x) => line('token_usage_record', {
  thread_id: 'synced-example', session_id: 'synced-example', response_id: 'response-' + x,
  usage: { input_tokens: 111, output_tokens: 67, cached_input_tokens: 11 },
});

function fixture(t) {
  const home = fs.mkdtempSync(path.join(os.tmpdir(), 'lean-local-t3-'));
  t.after(() => fs.rmSync(home, { recursive: true, force: true }));
  const dir = path.join(home, 'out');
  fs.mkdirSync(dir);
  const root = path.join(home, '.t3/providers/synced-codex/demo/sessions');
  fs.mkdirSync(root, { recursive: true });
  const file = path.join(root, 'rollout-example.jsonl');
  const result = path.join(dir, 't3-codex-velocity.json');
  const read = () => JSON.parse(fs.readFileSync(result, 'utf8'));
  const create = (extra = '') => {
    fs.writeFileSync(file, header + record('one') + extra);
    fs.utimesSync(file, now / 1000, now / 1000);
  };
  return { home, dir, file, root, result, create, read };
}

test('empty and non-synced Codex roots do not leak into the local T3 sidecar', (t) => {
  const f = fixture(t);
  const normal = path.join(f.home, '.codex/sessions');
  fs.mkdirSync(normal, { recursive: true });
  fs.writeFileSync(path.join(normal, 'rollout-ineligible.jsonl'), header + record('other'));
  assert.deepEqual(localT3Usage(f.home, f.dir, now), { files: 0, rows: 0, hit: false });
  assert.equal(f.read().rows.length, 0);
  assert.equal(f.read().schema, 'lean.local-t3-codex/1');
});

test('synced-codex rollout populates local sidecar without leaking identifiers or touching uploader state', (t) => {
  const f = fixture(t);
  f.create(record('one'));
  assert.deepEqual(localT3Usage(f.home, f.dir, now), { files: 1, rows: 1, hit: false });
  const [row] = f.read().rows;
  assert.equal(row.sessionKey, 'synced-example');
  assert.equal(row.replies, 1);
  assert.equal(row.output, 67);
  assert.equal(row.freshInput, 100);
  assert.equal(row.cacheRead, 11);
  assert.deepEqual(fs.readdirSync(f.dir), ['t3-codex-velocity.json']);
  assert.doesNotMatch(JSON.stringify(f.read()), /local-fixture|rollout-example|response-one|originator|prompt/);
});

test('stable synced-codex files hit fingerprint cache and modified files rebuild', (t) => {
  const f = fixture(t);
  f.create();
  localT3Usage(f.home, f.dir, now);
  const first = f.read();
  assert.equal(localT3Usage(f.home, f.dir, now + 1000).hit, true);
  assert.deepEqual(f.read().rows, first.rows);
  f.create(record('two'));
  assert.equal(localT3Usage(f.home, f.dir, now + 2000).hit, false);
  assert.notEqual(f.read().fingerprint, first.fingerprint);
  assert.equal(f.read().rows[0].output, 134);
});

test('corrupt sidecar is rebuilt locally without touching existing uploader state', (t) => {
  const f = fixture(t);
  f.create();
  const upstream = path.join(f.dir, 'state.json');
  fs.writeFileSync(upstream, '{"sentinel":"unchanged"}');
  fs.writeFileSync(f.result, '{');
  assert.equal(localT3Usage(f.home, f.dir, now).hit, false);
  assert.equal(f.read().rows[0].replies, 1);
  assert.equal(fs.readFileSync(upstream, 'utf8'), '{"sentinel":"unchanged"}');
});

test('symlinked synced-codex root pointing outside parent directory is refused', (t) => {
  const f = fixture(t);
  const outside = path.join(f.home, 'outside-sessions');
  fs.mkdirSync(outside, { recursive: true });
  const escaped = path.join(outside, 'rollout-escape.jsonl');
  fs.writeFileSync(escaped, header + record('escape'));
  fs.utimesSync(escaped, now / 1000, now / 1000);
  const linkParent = path.join(f.home, '.t3/providers/synced-codex/escape');
  fs.mkdirSync(linkParent, { recursive: true });
  fs.symlinkSync(outside, path.join(linkParent, 'sessions'));
  assert.deepEqual(localT3Usage(f.home, f.dir, now), { files: 0, rows: 0, hit: false });
});

test('dry run skips T3 sidecar while live run writes sidecar, keeps uploads unchanged, and logs receipts and discoveryMs', async (t) => {
  const f = fixture(t);
  f.create();
  const dry = await runPass({
    home: f.home, stateDir: f.dir, now, env: {}, discovered: [], dryRun: true,
    config: { rootsOnly: true, roots: [], dryRun: true },
  });
  assert.equal(dry.stats.t3Local, undefined);
  assert.equal(fs.existsSync(f.result), false);

  // Add one ordinary Codex session and a mock upload server to verify uploads never see synced-codex.
  const regularDir = path.join(f.home, '.codex/sessions');
  fs.mkdirSync(regularDir, { recursive: true });
  const regFile = path.join(regularDir, 'rollout-regular.jsonl');
  fs.writeFileSync(regFile,
    line('session_meta', { id: 'regular-session', originator: 'codex', creator_account_id: 'reg-acct' }) +
    line('token_usage_record', {
      thread_id: 'regular-session', session_id: 'regular-session', response_id: 'reg-resp-1',
      usage: { input_tokens: 50, output_tokens: 20, cached_input_tokens: 0 },
    }));
  fs.utimesSync(regFile, now / 1000, now / 1000);

  const bodies = [];
  const server = http.createServer(async (req, res) => {
    const chunks = [];
    for await (const chunk of req) chunks.push(chunk);
    bodies.push(JSON.parse(Buffer.concat(chunks).toString()));
    res.setHeader('content-type', 'application/json');
    res.end(JSON.stringify({ ok: true }));
  });
  await new Promise((resolve) => server.listen(0, '127.0.0.1', resolve));
  t.after(() => new Promise((resolve) => server.close(resolve)));

  const creds = path.join(f.home, 'creds.json');
  fs.writeFileSync(creds, JSON.stringify({
    uploadUrl: `http://127.0.0.1:${server.address().port}`,
    installKey: 'k', uploadSigningSecret: 's', tenantId: '00000000-0000-4000-8000-000000000000',
  }));
  const live = await runPass({
    home: f.home, stateDir: f.dir, now, env: {},
    config: { credentialsFrom: creds, sendVelocity: true },
  });
  assert.deepEqual(live.stats.t3Local, { files: 1, rows: 1, hit: false });
  assert.equal(f.read().rows[0].sessionKey, 'synced-example');
  const uploadedText = JSON.stringify(bodies);
  assert.equal(uploadedText.includes('synced-example'), false, 'synced-codex session must not enter upload payload');
  assert.equal(uploadedText.includes('regular-session'), true, 'regular session must still upload');

  const logLines = fs.readFileSync(path.join(f.home, 'Library/Logs/plimsoll-lean/reader.log'), 'utf8').trim().split('\n').map((l) => JSON.parse(l));
  const lastLog = logLines.at(-1);
  assert.equal(typeof lastLog.discoveryMs.roots, 'number');
  assert.ok(Array.isArray(lastLog.uploads) && lastLog.uploads.length >= 1);
  assert.equal(lastLog.uploads[0].outcome, 'ack');
  assert.deepEqual(lastLog.t3Local, { files: 1, rows: 1, hit: false });
});

test('combined allowance snapshot marks stale active Claude reading DEGRADED while leaving paused Claude and fresh Codex intact', (t) => {
  const home = fs.mkdtempSync(path.join(os.tmpdir(), 'lean-claude-stale-'));
  t.after(() => fs.rmSync(home, { recursive: true, force: true }));
  const seatDir = path.join(home, '.claude-seats/s1');
  fs.mkdirSync(seatDir, { recursive: true });
  fs.writeFileSync(path.join(seatDir, '.claude.json'), JSON.stringify({
    oauthAccount: { accountUuid: 'u-active', emailAddress: 'active@example.test' },
  }));
  const seat2Dir = path.join(home, '.claude-seats/s2');
  fs.mkdirSync(seat2Dir, { recursive: true });
  fs.writeFileSync(path.join(seat2Dir, '.claude.json'), JSON.stringify({
    oauthAccount: { accountUuid: 'u-paused', emailAddress: 'paused@example.test' },
  }));
  const nativeFile = path.join(home, 'native.json');
  const fileTime = '2026-12-29T17:10:00.000Z';
  const staleClaudeTime = '2026-12-29T16:40:00.000Z';
  fs.writeFileSync(nativeFile, JSON.stringify({
    schemaVersion: 1,
    generatedAt: fileTime,
    accounts: [
      {
        provider: 'claude', state: 'OK',
        identity: { email: 'active@example.test', authenticated: true, observedAt: staleClaudeTime },
        source: { maxAgeSeconds: 900, diagnostics: { authState: 'logged_in', authLoggedIn: true } },
        quotaBuckets: [],
      },
      {
        provider: 'claude', state: 'PAUSED',
        identity: { email: 'paused@example.test', authenticated: false, observedAt: staleClaudeTime },
        source: { maxAgeSeconds: 900, diagnostics: { authState: 'paused', authLoggedIn: false } },
        quotaBuckets: [],
      },
      {
        provider: 'codex', state: 'OK',
        identity: { providerAccountId: 'codex-1', authenticated: true },
        source: { diagnostics: { authState: 'logged_in', authLoggedIn: true } },
        quotaBuckets: [],
      },
    ],
  }));
  const accounts = nativeAccounts(nativeFile, home, {}, Date.parse(fileTime));
  assert.equal(accounts.length, 3);
  const [activeClaude, pausedClaude, codex] = accounts;
  assert.equal(activeClaude.state, 'DEGRADED');
  assert.equal(activeClaude.status.accountState, 'DEGRADED');
  assert.equal(activeClaude.status.authState, 'measurement_stale');
  assert.equal(activeClaude.status.signedIn, null);
  assert.equal(activeClaude.status.observedAt, '2026-12-29T16:55:00.000Z');
  assert.equal(pausedClaude.state, 'PAUSED');
  assert.equal(pausedClaude.status.observedAt, staleClaudeTime);
  assert.equal(codex.state, 'OK');
  assert.equal(codex.status.observedAt, fileTime);
});
