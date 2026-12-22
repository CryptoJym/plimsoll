import { test } from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import * as reader from '../dist/plimsoll-lean.mjs';

const NOW = Date.parse('2026-12-22T22:30:00Z');

// The desktop app copies an SSH chat into ~/.claude/projects/ssh-<session id> on the Mac whose window opened it.
test('a copy of an SSH chat is left to the Mac that ran it', async t => {
  const home = fs.mkdtempSync(path.join(os.tmpdir(), 'lean-ssh-'));
  t.after(() => fs.rmSync(home, { recursive: true, force: true }));
  const write = (folder, session, id) => {
    const file = path.join(home, '.claude/projects', folder, `${session}.jsonl`);
    fs.mkdirSync(path.dirname(file), { recursive: true });
    fs.writeFileSync(file, JSON.stringify({ type: 'assistant', sessionId: session, requestId: 'r' + id, timestamp: '2026-12-22T21:10:00.000Z', cwd: '/Users/x/Projects',
      message: { id, role: 'assistant', model: 'claude-opus-5-5', usage: { input_tokens: 1, output_tokens: 7, cache_read_input_tokens: 0, cache_creation_input_tokens: 0 } } }) + '\n');
    fs.utimesSync(file, NOW / 1000, NOW / 1000);
  };
  write('-Users-x-Projects', 'local', 'm1');
  write('ssh-9da2c4ef-b840-4b64-ada0-da2fedccb7b6', '9da2c4ef-b840-4b64-ada0-da2fedccb7b6', 'm2');
  write('ssh-notes', 'named', 'm3');
  const keys = result => [...new Set(Object.values(result.state.hours).map(row => row.sessionKey))].sort();
  const pass = await reader.runPass({ home, env: {}, now: NOW, dryRun: true, stateDir: path.join(home, 'state') });
  assert.deepEqual(keys(pass), ['local', 'named']);
  assert.deepEqual(keys(reader.scan({ home, env: {}, now: NOW })), ['local', 'named']);
});
