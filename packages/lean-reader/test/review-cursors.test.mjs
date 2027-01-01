import { test } from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import { reader, window, fixture, write, restart, reply, total } from './review-fixture.mjs';

test('velocity replay preserves saved usage cursors and replies outside its window', t => {
  const home = fixture(t), file = write(home, '.claude/projects/synthetic/a.jsonl', [reply('first')]);
  let state = restart(home, reader.scan({ ...window, home }).state);
  fs.appendFileSync(file, [reply('second'), reply('later', '2026-10-20T01:00:02Z')].map(row => JSON.stringify(row)).join('\n') + '\n');
  write(home, '.claude/projects/synthetic/b.jsonl', [reply('new-source')]);
  const legacy = value => Object.fromEntries(Object.entries(value).filter(([key]) => !['velocity', 'velocityPending', 'velocityReplays'].includes(key)));
  const before = structuredClone(legacy(state));
  state = restart(home, reader.scan({ ...window, home, state, command: 'velocity-backfill', until: '2026-10-20T01:00:00Z', config: { sendVelocity: true, sendEvidence: true } }).state);
  assert.deepEqual(legacy(state), before, 'replay must not persist usage, session, evidence or seat mutations');
  state = reader.scan({ ...window, home, state }).state;
  assert.equal(total(state, 'requests'), 4, 'the next normal scan must still consume all new usage');
  assert.equal(total(state, 'replies', 'velocity'), 4, 'usage catch-up must not count replayed velocity twice');
  assert.equal(Object.keys(state.velocityReplays ?? {}).length, 0, 'caught-up cursors release replay markers');
});

test('a settled transcript backdated into the window is not read again; an append still is', t => {
  // Claude's transcript lease sets kept sessions' mtime to seven days ago, back
  // inside the eight-day window, long after their cursors were pruned.
  const home = fixture(t), file = write(home, '.claude/projects/synthetic/kept.jsonl', [reply('first')]), key = fs.realpathSync(file);
  const day = 86400_000, at = Date.parse('2026-10-21T00:00:00Z'), options = { home, env: {}, config: { sendVelocity: true } };
  fs.utimesSync(file, new Date('2026-10-20T00:00:05Z'), new Date('2026-10-20T00:00:05Z'));
  let { state } = reader.scan({ ...options, now: at });
  assert.equal(total(state, 'requests'), 1);
  assert.equal(state.files[key].offset, fs.statSync(file).size);
  state.pending = {};
  state = restart(home, reader.scan({ ...options, state, now: at + 10 * day }).state);
  assert.equal(state.files[key], undefined, 'the cursor left the window');
  assert.deepEqual(state.settled[key].slice(0, 3), [fs.statSync(file).dev, fs.statSync(file).ino, fs.statSync(file).size]);
  fs.utimesSync(file, new Date(at + 3 * day), new Date(at + 3 * day));
  let result = reader.scan({ ...options, state, now: at + 10 * day + 60_000 });
  assert.equal(result.stats.bytesRead, 0, 'an unchanged settled file is not read again from byte 0');
  assert.equal(result.stats.read.sources.claude_code.settled, 1);
  fs.appendFileSync(file, JSON.stringify(reply('resumed', '2026-10-30T12:00:00Z')) + '\n');
  result = reader.scan({ ...options, state: result.state, now: at + 10 * day + 120_000 });
  assert.equal(total(result.state, 'requests'), 1, 'the appended reply counts once; the old one stays outside the window');
  assert.equal(result.state.settled[key], undefined);
  assert.equal(result.state.files[key].offset, fs.statSync(file).size);
});

test('sameDevice tolerates Darwin APFS minor shifts across reboots while keeping strict non-APFS and Linux checks', () => {
  assert.equal(reader.sameDevice(16777224, 16777224, 'linux'), true);
  assert.equal(reader.sameDevice(16777224, 16777232, 'darwin'), true);
  assert.equal(reader.sameDevice(16777233, 16777232, 'darwin'), true);
  assert.equal(reader.sameDevice(16777224, 16777232, 'linux'), false);
  assert.equal(reader.sameDevice(1, 2, 'darwin'), false);
  assert.equal(reader.sameDevice(16777224, (2 << 24) | 8, 'darwin'), false);
  assert.equal(reader.sameDevice(0, 16777232, 'darwin'), false);
});

test('macOS APFS st_dev minor shift preserves active and settled cursors without full-file rescan while replacement and truncation still reset', t => {
  const home = fixture(t), file = write(home, '.claude/projects/synthetic/reboot.jsonl', [reply('first')]), key = fs.realpathSync(file);
  const stat = fs.statSync(file);
  if (process.platform !== 'darwin' || ((stat.dev >>> 24) & 0xff) !== 1) return;
  const shiftedDev = (1 << 24) | (((stat.dev & 0xffffff) ^ 0x18) || 1);
  assert.notEqual(shiftedDev, stat.dev);
  const day = 86400_000, at = Date.parse('2026-10-21T00:00:00Z'), options = { home, env: {}, config: { sendVelocity: true, sendEvidence: true } };
  fs.utimesSync(file, new Date('2026-10-20T00:00:05Z'), new Date('2026-10-20T00:00:05Z'));
  let res = reader.scan({ ...options, now: at });
  assert.equal(total(res.state, 'requests'), 1);
  assert.equal(res.state.files[key].dev, stat.dev);
  // Simulate APFS st_dev shift after reboot on active tracked cursor.
  res.state.files[key].dev = shiftedDev;
  res = reader.scan({ ...options, state: restart(home, res.state), now: at + 60_000 });
  assert.equal(res.stats.bytesRead, 0, 'shifted APFS st_dev must not reread unchanged active file from byte 0');
  assert.equal(res.state.files[key].dev, stat.dev, 'unchanged active cursor heals dev to current boot st_dev');
  // Append after reboot still reads only appended bytes and counts once.
  const appended = JSON.stringify(reply('second', '2026-10-20T00:01:05Z')) + '\n';
  fs.appendFileSync(file, appended);
  fs.utimesSync(file, new Date('2026-10-20T00:01:05Z'), new Date('2026-10-20T00:01:05Z'));
  res.state.files[key].dev = shiftedDev;
  res = reader.scan({ ...options, state: restart(home, res.state), now: at + 120_000 });
  assert.equal(res.stats.bytesRead, Buffer.byteLength(appended));
  assert.equal(total(res.state, 'requests'), 2);
  assert.equal(res.state.files[key].dev, stat.dev);
  // Settled cursor with shifted APFS st_dev stays settled and heals dev.
  res.state.pending = {};
  let settledState = restart(home, reader.scan({ ...options, state: res.state, now: at + 10 * day }).state);
  assert.equal(settledState.files[key], undefined);
  settledState.settled[key][0] = shiftedDev;
  fs.utimesSync(file, new Date(at + 3 * day), new Date(at + 3 * day));
  res = reader.scan({ ...options, state: settledState, now: at + 10 * day + 60_000 });
  assert.equal(res.stats.bytesRead, 0, 'shifted APFS st_dev must not reread settled file');
  assert.equal(res.stats.read.sources.claude_code.settled, 1);
  assert.equal(res.state.settled[key][0], stat.dev);
  // Truncation still resets even with shifted APFS st_dev.
  const activeFile = write(home, '.claude/projects/synthetic/trunc.jsonl', [reply('t1', '2026-10-20T02:00:00Z'), reply('t2', '2026-10-20T02:01:00Z')]);
  const activeKey = fs.realpathSync(activeFile);
  fs.utimesSync(activeFile, new Date('2026-10-20T02:01:00Z'), new Date('2026-10-20T02:01:00Z'));
  let truncRes = reader.scan({ ...options, now: at });
  truncRes.state.files[activeKey].dev = shiftedDev;
  fs.writeFileSync(activeFile, JSON.stringify(reply('t3', '2026-10-20T02:02:00Z')) + '\n');
  fs.utimesSync(activeFile, new Date('2026-10-20T02:02:00Z'), new Date('2026-10-20T02:02:00Z'));
  truncRes = reader.scan({ ...options, state: restart(home, truncRes.state), now: at + 60_000 });
  assert.ok(truncRes.stats.bytesRead > 0, 'truncation must still reset and read from byte 0');
  assert.equal(truncRes.state.files[activeKey].offset, fs.statSync(activeFile).size);
  // Inode replacement still resets even on same APFS major.
  const oldIno = fs.statSync(activeFile).ino;
  fs.renameSync(activeFile, activeFile + '.old');
  fs.writeFileSync(activeFile, JSON.stringify(reply('t4', '2026-10-20T02:03:00Z')) + '\n' + JSON.stringify(reply('t5', '2026-10-20T02:04:00Z')) + '\n');
  fs.utimesSync(activeFile, new Date('2026-10-20T02:04:00Z'), new Date('2026-10-20T02:04:00Z'));
  assert.notEqual(fs.statSync(activeFile).ino, oldIno);
  truncRes.state.files[activeKey].dev = shiftedDev;
  truncRes = reader.scan({ ...options, state: restart(home, truncRes.state), now: at + 120_000 });
  assert.equal(truncRes.stats.bytesRead, fs.statSync(activeFile).size, 'inode replacement must still reset and read from byte 0');
});
