import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import crypto from 'node:crypto';
import { scan, emptyState, roots, files } from './reader.js';
import { previousSessions, sendPending } from './transport.js';
import { peakMemory, HOUR, WINDOW, MAX_STATE, HEAP_MB, type State, type Config, type Options, type Source, type SourceFile, type UploadReceipt } from './types.js';
import { saveJson } from './state-json.js';
import { discover } from './discovery.js';
import { allowancePass } from './allowance.js';
import { sdkJournal } from './sdk-reader.js';
import { attachSdkStore, hideSdkMetadata, sdkStore, storedCheckpoint, sdkRows } from './sdk-store.js';
import { stateBytes } from './state-json.js';
import { SdkWalk } from './sdk-walk.js';

const execFileSync: typeof import('node:child_process').execFileSync = (...args: any[]): any => {
  return (process.getBuiltinModule('node:child_process') as any).execFileSync(...args);
};
export const stateDirectory = (home: string) => path.join(home, 'Library/Application Support/Plimsoll Lean');
export function readState(file: string): State {
  try {
    let state = storedCheckpoint(file);
    if (!state) {
      if (fs.statSync(file).size > MAX_STATE) throw new Error('state_capacity');
      state = JSON.parse(fs.readFileSync(file, 'utf8'));
      if (state!.version === 4) throw new Error('invalid_state');
    }
    if (![1, 2, 3, 4].includes(state!.version) || !state!.files || !state!.hours || !state!.seen || !state!.pending || !state!.sessions || !state!.seats) throw new Error('invalid_state');
    if (state!.version === 4) attachSdkStore(state!, file);
    state!.velocity ??= {}; state!.velocityPending ??= {};
    // Pre-upgrade states lack per-row observation timestamps; stamp legacy
    // pending rows at epoch 0 (1970-01-01T00:00:00.000Z) so upgrade retries
    // always order before any post-upgrade confirmation regardless of clock skew,
    // while new post-upgrade scans advance normally from `now`.
    if (state!.lastObservedMs === undefined) {
      let backfilled = false;
      for (const key of Object.keys(state!.pending)) {
        if (state!.pendingAt?.[key] === undefined) { (state!.pendingAt ??= {})[key] = 0; backfilled = true; }
      }
      for (const key of Object.keys(state!.velocityPending)) {
        if (state!.velocityPendingAt?.[key] === undefined) { (state!.velocityPendingAt ??= {})[key] = 0; backfilled = true; }
      }
      if (backfilled) state!.lastObservedMs = 0;
    }
    // Pre-R28 persisted checkpoints recorded explicit token_usage_record hours
    // in file.fallback / file.reconciledFallback after context.records became
    // true. Strip that explicit-record pollution on load so partial backfills
    // never erase out-of-window explicit hours.
    for (const tracked of Object.values(state!.files)) {
      if (tracked?.context?.records) {
        const ownSession = tracked.context.session;
        const matchesOwn = (sk: string | undefined) => !ownSession || !sk || sk === ownSession;
        if (tracked.fallback) {
          for (const k of Object.keys(tracked.fallback)) {
            if (matchesOwn(state!.hours[k]?.sessionKey)) delete tracked.fallback[k];
          }
        }
        if (tracked.reconciledFallback) {
          for (const [fk, rec] of Object.entries(tracked.reconciledFallback)) {
            if (matchesOwn(state!.reconciledHours?.[fk]?.row.sessionKey ?? state!.hours[rec.toKey]?.sessionKey)) delete tracked.reconciledFallback[fk];
          }
          if (!Object.keys(tracked.reconciledFallback).length) delete tracked.reconciledFallback;
        }
        if (tracked.velocityFallback) {
          for (const [k, fb] of Object.entries(tracked.velocityFallback)) {
            if (matchesOwn(fb.sessionKey)) delete tracked.velocityFallback[k];
          }
          if (!Object.keys(tracked.velocityFallback).length) { delete tracked.velocityFallback; delete tracked.fallbackLastReplyAt; }
        }
        if (tracked.reconciledVelocityFallback) {
          for (const [fk, rec] of Object.entries(tracked.reconciledVelocityFallback)) {
            if (matchesOwn(rec.counts.sessionKey)) delete tracked.reconciledVelocityFallback[fk];
          }
          if (!Object.keys(tracked.reconciledVelocityFallback).length) delete tracked.reconciledVelocityFallback;
        }
      }
    }
    return state!;
  } catch (e) { if ((e as NodeJS.ErrnoException).code === 'ENOENT') return emptyState(); throw new Error('invalid_state'); }
}
export function saveState(file: string, state: State): number {
  const store = sdkStore(state) ?? (state.sdk ? attachSdkStore(state, file) : undefined);
  if (store) {
    hideSdkMetadata(state); state.version = 4;
    stateBytes(state, MAX_STATE); // refuse BEFORE committing either part
    store.checkpoint(state);
  }
  return saveJson(file, state, MAX_STATE);
}
/** Guarded rollback export. The caller owns reader.lock and swaps the bundle
 * only after this fits the old cap. The sidecar is retained, never deleted. */
export function exportLegacyState(file: string): void {
  const state = readState(file), store = sdkStore(state);
  try {
    const legacy = { ...state, version: 3, sdk: {}, sdkFiles: state.sdkFiles, sdkRoots: state.sdkRoots, seenPacked: state.seenPacked } as State;
    for (const [day, id, row] of sdkRows(state)) (legacy.sdk![day] ??= {})[id] = row;
    saveJson(file, legacy, MAX_STATE);
  } finally { store?.close(); }
}
export function acquireLock(file: string): () => void {
  fs.mkdirSync(path.dirname(file), { recursive: true, mode: 0o700 });
  const token = crypto.randomBytes(16).toString('hex');
  const name = `${process.pid}-${token}.json`;
  const staging = fs.mkdtempSync(`${file}.${process.pid}-`);
  fs.chmodSync(staging, 0o700);
  fs.writeFileSync(path.join(staging, name), JSON.stringify({ pid: process.pid, token }), { flag: 'wx', mode: 0o600 });
  const dead = (pid: unknown) => {
    if (!Number.isSafeInteger(pid) || Number(pid) <= 0) return false;
    try { process.kill(Number(pid), 0); return false; } catch (e) { return (e as NodeJS.ErrnoException).code === 'ESRCH'; }
  };
  let published = false;
  try {
    for (let attempt = 0; attempt < 4; attempt++) {
      try {
        // Publish the directory with its owner ALREADY inside it. rename can
        // replace an empty abandoned directory, never a live nonempty lock.
        fs.renameSync(staging, file); published = true;
        return () => {
          try { fs.unlinkSync(path.join(file, name)); fs.rmdirSync(file); } catch { /* A successor owns the directory. */ }
        };
      } catch (error) {
        if (!['EEXIST', 'ENOTEMPTY', 'ENOTDIR', 'EISDIR'].includes((error as NodeJS.ErrnoException).code ?? '')) throw error;
      }
      try {
        const stat = fs.lstatSync(file);
        if (stat.isFile()) {
          if (!dead(JSON.parse(fs.readFileSync(file, 'utf8')).pid)) throw new Error('locked');
          fs.unlinkSync(file); continue;
        }
        if (!stat.isDirectory() || stat.isSymbolicLink()) throw new Error('locked');
        const owners = fs.readdirSync(file);
        for (const owner of owners) {
          if (!/^\d+-[a-f0-9]{32}\.json$/.test(owner) || !dead(JSON.parse(fs.readFileSync(path.join(file, owner), 'utf8')).pid)) throw new Error('locked');
        }
        // Delete only the exact dead tokens inspected above. An atomic rmdir
        // refuses a directory containing a concurrently published successor.
        for (const owner of owners) try { fs.unlinkSync(path.join(file, owner)); } catch (e) { if ((e as NodeJS.ErrnoException).code !== 'ENOENT') throw e; }
        fs.rmdirSync(file);
      } catch (e) {
        if (['ENOENT', 'ENOTEMPTY', 'EEXIST'].includes((e as NodeJS.ErrnoException).code ?? '')) continue;
        throw e;
      }
    }
    throw new Error('locked');
  } finally {
    if (!published) { try { fs.unlinkSync(path.join(staging, name)); fs.rmdirSync(staging); } catch { /* Preserve the lock error. */ } }
  }
}

function log(home: string, row: unknown) {
  const file = path.join(home, 'Library/Logs/plimsoll-lean/reader.log'), line = JSON.stringify(row) + '\n';
  fs.mkdirSync(path.dirname(file), { recursive: true, mode: 0o700 });
  try { if (fs.statSync(file).size + Buffer.byteLength(line) > 5_000_000) fs.renameSync(file, file + '.1'); } catch (e) { if ((e as NodeJS.ErrnoException).code !== 'ENOENT') throw e; }
  fs.appendFileSync(file, line, { mode: 0o600 });
}
// records-5. The existing collector reads these local sources for Velocity only.
// No new roots, seats, sessions, evidence or usage enter uploader state.
export function localT3Usage(home: string, dir: string, now: number): { files: number; rows: number; hit: boolean } {
  const file = path.join(dir, 't3-codex-velocity.json');
  const schema = 'lean.local-t3-codex/1';
  const config: Config = {
    rootsOnly: true,
    roots: [{ tool: 'codex', path: '~/.t3/providers/synced-codex/*/sessions' }],
    sendSessionTitles: false,
    sendFolderLabels: false,
    sendEvidence: false,
    dryRun: true,
  };
  const cutoff = Math.floor((now - WINDOW) / HOUR) * HOUR;
  const visited = new Set<string>(), inputs: Source[] = [], marks: [string, number, number, number, number][] = [];
  let resolvedHome = home;
  try { resolvedHome = fs.realpathSync(home); } catch { /* Missing home falls back to literal path. */ }
  const parent = path.join(resolvedHome, '.t3/providers/synced-codex') + path.sep;
  for (const root of roots(home, {}, config)) {
    if (!root.path.startsWith(parent)) continue;
    const entries: SourceFile[] = [];
    for (const entry of files(root.path, visited, cutoff, 'codex', home)) {
      const stat = entry.stat ?? fs.statSync(entry.file);
      if (stat.mtimeMs < cutoff || !entry.file.startsWith(parent)) continue;
      marks.push([entry.file, stat.dev, stat.ino, stat.size, stat.mtimeMs]);
      entries.push({ file: entry.file, stat });
    }
    if (entries.length) inputs.push({ ...root, files: entries });
  }
  const fingerprint = crypto.createHash('sha256').update(JSON.stringify([cutoff, marks])).digest('hex');
  let prior: { schema?: unknown; fingerprint?: unknown; rows?: unknown } | undefined;
  try {
    if (fs.statSync(file).size <= MAX_STATE) prior = JSON.parse(fs.readFileSync(file, 'utf8'));
  } catch { /* Missing or corrupt sidecar is rebuilt locally. */ }
  const hit = prior?.schema === schema && prior.fingerprint === fingerprint && Array.isArray(prior.rows);
  let rows: Record<string, unknown>[];
  if (hit) {
    rows = prior!.rows as Record<string, unknown>[];
  } else {
    const result = scan({ home, env: {}, now, config, discovered: inputs });
    if (result.stats.errors) throw new Error('source_unreadable');
    const velocityFields = [
      'hour', 'tool', 'accountKey', 'model', 'sessionKey', 'tier', 'effort',
      'replies', 'freshInput', 'cacheRead', 'cacheWrite', 'output', 'reasoning', 'timed',
      'sOut', 'sDur', 'sOutDur', 'sOut2', 'sDur2', 'hist', 'turns', 'turnMs', 'ttftMs', 'ttftN',
    ] as const;
    rows = Object.values(result.state.velocity)
      .filter(r => r.tool === 'codex' && r.sessionKey)
      .map(r => Object.fromEntries(velocityFields.filter(k => k in r).map(k => [k, r[k]])));
  }
  saveJson(file, { schema, fingerprint, checkedAt: now, rows }, MAX_STATE);
  return { files: marks.length, rows: rows.length, hit };
}

export async function runPass(options: Options = {}) {
  const started = performance.now(), home = options.home ?? os.homedir(), now = options.now ?? Date.now(), config = options.config ?? {};
  const dir = options.stateDir ?? stateDirectory(home), file = path.join(dir, 'state.json');
  const release = acquireLock(path.join(dir, 'reader.lock'));
  // Phase times for the log line: a slow pass says where its time went.
  const timing: Record<string, number> = {};
  const uploads: UploadReceipt[] = [];
  const discoveryMs: Record<string, number> = {};
  let last = performance.now();
  const mark = (phase: string) => { const at = performance.now(); timing[phase] = Math.round(at - last); last = at; };
  let journal: ReturnType<typeof sdkJournal> | undefined;
  let store: ReturnType<typeof sdkStore>;
  try {
    // Allowance goes first and on its own: one small file, its own uploads and
    // its own outbox, so a slow or failing usage pass never holds it up.
    if (!options.velocityOnly && (options.command ?? 'run') === 'run') {
      await allowancePass({ home, env: options.env ?? process.env, config, stateDir: dir, now, dryRun: (options.dryRun ?? config.dryRun) === true }).catch(() => 0);
    }
    mark('allowanceMs');
    const state = options.state ?? readState(file);
    mark('loadMs');
    // Velocity replay has its own bounded traversal in scan(): it admits
    // immutable archived Codex .jsonl.zst sources. The ordinary async
    // discovery pass intentionally filters those files for the five-second
    // incremental run, so do not replace the replay traversal with it.
    const velocityOnly = options.velocityOnly === true || options.command === 'velocity-backfill';
    // A retry, backfill, explicit state or dry run cannot assume delivery. Capture
    // the prior state before scan mutates it, without opening upload credentials.
    const previous = !velocityOnly && !options.state && !options.backfill &&
      (options.command ?? 'run') === 'run' && !(options.dryRun ?? config.dryRun) ? previousSessions(state) : undefined;
    const discovered = options.discovered ?? (velocityOnly ? undefined : await discover({ ...options, home, now, config }, (phase, elapsed) => {
      discoveryMs[phase] = (discoveryMs[phase] ?? 0) + elapsed;
    }));
    mark('discoverMs');
    if (state.sdk || discovered?.some(root => root.aggregate)) attachSdkStore(state, file);
    store = sdkStore(state);
    if (!velocityOnly && (discovered?.some(root => root.aggregate) || fs.existsSync(path.join(dir, 'sdk-journal.jsonl')))) journal = sdkJournal(state, dir);
    const walk = velocityOnly ? undefined : options.sdkWalk ?? new SdkWalk(path.join(dir, 'sdk-dirs.json'), now);
    const result = scan({ ...options, home, now, config, state, discovered, sdkJournal: journal?.append, sdkReset: journal ? () => { saveState(file, state); journal!.clear(); } : undefined, backfill: options.command === 'backfill' || options.backfill, sdkWalk: walk });
    mark('scanMs');
    if (walk instanceof SdkWalk) walk.save();
    // Persist the outbox before attempting any network operation. Replaying an
    // accepted batch after a crash is safe because cloud rows replace totals.
    result.stats.stateBytes = saveState(file, result.state);
    journal?.clear();
    mark('saveMs');
    if (!(options.dryRun ?? config.dryRun)) result.stats.sent = await sendPending(result.state, config, { home, now, previous, receipts: uploads, velocityOnly: options.velocityOnly === true || options.command === 'velocity-backfill' });
    mark('sendMs');
    if (!velocityOnly && (options.command ?? 'run') === 'run' && !(options.dryRun ?? config.dryRun)) {
      try {
        result.stats.t3Local = localT3Usage(home, dir, now);
      } catch {
        result.stats.t3Local = { error: 'source_unreadable' };
      }
    }
    if (result.state.lastError) result.stats.errors++;
    result.stats.timing = timing;
    result.stats.milliseconds = performance.now() - started; result.stats.peakMemoryBytes = peakMemory();
    result.state.footprint = { milliseconds: result.stats.milliseconds, peakMemoryBytes: result.stats.peakMemoryBytes, stateBytes: result.stats.stateBytes };
    result.stats.stateBytes = saveState(file, result.state);
    log(home, { at: new Date(now).toISOString(), ...result.stats, discoveryMs, uploads, error: result.state.lastError });
    return result;
  } catch (error) {
    const reason = error instanceof Error && ['state_capacity', 'invalid_state', 'invalid_window', 'source_unreadable'].includes(error.message) ? error.message : 'reader_error';
    try { log(home, { at: new Date(now).toISOString(), files: 0, bytesRead: 0, rows: 0, sent: 0, errors: 1, milliseconds: performance.now() - started, peakMemoryBytes: peakMemory(), timing, discoveryMs, uploads, error: reason }); } catch { /* Preserve the original failure. */ }
    throw new Error(reason);
  } finally { journal?.close(); store?.close(); release(); }
}

const xmlEscape = (s: string) => s.replaceAll('&', '&amp;').replaceAll('<', '&lt;').replaceAll('>', '&gt;').replaceAll('"', '&quot;').replaceAll("'", '&apos;');
const xmlUnescape = (s: string) => s.replaceAll('&lt;', '<').replaceAll('&gt;', '>').replaceAll('&quot;', '"').replaceAll('&apos;', "'").replaceAll('&amp;', '&');
export function launchAgent(home: string, script: string): string {
  let node = process.execPath;
  const dir = path.join(home, 'Library/LaunchAgents');
  let candidates: string[] = [];
  try { candidates = fs.readdirSync(dir).filter(n => /plimsoll.*\.plist$/.test(n) && n !== 'com.plimsoll.lean-reader.plist').sort(); candidates.sort((a, b) => Number(b === 'com.plimsoll.collector.plist') - Number(a === 'com.plimsoll.collector.plist')); } catch { /* No collector agent. */ }
  for (const name of candidates) {
    try {
      let plist = fs.readFileSync(path.join(dir, name), 'utf8');
      if (!plist.startsWith('<?xml') && process.platform === 'darwin') plist = execFileSync('/usr/bin/plutil', ['-convert', 'xml1', '-o', '-', path.join(dir, name)], { encoding: 'utf8' });
      const args = plist.match(/<key>ProgramArguments<\/key>\s*<array>([\s\S]*?)<\/array>/)?.[1];
      const executable = args?.match(/<string>([\s\S]*?)<\/string>/)?.[1];
      if (!executable || !/(?:^|\/)node(?:-\d+)?$/.test(xmlUnescape(executable))) continue;
      // Take only a Node that starts: a package-manager upgrade can leave the
      // collector's Node unable to load its libraries (plimsoll N212).
      execFileSync(xmlUnescape(executable), ['--version'], { stdio: 'ignore', timeout: 10_000 });
      node = xmlUnescape(executable); break;
    } catch { /* Another optional agent, or a Node that no longer starts. */ }
  }
  const env = ['CLAUDE_CONFIG_DIR', 'CODEX_HOME', 'GROK_HOME', 'ANTIGRAVITY_BRAIN_DIR'].filter(k => process.env[k]).map(k => `<key>${k}</key><string>${xmlEscape(process.env[k]!)}</string>`).join('');
  return `<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0"><dict>
<key>Label</key><string>com.plimsoll.lean-reader</string>
<key>ProgramArguments</key><array><string>${xmlEscape(node)}</string><string>${xmlEscape(script)}</string><string>run</string></array>
<key>StartInterval</key><integer>300</integer><key>RunAtLoad</key><true/>
<key>LimitLoadToSessionType</key><array><string>Aqua</string><string>Background</string></array>
<key>ProcessType</key><string>Standard</string><key>LowPriorityIO</key><false/><key>Nice</key><integer>10</integer>
<key>EnvironmentVariables</key><dict>${env}<key>NODE_OPTIONS</key><string>--jitless --max-old-space-size=${HEAP_MB} --max-semi-space-size=1</string></dict>
</dict></plist>\n`;
}
export function install(home: string, script: string, remove = false) {
  if (process.platform !== 'darwin') throw new Error('macos_required');
  const file = path.join(home, 'Library/LaunchAgents/com.plimsoll.lean-reader.plist'), domain = `gui/${process.getuid!()}`;
  if (fs.existsSync(file)) {
    try { execFileSync('/bin/launchctl', ['bootout', domain, file], { stdio: 'ignore' }); } catch { /* Already unloaded. */ }
  }
  if (remove) { try { fs.unlinkSync(file); } catch (e) { if ((e as NodeJS.ErrnoException).code !== 'ENOENT') throw e; } return; }
  fs.mkdirSync(path.dirname(file), { recursive: true });
  fs.writeFileSync(file, launchAgent(home, script), { mode: 0o600 });
  execFileSync('/bin/launchctl', ['bootstrap', domain, file], { stdio: 'ignore' });
}
export function loadConfig(file: string): Config {
  let input: Record<string, any>;
  try { if (fs.statSync(file).size > 1024 * 1024) throw new Error(); input = JSON.parse(fs.readFileSync(file, 'utf8')); } catch (e) { if ((e as NodeJS.ErrnoException).code === 'ENOENT') return { sendVelocity: true }; throw new Error('invalid_config'); }
  const config: Config = {};
  for (const key of ['allowanceFile', 'credentialsFrom', 'endpoint'] as const) if (typeof input[key] === 'string') config[key] = input[key];
  for (const key of ['rootsOnly', 'sendSessionTitles', 'sendFolderLabels', 'sendEvidence', 'sendVelocity', 'dryRun'] as const) if (typeof input[key] === 'boolean') config[key] = input[key];
  if (typeof input.velocityAccountMapFile === 'string' && input.velocityAccountMapFile.length <= 4096) config.velocityAccountMapFile = input.velocityAccountMapFile;
  // Velocity is additive and enabled for every installed reader. An explicit
  // false remains useful for a rollback or a local compatibility run.
  config.sendVelocity ??= true;
  if (Array.isArray(input.roots)) config.roots = input.roots.filter((r: any) => typeof r === 'string' || (r && typeof r.path === 'string' && ['codex', 'claude_code', 'grok', 'antigravity'].includes(r.tool))).slice(0, 256).map((r: any) => typeof r === 'string' ? r : { tool: r.tool, path: r.path });
  return config;
}
