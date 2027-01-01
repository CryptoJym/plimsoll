import { codexHeader } from './codex-header.js';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import crypto from 'node:crypto';
import { spawnSync } from 'node:child_process';
import { readJsonFields, readLines } from './lines.js';
import { Evidence, genericFolder, launchProject, protectedPath, resolvedPath, topRepositories } from './evidence.js';
import { stateBytes } from './state-json.js';
import { sdkRows, sdkPut, sdkStore, pruneSdk, hideSdkMetadata } from './sdk-store.js';
import { narrowPacked, Seen } from './seen.js';
import { grokFields, grokFile, grokSummary, grokTurn, grokUser } from './grok.js';
import { accountKey, Accounts, profileAccount } from './accounts.js';
import { globRoots } from './glob.js';
import { addSdk, sdkHours, sdkLaunches, refreshSdk } from './sdk.js';
import { SdkCapture, activity } from './sdk-reader.js';
import { claudeUsage } from './claude-usage.js';
import { ReadLedger } from './ledger.js';
import { actionCounts, counts, fields, HOUR, WINDOW, SETTLED, MAX_STATE, integer, string, peakMemory, sameDevice, type ActionKind, type Actions, type Config, type Context, type FileState, type Hour, type Options, type State, type Tool, type Counts, type Stats, type Source, type Velocity, type ReadSummary } from './types.js';

const digest = (x: string) => crypto.createHash('sha256').update(x).digest('hex').slice(0, 24);
// Exact port of shared/src/policy.ts providerAccountKey / hashProtectedValue.
// Do not switch to raw-id hashing: that would break existing cloud seat labels.
export { accountKey } from './accounts.js';
export const emptyState = (): State => ({ version: 1, files: {}, hours: {}, velocity: {}, velocityPending: {}, seen: {}, sessions: {}, seats: {}, pending: {}, metadataPending: false, lastSend: null, lastError: null, failures: 0, nextSend: 0, footprint: null });
const context = (account = 'unknown'): Context => ({ model: 'unknown', cwd: '', session: '', account, title: null, records: false, tier: 'standard', effort: 'unknown' });
const velocityCounts = (): Omit<Velocity, 'hour' | 'tool' | 'accountKey' | 'model' | 'sessionKey' | 'tier' | 'effort'> => ({ replies: 0, freshInput: 0, cacheRead: 0, cacheWrite: 0, output: 0, reasoning: 0, timed: 0, sOut: 0, sDur: 0, sOutDur: 0, sOut2: 0, sDur2: 0, hist: Array(16).fill(0), turns: 0, turnMs: 0, ttftMs: 0, ttftN: 0 });
const velocityFields = ['replies', 'freshInput', 'cacheRead', 'cacheWrite', 'output', 'reasoning', 'timed', 'sOut', 'sDur', 'sOutDur', 'sOut2', 'sDur2', 'turns', 'turnMs', 'ttftMs', 'ttftN'] as const;
const lower = (value: unknown, fallback = 'unknown') => typeof value === 'string' && value.trim() ? value.trim().toLowerCase().slice(0, 40) : fallback;
const agEffort = (model: string): string => /-(low|medium|high|xhigh|max)$/i.exec(model)?.[1].toLowerCase() ?? 'unknown';
const codexTier = (value: unknown) => value === undefined || value === null ? 'standard' : lower(value);
const histBucket = (rate: number) => {
  const bounds = [5, 10, 15, 20, 30, 40, 50, 60, 80, 100, 130, 170, 220, 300, 400];
  for (let i = 0; i < bounds.length; i++) if (rate < bounds[i]) return i;
  return 15;
};
const actionKind = (name: unknown): ActionKind => {
  const n = typeof name === 'string' ? name.toLowerCase() : '';
  if (/apply_patch|^(edit|write|notebookedit)$|\.apply_patch$/.test(n)) return 'edit';
  if (/^(bash|shell|exec_command|functions\.exec|local_shell)|\.exec$/.test(n)) return 'shell';
  if (/^(read|cat|sed|head|tail)$|\.read$/.test(n)) return 'read';
  if (/^(glob|grep|rg|search)$|\.search$/.test(n)) return 'search';
  if (/websearch|webfetch|search_query|open_url/.test(n)) return 'web';
  if (/browser|chrome|playwright/.test(n)) return 'browser';
  if (/spawn_agent|task|agent/.test(n)) return 'agent';
  if (n.startsWith('mcp__') || n.startsWith('mcp.')) return 'mcp';
  return 'other';
};
export const expand = (p: string, home: string) => p === '~' ? home : p.startsWith('~/') ? path.join(home, p.slice(2)) : path.resolve(p);
function velocityAccountMap(home: string, config: Config): Map<string, string> | null {
  if (!config.velocityAccountMapFile) return null;
  try {
    const file = expand(config.velocityAccountMapFile, home), stat = fs.statSync(file);
    if (stat.size > 16 * 1024 * 1024) throw new Error('velocity_account_map_capacity');
    const value = JSON.parse(fs.readFileSync(file, 'utf8'));
    if (!value || typeof value !== 'object' || Array.isArray(value)) throw new Error('velocity_account_map_invalid');
    const result = new Map<string, string>();
    for (const [key, account] of Object.entries(value)) {
      if (result.size >= 200_000) break;
      if (typeof account === 'string' && account.length <= 128) result.set(key, account);
    }
    return result;
  } catch (error) {
    if (error instanceof Error && (error.message === 'velocity_account_map_capacity' || error.message === 'velocity_account_map_invalid')) throw error;
    throw new Error('velocity_account_map_invalid');
  }
}
export function directories(parent: string, prefix = ''): string[] {
  try { return fs.readdirSync(parent).sort().filter(n => n.startsWith(prefix)).filter(n => { try { return fs.statSync(path.join(parent, n)).isDirectory(); } catch { return false; } }); } catch { return []; }
}
export function roots(home: string, env: Record<string, string | undefined>, config: Config): Source[] {
  const result: Source[] = config.rootsOnly ? [] : [
    { tool: 'claude_code', path: path.join(home, '.claude/projects') },
    ...['.claude-seats', '.claude-accounts'].flatMap(parent => directories(path.join(home, parent)).map(n => ({ tool: 'claude_code' as const, path: path.join(home, parent, n, 'projects') }))),
    ...(env.CLAUDE_CONFIG_DIR ? [{ tool: 'claude_code' as const, path: path.join(env.CLAUDE_CONFIG_DIR, 'projects') }] : []),
    { tool: 'codex', path: path.join(home, '.codex/sessions') },
    ...['.codex-profiles', '.codex-accounts', '.codex-lanepool'].flatMap(parent => directories(path.join(home, parent)).map(n => ({ tool: 'codex' as const, path: path.join(home, parent, n, 'sessions') }))),
    ...(env.CODEX_HOME ? [{ tool: 'codex' as const, path: path.join(env.CODEX_HOME, 'sessions') }] : []),
    { tool: 'grok', path: path.join(home, '.grok/sessions') },
    ...directories(home, '.grok-').map(n => ({ tool: 'grok' as const, path: path.join(home, n, 'sessions') })),
    ...(env.GROK_HOME ? [{ tool: 'grok' as const, path: path.join(env.GROK_HOME, 'sessions') }] : []),
    { tool: 'antigravity', path: path.join(home, '.gemini/antigravity/brain') },
    { tool: 'antigravity', path: path.join(home, '.gemini/antigravity-cli/brain') },
    ...directories(path.join(home, '.t3/userdata/providers/antigravity'))
      .filter(n => /^[0-9a-f]{64}$/i.test(n))
      .map(n => ({ tool: 'antigravity' as const, path: path.join(home, '.t3/userdata/providers/antigravity', n, 'antigravity-acp/brain') })),
    ...(env.ANTIGRAVITY_BRAIN_DIR ? [{ tool: 'antigravity' as const, path: env.ANTIGRAVITY_BRAIN_DIR }] : []),
  ];
  for (const root of config.roots ?? []) {
    if (typeof root === 'string') result.push({ path: expand(root, home), tool: /antigravity/.test(root) ? 'antigravity' : /grok/.test(root) ? 'grok' : /codex|sessions/.test(root) ? 'codex' : 'claude_code' });
    else if (root && ['codex', 'claude_code', 'grok', 'antigravity'].includes(root.tool) && typeof root.path === 'string') result.push({ tool: root.tool, path: expand(root.path, home) });
  }
  const seen = new Set<string>();
  return result.flatMap(root => root.path.includes('*') ? globRoots(root.path, home).map(p => ({ tool: root.tool, path: p, aggregate: root.tool === 'claude_code' })) : [root])
    .filter(root => { if (root.tool === 'grok' && protectedPath(root.path, home)) return false; try { root.path = fs.realpathSync(root.path); } catch { return false; } const key = root.tool + ':' + root.path; if (seen.has(key)) return false; seen.add(key); return true; });
}
function archivedRollout(name: string, since: number): boolean {
  const match = /^rollout-(\d{4}-\d{2}-\d{2})T/.exec(name);
  return Boolean(match && Date.parse(`${match[1]}T00:00:00Z`) >= since - 24 * HOUR);
}
/** The desktop app keeps a copy of every SSH chat in ~/.claude/projects/ssh-<session id>. The Mac that ran the chat
 * reads and sends the original, and Spend adds machines together, so a copy sent from here would count twice. */
export const remoteCopy = (tool: Tool, name: string): boolean =>
  tool === 'claude_code' && /^ssh-[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}$/.test(name);

export function* files(root: string, visited: Set<string>, since: number, tool: Tool, home: string, includeArchived = false, resolved = resolvedPath(root)): Generator<{ file: string; stat: fs.Stats }> {
  // Any configured source can be symlinked into a macOS protected folder.
  // stat() is safe there, but opening a directory or file can block forever
  // while the OS waits for user/iCloud permission. Keep the whole traversal
  // out of those locations, including velocity-only archived roots.
  if (protectedPath(root, home, resolved)) return;
  if (tool === 'antigravity') {
    let names: string[];
    try {
      const stat = fs.statSync(root), key = `${stat.dev}:${stat.ino}`;
      if (visited.has(key)) return;
      visited.add(key);
      names = fs.readdirSync(root).filter(n => !n.startsWith('.')).sort();
    } catch (e) { if ((e as NodeJS.ErrnoException).code === 'ENOENT') return; throw new Error('source_unreadable'); }
    for (const name of names) {
      const candidate = path.join(root, name, '.system_generated', 'logs', 'transcript.jsonl');
      try {
        const s = fs.statSync(candidate);
        if (s.isFile() && s.mtimeMs >= since) yield { file: candidate, stat: s };
      } catch { /* Missing conversation transcript is skipped. */ }
    }
    return;
  }
  const entries: { name: string; directory?: string; resolved?: boolean; file?: string; stat?: fs.Stats }[] = [];
  try {
    const stat = fs.statSync(root), key = `${stat.dev}:${stat.ino}`;
    if (visited.has(key)) return;
    visited.add(key);
    // Some profiles keep years of rollouts in one directory. Filter while
    // streaming, then sort only eligible files and directories, preserving the
    // original traversal order without retaining all historical Dirents.
    const directory = fs.opendirSync(root);
    try {
      let entry;
      while ((entry = directory.readSync())) {
        const file = path.join(root, entry.name);
        if (tool === 'grok' && (!entry.isDirectory() && !entry.isSymbolicLink() && entry.name !== 'updates.jsonl')) continue;
        if (protectedPath(file, home, resolved && !entry.isSymbolicLink())) continue;
        if (entry.isDirectory()) { if (!remoteCopy(tool, entry.name)) entries.push({ name: entry.name, directory: file, resolved }); }
        else if (entry.isSymbolicLink()) {
          try {
            const s = fs.statSync(file);
            if (s.isDirectory()) entries.push({ name: entry.name, directory: file });
            else if (s.isFile() && (entry.name.endsWith('.jsonl') || (includeArchived && tool === 'codex' && entry.name.endsWith('.jsonl.zst') && archivedRollout(entry.name, since))) &&
              (entry.name.endsWith('.jsonl') ? s.mtimeMs >= since : archivedRollout(entry.name, since)) && (tool !== 'grok' || grokFile(file, home))) entries.push({ name: entry.name, file: fs.realpathSync(file), stat: s });
          } catch { /* Optional alias disappeared. */ }
        } else if (entry.isFile() && (entry.name.endsWith('.jsonl') || (includeArchived && tool === 'codex' && entry.name.endsWith('.jsonl.zst') && archivedRollout(entry.name, since)))) {
          let s: fs.Stats;
          try { s = fs.statSync(file); } catch (e) { if ((e as NodeJS.ErrnoException).code === 'ENOENT') continue; throw new Error('source_unreadable'); }
          if (entry.name.endsWith('.jsonl') ? s.mtimeMs >= since : archivedRollout(entry.name, since)) entries.push({ name: entry.name, file, stat: s });
        }
      }
    } finally { directory.closeSync(); }
    entries.sort((a, b) => a.name < b.name ? -1 : a.name > b.name ? 1 : 0);
  } catch (e) { if ((e as NodeJS.ErrnoException).code !== 'ENOENT') throw new Error('source_unreadable'); return; }
  for (const entry of entries) {
    if (entry.directory) yield* files(entry.directory, visited, since, tool, home, includeArchived, entry.resolved === true);
    else yield { file: entry.file!, stat: entry.stat! };
  }
}

function archivedSources(sources: Source[]): Source[] {
  const result = [...sources], seen = new Set(sources.map(source => `${source.tool}:${source.path}`));
  for (const source of sources.filter(source => source.tool === 'codex')) {
    const archived = path.join(path.dirname(source.path), 'archived_sessions');
    let real: string;
    try { real = fs.realpathSync(archived); } catch { continue; }
    const key = `codex:${real}`;
    if (!seen.has(key)) { seen.add(key); result.push({ tool: 'codex', path: real }); }
  }
  return result;
}

/** Decode one archived Codex rollout without retaining its uncompressed body in
 * the reader process. The fleet has the small zstd CLI alongside Node 22; the
 * output is mode-600 temporary data and is removed before the pass returns. */
function materializeZstd(file: string): { path: string; size: number; cleanup: () => void } {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'plimsoll-lean-zstd-'));
  const output = path.join(dir, 'rollout.jsonl');
  let fd: number | undefined;
  try {
    fd = fs.openSync(output, 'wx', 0o600);
    const result = spawnSync('zstd', ['-q', '-d', '-c', '--', file], { stdio: ['ignore', fd, 'ignore'] });
    if (result.status !== 0) throw new Error('source_unreadable');
  } catch (error) {
    try { if (fd !== undefined) fs.closeSync(fd); } catch { /* best effort */ }
    fs.rmSync(dir, { recursive: true, force: true });
    throw error instanceof Error && error.message === 'source_unreadable' ? error : new Error('source_unreadable');
  }
  if (fd !== undefined) fs.closeSync(fd);
  const size = fs.statSync(output).size;
  return { path: output, size, cleanup: () => fs.rmSync(dir, { recursive: true, force: true }) };
}

class Projects {
  tags = new Map<string, { project: string; at: number }>();
  cache = new Map<string, string | null>();
  lanes = new Map<string, string | null>();
  folderTags = new Map<string, { project: string; at: number }>();
  constructor(private home: string) {}
  loadTags(active: Set<string>) {
    const file = path.join(this.home, '.local/state/plimsoll-lean/launch-tags.jsonl');
    try {
      // The generic session reader filters record types. Tags have a separate,
      // bounded line reader so arbitrary project names cannot trigger parsing.
      const fd = fs.openSync(file, 'r'), buffer = Buffer.allocUnsafe(64 * 1024);
      const decoder = new TextDecoder();
      let pending = '';
      try { let n; while ((n = fs.readSync(fd, buffer)) > 0) {
        pending += decoder.decode(buffer.subarray(0, n), { stream: true });
        let start = 0, index;
        while ((index = pending.indexOf('\n', start)) !== -1) {
          const line = pending.slice(start, index); start = index + 1;
          if (line.length <= 8192) try { this.tag(JSON.parse(line), active); } catch { /* Invalid tag. */ }
        }
        pending = pending.slice(start);
        if (pending.length > 8192) pending = ''; // Tags are small, metadata only.
      } } finally { fs.closeSync(fd); }
    } catch { /* Launch tags are optional. */ }
  }
  tag(r: Record<string, any>, active: Set<string>) {
    const at = Date.parse(r.at), project = string(r.project), session = string(r.sessionKey);
    if (!['claude_code', 'codex', 'grok', 'antigravity'].includes(r.tool) || !session || !project || !Number.isFinite(at)) return;
    const key = r.tool + ':' + session;
    if (!active.has(key)) return;
    if (at >= (this.tags.get(key)?.at ?? -Infinity)) this.tags.set(key, { project, at });
  }
  hint(cwd: string, tool: Tool, session: string): { projectHint: string | null; projectSource: Hour['projectSource']; folderLabel: string | null } {
    const tagged = this.tags.get(tool + ':' + session);
    const lane = launchProject(cwd, this.home, this.lanes);
    const project = tagged?.project ?? lane ?? this.repo(cwd);
    const relative = cwd ? path.relative(this.home, cwd) : '';
    const folderLabel = !project && relative && !relative.startsWith('..') && !path.isAbsolute(relative) ? relative.split(path.sep).slice(0, 3).join('/') : null;
    return { projectHint: project, projectSource: tagged || lane ? 'launch_tag' : project ? 'git_repo' : 'none', folderLabel };
  }
  rememberFolder(cwd: string, tool: Tool, session: string, at: number) {
    const project = launchProject(cwd, this.home, this.lanes), key = tool + ':' + session;
    if (project && at >= (this.folderTags.get(key)?.at ?? -Infinity)) this.folderTags.set(key, { project, at });
  }
  repo(cwd: string): string | null {
    if (!cwd || !path.isAbsolute(cwd)) return null;
    if (this.cache.has(cwd)) return this.cache.get(cwd)!;
    let at = path.resolve(cwd), project: string | null = null;
    while (at !== path.dirname(at)) {
      const marker = path.join(at, '.git');
      try {
        const stat = fs.statSync(marker);
        if (stat.isDirectory() || stat.isFile()) {
          let main = at;
          if (stat.isFile() && stat.size < 8192) {
            // Opening a worktree pointer in a protected folder can block forever (see protectedPath).
            if (protectedPath(marker, this.home)) { project = null; break; }
            const value = fs.readFileSync(marker, 'utf8').match(/^gitdir:\s*(.+)/m)?.[1]?.trim();
            if (value) {
              const gitdir = path.resolve(at, value), split = gitdir.indexOf('/.git/worktrees/');
              if (split >= 0) main = gitdir.slice(0, split);
              else {
                try { const common = fs.readFileSync(path.join(gitdir, 'commondir'), 'utf8').trim(); const dir = path.resolve(gitdir, common); main = path.basename(dir) === '.git' ? path.dirname(dir) : at; } catch { /* Ordinary gitfile. */ }
              }
            }
          }
          project = main === this.home || main === path.parse(main).root || genericFolder(path.basename(main)) ? null : path.basename(main); break;
        }
      } catch { /* Walk toward the nearest repository. */ }
      at = path.dirname(at);
    }
    if (this.cache.size > 4096) this.cache.clear();
    this.cache.set(cwd, project); return project;
  }
}

function claudeAccount(root: string, home: string, env: Record<string, string | undefined>, accounts: Accounts): string {
  const config = path.dirname(root);
  let defaultDirectory = path.join(home, '.claude');
  try { defaultDirectory = fs.realpathSync(defaultDirectory); } catch { /* Optional default profile. */ }
  let explicit = false;
  try { explicit = Boolean(env.CLAUDE_CONFIG_DIR) && fs.realpathSync(env.CLAUDE_CONFIG_DIR!) === config; } catch { /* Optional configured directory. */ }
  const candidates = config === defaultDirectory && !explicit ? [path.join(home, '.claude.json')] : [path.join(config, '.claude.json')];
  for (const file of candidates) {
    const account = profileAccount(file);
    if (account.key !== 'unknown') return account.key;
    const mapped = accounts.resolve(account.email);
    if (mapped !== 'unknown') return mapped;
  }
  let realHome = home;
  try { realHome = fs.realpathSync(home); } catch { /* Optional home alias. */ }
  return ['.claude-seats', '.claude-accounts'].some(parent => path.dirname(config) === path.join(realHome, parent)) ? accounts.resolve(path.basename(config)) : 'unknown';
}

// A token-backed T3 seat can retain expired login metadata from another seat.
// Use the managed account only for a unique native session whose actual T3
// attempts agree with the named wrapper. Keep the ordinary CLI rule otherwise.
// Called lazily on new assistant usage, at most once per conflicting root.
function managedClaudeSessions(root: string, home: string, prior: string, accounts: Accounts):
    { account: string; sessions: Set<string> } | undefined {
  const folder = path.dirname(root), slug = path.basename(folder);
  if (prior === 'unknown' || path.basename(root) !== 'projects' || !/^[a-z0-9-]+$/.test(slug)) return;
  const account = accounts.resolve(slug);
  if (account === 'unknown' || account === prior) return;
  let db: any;
  try {
    const user = fs.realpathSync(home);
    if (path.dirname(folder) !== path.join(user, '.claude-seats')) return;
    const owner = 'claude-' + slug, prefix = 'providerInstances.' + owner + '.';
    const folderT3 = path.join(user, '.t3/userdata');
    const info = readJsonFields(path.join(folderT3, 'settings.json'),
      ['driver', 'enabled', 'config.homePath', 'config.binaryPath'].map(k => prefix + k), 4 * 1024 * 1024)?.providerInstances?.[owner];
    const shim = path.join(user, '.t3/providers/claude-launch', slug);
    if (info?.driver !== 'claudeAgent' || info.enabled !== true || info.config?.homePath !== folder || info.config?.binaryPath !== shim) return;
    const stat = fs.lstatSync(shim);
    if (!stat.isFile() || stat.size > 512 || fs.readFileSync(shim, 'utf8').trim() !==
      '#!/bin/sh\nexec "$HOME/.t3/providers/claude-launch/launch" ' + slug + ' "$@"') return;
    const { DatabaseSync } = process.getBuiltinModule('node:sqlite') as any;
    db = new DatabaseSync(path.join(folderT3, 'statev2.sqlite'), { readOnly: true });
    const rows = db.prepare(`
      WITH unique_sessions AS (
        SELECT json_extract(payload_json,'$.nativeThreadRef.nativeId') AS native,
               min(thread_id) AS thread
        FROM orchestration_v2_projection_provider_threads
        GROUP BY native
        HAVING count(*) = 1 AND min(provider_instance_id) = ?
      )
      SELECT native FROM unique_sessions s
      WHERE typeof(native) = 'text' AND length(native) > 0
        AND EXISTS (SELECT 1 FROM orchestration_v2_projection_run_attempts a WHERE a.thread_id = s.thread)
        AND NOT EXISTS (SELECT 1 FROM orchestration_v2_projection_run_attempts a
                        WHERE a.thread_id = s.thread AND a.provider_instance_id IS NOT ?)
    `).all(owner, owner);
    return { account, sessions: new Set<string>(rows.map((row: { native: string }) => row.native)) };
  } catch { return; }
  finally { try { db?.close(); } catch { /* The projection is optional. */ } }
}

const T3_AG_ROOT = /(?:^|\/)\.t3\/userdata\/providers\/antigravity\/([0-9a-f]{64})\/antigravity-acp\/brain$/i;
function t3AntigravityProfiles(home: string): Map<string, string> {
  const map = new Map<string, string>();
  const file = path.join(home, '.t3/userdata/settings.json');
  try {
    // Project only provider display names and drivers; never materialize env/secrets.
    const data = readJsonFields(file, ['providerInstances.*.displayName', 'providerInstances.*.driver'], 4 * 1024 * 1024);
    const instances = data?.providerInstances;
    if (!instances || typeof instances !== 'object' || Array.isArray(instances)) return map;
    for (const [instanceId, entry] of Object.entries(instances)) {
      if (!entry || typeof entry !== 'object') continue;
      const hash = crypto.createHash('sha256').update(instanceId).digest('hex');
      const display = typeof (entry as any).displayName === 'string' ? (entry as any).displayName : '';
      const emailMatch = /[a-zA-Z0-9._%+-]{1,64}@[a-zA-Z0-9.-]{1,189}\.[a-zA-Z]{2,}/.exec(display);
      const identity = emailMatch ? `antigravity:${emailMatch[0].toLowerCase()}` : `antigravity-t3:${instanceId}`;
      map.set(hash, accountKey(identity));
    }
  } catch { /* Optional T3 settings. */ }
  return map;
}
function antigravityAccount(rootPath: string, home: string, t3Profiles: Map<string, string>): string {
  const match = T3_AG_ROOT.exec(rootPath.split(path.sep).join('/'));
  if (match) {
    const hash = match[1].toLowerCase();
    return t3Profiles.get(hash) ?? accountKey(`antigravity-t3:${hash.slice(0, 16)}`);
  }
  for (const candidate of [path.join(home, '.gemini/installation_id'), path.join(path.dirname(rootPath), 'installation_id')]) {
    try {
      const installId = fs.readFileSync(candidate, 'utf8').trim();
      if (installId) return accountKey(`antigravity:${installId}`);
    } catch { /* Try next installation_id source. */ }
  }
  return 'antigravity:default';
}

function prune(state: State, cutoff: number) {
  pruneSdk(state, cutoff);
  for (const [key, row] of Object.entries(state.hours)) if (Date.parse(row.hour) < cutoff && !state.pending[key]) delete state.hours[key];
  for (const [key, row] of Object.entries(state.velocity ?? {})) if (Date.parse(row.hour) < cutoff && !state.velocityPending?.[key]) delete state.velocity[key];
  for (const key in state.seen) if (state.seen[key] * HOUR < cutoff) delete state.seen[key];
  for (const key in state.evidenceSeen ?? {}) if (state.evidenceSeen![key] * HOUR < cutoff) delete state.evidenceSeen![key];
  for (const [key, evidence] of Object.entries(state.evidence ?? {})) if (evidence.lastSeen < cutoff && !state.metadataPending) delete state.evidence![key];
  // A plain cursor leaving the window stays as a compact settled entry, kept
  // SETTLED past its last sighting (archives keep their own size+mtime check).
  const hour = (cutoff + WINDOW) / HOUR;
  for (const [file, tracked] of Object.entries(state.files)) {
    for (const key of Object.keys(tracked.fallback)) if (!state.hours[key]) delete tracked.fallback[key];
    for (const key of Object.keys(tracked.velocityFallback ?? {})) if (!state.velocity[key]) delete tracked.velocityFallback![key];
    if (tracked.mtime < cutoff && !Object.keys(tracked.fallback).some(k => state.pending[k])) {
      if (!file.endsWith('.jsonl.zst')) (state.settled ??= {})[file] = [tracked.dev, tracked.ino, tracked.size, hour];
      delete state.files[file];
    }
  }
  for (const [file, settled] of Object.entries(state.settled ?? {})) if ((hour - settled[3]) * HOUR > SETTLED) delete state.settled![file];
  if (!state.metadataPending) {
    for (const [key, session] of Object.entries(state.sessions)) if (Date.parse(session.lastSeen) < cutoff) delete state.sessions[key];
    for (const [key, seat] of Object.entries(state.seats)) if (Date.parse(seat.observedAt) < cutoff) delete state.seats[key];
  }
}

export function scan(options: Options = {}): { state: State; rows: Hour[]; stats: Stats } {
  return scanSource(options);
}
function scanSource(options: Options, prefix?: { file: string; end: number }): { state: State; rows: Hour[]; stats: Stats } {
  const started = performance.now(), home = options.home ?? os.homedir(), now = options.now ?? Date.now();
  const config = options.config ?? {}, retainedState = options.state ?? emptyState();
  const replayProgress = { ...retainedState.velocityReplays };
  const velocityOnly = options.velocityOnly === true || options.command === 'velocity-backfill';
  // Replay owns temporary cursors and metadata. Only its velocity outbox may
  // flow back into the normal reader's state, including for newly found files.
  const state = velocityOnly ? { ...emptyState(), velocity: retainedState.velocity ?? {}, velocityPending: retainedState.velocityPending ?? {} } : retainedState;
  // States written by the pre-velocity reader remain valid and gain only the
  // additive velocity outbox when this bundle first opens them.
  state.velocity ??= {};
  state.velocityPending ??= {};
  const cutoff = Math.floor((now - WINDOW) / HOUR) * HOUR;
  for (const [file, progress] of Object.entries(replayProgress)) {
    const windows = progress.windows.filter(window => window.end > cutoff);
    if (windows.length) replayProgress[file] = { ...progress, windows }; else delete replayProgress[file];
  }
  const since = options.since ? Date.parse(options.since) : cutoff;
  const until = options.until ? Date.parse(options.until) : now + HOUR;
  if (!Number.isFinite(since) || !Number.isFinite(until) || since >= until) throw new Error('invalid_window');
  const startHour = Math.floor(since / HOUR) * HOUR, endHour = Math.ceil(until / HOUR) * HOUR;
  const inside = (hour: string) => Date.parse(hour) >= startHour && Date.parse(hour) < endHour;
  const rebuildVelocity = velocityOnly || options.backfill === true;
  const accountMap = velocityOnly ? velocityAccountMap(home, config) : null;
  const stats: Stats = { files: 0, bytesRead: 0, rows: 0, sent: 0, errors: 0, milliseconds: 0, peakMemoryBytes: 0, stateBytes: 0 };
  const ledger = new ReadLedger();
  prune(state, cutoff);
  narrowPacked(state);
  if (velocityOnly) narrowPacked(retainedState);
  let seen = new Seen(state, 'seen', 'seenPacked', cutoff);
  const evidenceSeen = !velocityOnly && config.sendEvidence === true ? new Seen(state, 'evidenceSeen', 'evidenceSeenPacked', cutoff) : null;
  // Bound admission while scanning as well as at atomic save. A large source
  // must stop before its ID/metadata maps can exhaust memory. Sampling avoids
  // serializing state for every reply; the writer enforces the exact ceiling.
  // IDs added this pass count at the packed size they will be saved at.
  const checkBudget = () => {
    const limit = MAX_STATE - seen.pendingBytes - (evidenceSeen?.pendingBytes ?? 0);
    const velocityReplays = Object.keys(replayProgress).length ? replayProgress : undefined;
    stateBytes({ ...state, velocityReplays }, limit);
    if (velocityOnly) stateBytes({ ...retainedState, velocity: state.velocity, velocityPending: state.velocityPending, velocityReplays }, limit);
  };
  let admissions = 0, aggregate = false;
  // Glob rows are bounded compact tuples; serializing their growing day map
  // after every handful of files creates more garbage than capture itself.
  const budgetTick = () => { if (++admissions % (aggregate ? 4096 : 256) === 0) checkBudget(); };
  if (options.backfill && !velocityOnly) {
    // A bounded SDK rebuild continues through ordinary run passes. Old full
    // cursors/watermarks must not conceal files beyond this pass's budget.
    delete state.sdkFiles; delete state.sdkRoots;
    // Zero rows act as replacement tombstones if a corrected source no longer
    // contains a formerly counted hour. Never leave a stale cloud total behind.
    for (const [key, row] of Object.entries(state.hours)) if (inside(row.hour)) { Object.assign(row, counts()); state.pending[key] = true; }
    seen.remove(hour => hour * HOUR >= startHour && hour * HOUR < endHour);
    for (const file of Object.values(state.files)) for (const key of Object.keys(file.fallback)) if (state.hours[key] && inside(state.hours[key].hour)) delete file.fallback[key];
    for (const file of Object.values(state.files)) for (const [key, row] of Object.entries(file.velocityFallback ?? {})) if (inside(row.hour)) delete file.velocityFallback![key];
    for (const [day, id, row] of sdkRows(state)) {
      for (const [key, tokens] of Object.entries(row[5])) {
        const [hour] = JSON.parse(key);
        if (inside(new Date(Date.parse(day) + hour * HOUR).toISOString())) { tokens.fill(0); row[6] = true; }
      }
      sdkPut(state, day, id, row);
    }
  }
  if (rebuildVelocity) {
    // A velocity-only backfill replaces only the additive rows. Existing hour,
    // session, seat and dedup state is left untouched, while rows that vanish
    // from a corrected transcript are replaced by zero tombstones.
    for (const [key, row] of Object.entries(state.velocity)) if (inside(row.hour)) {
      Object.assign(row, velocityCounts()); state.velocityPending[key] = true;
    }
  }
  // A normal/backfill scan must retain the established hour deduplication
  // index. Velocity-only replay gets its own in-pass index because it is
  // deliberately forbidden from changing the hours/sessions/seen data.
  const velocitySeen = velocityOnly ? new Set<string>() : null;
  const projects = new Projects(home), visited = new Set<string>(), visitedFiles = new Set<string>();
  const accounts = new Accounts(home, options.env ?? process.env), launches = sdkLaunches(home, startHour);
  const resolved = new Map<string, string>();
  const knownModels = new Map<string, Set<string>>();
  const noteModel = (tool: Tool, session: string, model: string) => {
    if (!session || session === 'unknown' || !model || model === 'unknown' || model === '<synthetic>') return;
    const key = tool + ':' + session;
    let set = knownModels.get(key);
    if (!set) knownModels.set(key, set = new Set());
    if (set.size < 2) set.add(model);
  };
  if (!velocityOnly) { accounts.save(); refreshSdk(state, launches, accounts); }
  const evidence = evidenceSeen ? new Evidence(home, state, evidenceSeen, startHour, endHour, budgetTick) : null;
  const markAction = (ctx: Context, name: unknown, tool?: Tool) => {
    if (!ctx.actions) ctx.actions = actionCounts();
    const kind = actionKind(name); ctx.actions[kind]++;
    const session = tool && ctx.session ? state.sessions[digest(tool + ':' + ctx.session)] : undefined;
    if (session) { if (!session.actions) session.actions = actionCounts(); session.actions[kind]++; state.metadataPending = true; }
  };
  const addVelocity = (tool: Tool, ctx: Context, stamp: number, tokens: Counts, meta?: { tier?: string; effort?: string; reasoning?: number; dur?: number; turnMs?: number; ttftMs?: number }, fallback?: FileState, alreadyReplayed = false) => {
    if (!Number.isFinite(stamp) || stamp < startHour || stamp >= endHour || ctx.model === '<synthetic>') return;
    const hour = Math.floor(stamp / HOUR), tier = lower(meta?.tier ?? ctx.tier, tool === 'codex' ? 'standard' : 'unknown'), effort = lower(meta?.effort ?? ctx.effort);
    const sessionKey = ctx.session || 'unknown', model = ctx.model || 'unknown';
    // A historical replay must use the account key that the corresponding
    // hours row used. Profiles can switch accounts after the hours row was
    // written; using today's profile key would create a second, mismatched
    // velocity key. The map is supplied only by the bounded replay job.
    const mapKey = [tool, model, sessionKey, new Date(hour * HOUR).toISOString()].join('\t');
    const account = accountMap?.get(mapKey) ?? ctx.account;
    const key = digest(JSON.stringify([tool, account, model, sessionKey, hour, tier, effort]));
    const empty = () => ({ ...velocityCounts(), hour: new Date(hour * HOUR).toISOString(), tool, accountKey: account, model, sessionKey, tier, effort });
    // Usage can catch up after replay. Retain provisional bookkeeping for a
    // later named replacement, without adding that contribution twice.
    const row = alreadyReplayed ? empty() : state.velocity[key] ??= empty();
    const before = fallback ? { ...row, hist: [...row.hist] } : null;
    row.tier = tier; row.effort = effort;
    row.replies = Math.min(Number.MAX_SAFE_INTEGER, row.replies + integer(tokens.requests));
    for (const k of ['freshInput', 'cacheRead', 'cacheWrite', 'output'] as const) row[k] = Math.min(Number.MAX_SAFE_INTEGER, row[k] + integer(tokens[k]));
    row.reasoning = Math.min(Number.MAX_SAFE_INTEGER, row.reasoning + integer(meta?.reasoning));
    if (meta?.dur !== undefined && integer(tokens.requests) === 1 && integer(tokens.output) >= 50 && meta.dur >= 0.3 && meta.dur <= 900) {
      const dur = Math.round(meta.dur * 1000) / 1000, output = integer(tokens.output), rate = output / dur;
      row.timed++; row.sOut += output; row.sDur += dur; row.sOutDur += output * dur; row.sOut2 += output * output; row.sDur2 += dur * dur; row.hist[histBucket(rate)]++;
    }
    if (meta?.turnMs !== undefined) row.turns++; if (meta?.turnMs !== undefined) row.turnMs += integer(meta.turnMs);
    if (meta?.ttftMs !== undefined) { row.ttftN++; row.ttftMs += integer(meta.ttftMs); }
    if (fallback && before) {
      if (!fallback.velocityFallback) { fallback.velocityFallback = {}; fallback.fallbackLastReplyAt = ctx.lastReplyAt; }
      const own = fallback.velocityFallback[key] ??= { ...row, ...velocityCounts() };
      for (const field of velocityFields) own[field] += row[field] - before[field];
      for (let i = 0; i < row.hist.length; i++) own.hist[i] += row.hist[i] - before.hist[i];
    }
    if (!alreadyReplayed) state.velocityPending[key] = true;
    budgetTick();
    // A prior replay may already have uploaded this same source under the
    // current profile account. Replace that stale key with a zero row while
    // writing the corrected historical account row above. This is still a
    // velocity-only upload and keeps the additive table self-correcting.
    if (!alreadyReplayed && accountMap && account !== ctx.account) {
      const staleKey = digest(JSON.stringify([tool, ctx.account, model, sessionKey, hour, tier, effort]));
      const stale = state.velocity[staleKey] ??= { ...velocityCounts(), hour: new Date(hour * HOUR).toISOString(), tool, accountKey: ctx.account, model, sessionKey, tier, effort };
      stale.tier = tier; stale.effort = effort; state.velocityPending[staleKey] = true; budgetTick();
    }
  };
  const addSessionMetadata = (ctx: Context, summary: import('./types.js').Session) => {
    if (ctx.parentSessionKey !== undefined && summary.parentSessionKey !== ctx.parentSessionKey) { summary.parentSessionKey = ctx.parentSessionKey; state.metadataPending = true; }
    if (ctx.entrypoint !== undefined && summary.entrypoint !== ctx.entrypoint) { summary.entrypoint = ctx.entrypoint; state.metadataPending = true; }
    if (summary.tool !== 'claude_code' && ctx.actions && JSON.stringify(summary.actions ?? null) !== JSON.stringify(ctx.actions)) { summary.actions = { ...ctx.actions }; state.metadataPending = true; }
  };
  const add = (tool: Tool, ctx: Context, stamp: unknown, id: string | null, tokens: Counts, file?: FileState, meta?: { tier?: string; effort?: string; reasoning?: number; dur?: number }, alreadyReplayed = false) => {
    const time = typeof stamp === 'string' ? Date.parse(stamp) : NaN;
    if (!Number.isFinite(time) || time < startHour || time >= endHour) return false;
    const hour = Math.floor(time / HOUR);
    if (id !== null) {
      const seenKey = digest(tool + ':' + id);
      const deduped = velocityOnly ? velocitySeen!.has(seenKey) : seen.has(seenKey);
      if (deduped) return false;
      if (velocityOnly) velocitySeen!.add(seenKey); else seen.add(seenKey, hour);
    }
    budgetTick();
    if (ctx.model === '<synthetic>') return false;
    const sessionKey = ctx.session || 'unknown';
    noteModel(tool, sessionKey, ctx.model);
    const tag = tool === 'claude_code' ? launches.get(sessionKey) : undefined;
    if (tool === 'claude_code' && (ctx.account === 'unknown' || (aggregate && tag))) ctx.account = accounts.resolve(tag?.seat ?? '');
    const hint = tag?.project ? { projectHint: tag.project, projectSource: 'launch_tag' as const, folderLabel: null } : projects.hint(ctx.cwd, tool, sessionKey);
    if (aggregate && !velocityOnly) {
      addSdk(state, sessionKey, ctx.account, hint.projectHint, ctx.model, time, tokens);
      return true;
    }
    if (!velocityOnly) {
      const key = digest(JSON.stringify([tool, ctx.account, ctx.model, sessionKey, hour]));
      const row = state.hours[key] ??= { ...counts(), hour: new Date(hour * HOUR).toISOString(), tool, accountKey: ctx.account, model: ctx.model, sessionKey, projectHint: hint.projectHint, projectSource: hint.projectSource };
      row.projectHint = hint.projectHint; row.projectSource = hint.projectSource;
      for (const k of fields) row[k] = Math.min(Number.MAX_SAFE_INTEGER, row[k] + tokens[k]);
      state.pending[key] = true;
      if (file) { const own = file.fallback[key] ??= counts(); for (const k of fields) own[k] += tokens[k]; }
      const sessionId = digest(tool + ':' + sessionKey), when = new Date(time).toISOString();
      const summary = state.sessions[sessionId] ??= { tool, sessionKey, title: null, folderLabel: null, projectHint: null, firstSeen: when, lastSeen: when };
      if (when < summary.firstSeen) summary.firstSeen = when;
      if (when >= summary.lastSeen) { summary.lastSeen = when; summary.projectHint = hint.projectHint; summary.folderLabel = config.sendFolderLabels === false ? null : hint.folderLabel; }
      summary.title = config.sendSessionTitles ? ctx.title : null;
      addSessionMetadata(ctx, summary);
      state.metadataPending = true;
    }
    addVelocity(tool, ctx, time, tokens, meta, file && !ctx.records ? file : undefined, alreadyReplayed);
    return true;
  };
  const discoveredSources = options.discovered ?? roots(home, options.env ?? process.env, config);
  // Archived Codex rollouts are only needed for the explicit velocity replay;
  // keeping them out of ordinary passes preserves the incremental footprint.
  // Velocity replay is the only mode that admits immutable archived Codex
  // rollouts. Ordinary passes must never decode a new .jsonl.zst file: doing
  // so turns the five-second incremental pass into a historical full scan.
  const sources: Source[] = velocityOnly ? archivedSources(discoveredSources) : discoveredSources;
  let t3Profiles: Map<string, string> | undefined;
  for (const root of sources) {
    aggregate = root.aggregate === true && root.tool === 'claude_code';
    if (aggregate && !velocityOnly) continue;
    let rootAccount: string | undefined;
    let checkedClaude = false, managedClaude: ReturnType<typeof managedClaudeSessions>;
    const getAccount = () => {
      if (rootAccount !== undefined) return rootAccount;
      if (root.tool === 'antigravity') {
        t3Profiles ??= t3AntigravityProfiles(home);
        return rootAccount = antigravityAccount(root.path, home, t3Profiles);
      }
      if (root.tool === 'grok') {
        const id = grokUser(root.path, home);
        return rootAccount = id ? accountKey(id) : 'grok:unknown';
      }
      return rootAccount = root.tool === 'claude_code' ? claudeAccount(root.path, home, options.env ?? process.env, accounts) : 'unknown';
    };
    const claudeSessionAccount = (session: string) => {
      const local = getAccount();
      if (!session || aggregate || local === 'unknown') return local;
      if (!checkedClaude) {
        managedClaude = managedClaudeSessions(root.path, home, local, accounts);
        checkedClaude = true;
      }
      return managedClaude?.sessions.has(session) ? managedClaude.account : local;
    };
    for (const { file, stat: discoveredStat } of root.files ?? files(root.path, visited, startHour, root.tool, home, velocityOnly)) {
      if (root.tool === 'codex' && !path.basename(file).startsWith('rollout-')) continue;
      if (root.tool === 'grok' && !grokFile(file, home)) continue;
      // Metadata discovery is a snapshot; refresh eligible files immediately
      // before capture so rotations and truncations still reset their context.
      let stat = discoveredStat;
      // A file moved or deleted since discovery (Codex archiving, cleanup) is gone, not unreadable: skip it.
      try { stat = fs.statSync(file); } catch (e) { if ((e as NodeJS.ErrnoException).code === 'ENOENT') continue; throw new Error('source_unreadable'); }
      const compressed = file.endsWith('.jsonl.zst');
      const fileIdentity = `${stat.dev}:${stat.ino}`;
      // Velocity replay admits immutable archived rollouts whose filesystem
      // mtime can predate the requested window; the record timestamps still
      // enforce the window in the parser. Ordinary incremental scans retain
      // the mtime filter that keeps their footprint bounded.
      if (visitedFiles.has(fileIdentity) || (!velocityOnly && stat.mtimeMs < startHour)) continue;
      // Glob roots reread whole sessions and share reply-ID deduplication;
      // they need no second in-memory index of every transient file inode.
      if (!aggregate) visitedFiles.add(fileIdentity);
      let tracked = aggregate ? undefined : state.files[file];
      // A settled file with its identity and size unchanged was read to its end
      // before; only its mtime moved back into the window. Skip it instead of
      // reading it again from byte 0. Replays and backfills reread on purpose.
      const settled = tracked || aggregate || compressed || velocityOnly || options.backfill ? undefined : state.settled?.[file];
      if (settled && sameDevice(settled[0], stat.dev) && settled[1] === stat.ino && settled[2] === stat.size) { settled[0] = stat.dev; settled[3] = (cutoff + WINDOW) / HOUR; ledger.settle(root.tool); continue; }
      if (settled) delete state.settled![file];
      const reset = !tracked || !sameDevice(tracked.dev, stat.dev) || tracked.ino !== stat.ino ||
        (compressed ? stat.size !== tracked.size || stat.mtimeMs !== tracked.mtime : stat.size < tracked.size || stat.size < tracked.offset);
      const replay = replayProgress[file];
      if (replay && (!sameDevice(replay.dev, stat.dev) || replay.ino !== stat.ino || (tracked && reset))) delete replayProgress[file];
      else if (replay) replay.dev = stat.dev;
      const wasReplayed = (stamp: number, offset: number) => !velocityOnly && !options.backfill && Boolean(replayProgress[file]?.windows.some(window => stamp >= window.start && stamp < window.end && offset <= window.offset));
      // Older saved states have hour fallback totals but no velocity ledger.
      // Reconstruct that ledger once from the already-consumed prefix, never
      // from appended replies. This is local parsing with no upload or save.
      if (!velocityOnly && tracked && !reset && !options.backfill && !tracked.context.records && !tracked.velocityFallback && Object.keys(tracked.fallback).length) {
        let earliest = startHour;
        for (const key of Object.keys(tracked.fallback)) earliest = Math.min(earliest, state.hours[key] ? Date.parse(state.hours[key].hour) : startHour);
        const recovered = scanSource({ ...options, state: emptyState(), config: { ...config, sendEvidence: false }, since: new Date(earliest).toISOString(), discovered: [{ tool: root.tool, path: root.path, files: [{ file, stat }] }] }, { file, end: tracked.offset });
        tracked.velocityFallback = recovered.state.files[file]?.velocityFallback ?? {};
        ledger.note(root.tool, file, recovered.stats.bytesRead, 0, 'replay');
        tracked.fallbackLastReplyAt = recovered.state.files[file]?.fallbackLastReplyAt;
      }
      const fresh = !tracked;
      if (!tracked) { tracked = { dev: stat.dev, ino: stat.ino, size: stat.size, offset: 0, mtime: stat.mtimeMs, context: context(getAccount()), fallback: {} }; if (!aggregate) state.files[file] = tracked; budgetTick(); }
      if (reset || (options.backfill && !velocityOnly) || velocityOnly) { const records = tracked.context.records && !options.backfill && !velocityOnly; tracked.offset = 0; tracked.context = context(getAccount()); tracked.context.records = records; }
      const ctx = tracked.context;
      const metadata = root.tool === 'grok' ? grokSummary(file, home) : null;
      if (metadata) { ctx.cwd = metadata.cwd; ctx.model = metadata.model; ctx.account = getAccount(); }
      const updateGrokSummary = () => {
        if (!metadata) return;
        const summary = state.sessions[digest('grok:' + ctx.session)];
        if (!summary) return;
        const before = JSON.stringify(summary), hint = projects.hint(ctx.cwd, 'grok', ctx.session);
        if (metadata.firstSeen && metadata.firstSeen < summary.firstSeen) summary.firstSeen = metadata.firstSeen;
        if (metadata.lastSeen && metadata.lastSeen > summary.lastSeen) summary.lastSeen = metadata.lastSeen;
        summary.projectHint = hint.projectHint; summary.folderLabel = config.sendFolderLabels === false ? null : hint.folderLabel;
        if (before !== JSON.stringify(summary)) state.metadataPending = true;
      };
      updateGrokSummary();
      stats.files++; ledger.visit(root.tool);
      // Upgrading an existing state (or re-enabling evidence) replays evidence
      // alone. Usage cursors, cumulative baselines and replacement totals stay put.
      let evidenceContext = reset || (options.backfill && !velocityOnly) ? { cwd: '', session: '' } : tracked.evidenceContext ?? { cwd: ctx.cwd, session: ctx.session };
      // A lane marker in the session's latest folder also names rows counted
      // before it was seen. Without evidence, the usage context has that folder.
      const remember = (at: number) => {
        if (root.tool === 'claude_code' && !aggregate && ctx.session && ctx.account !== 'unknown') resolved.set(ctx.session, ctx.account);
        if (evidence) projects.rememberFolder(evidenceContext.cwd, root.tool, evidenceContext.session, evidenceContext.time ?? 0);
        else projects.rememberFolder(ctx.cwd, root.tool, ctx.session, at);
      };
      if (root.tool === 'claude_code' && ctx.account !== getAccount()) ctx.account = claudeSessionAccount(ctx.session);
      if (root.tool === 'antigravity' && (!ctx.account || ctx.account === 'unknown' || ctx.account === 'antigravity:default')) ctx.account = getAccount();
      // Archived files are immutable in ordinary passes; avoid decoding them
      // again when their source metadata has not changed. A velocity replay
      // deliberately decodes each file for its bounded window.
      if (compressed && !velocityOnly && tracked.offset > 0 && !reset && stat.size === tracked.size && stat.mtimeMs === tracked.mtime) { tracked.dev = stat.dev; remember(tracked.mtime); continue; }
      let sourcePath = file, sourceSize = stat.size, cleanup = () => {};
      if (compressed) { const decoded = materializeZstd(file); sourcePath = decoded.path; sourceSize = decoded.size; cleanup = decoded.cleanup; }
      if (prefix?.file === file) sourceSize = Math.min(sourceSize, prefix.end);
      try {
        if (evidence && root.tool !== 'grok' && root.tool !== 'antigravity' && !reset && tracked.evidenceOffset !== tracked.offset) {
          evidenceContext = { cwd: '', session: '' };
          const replayed = readLines(sourcePath, 0, tracked.offset, r => evidence.observe(root.tool, evidenceContext, r), true).bytes;
          stats.bytesRead += replayed; ledger.note(root.tool, file, replayed, 0, 'evidence');
          tracked.evidenceOffset = tracked.offset; tracked.evidenceContext = evidenceContext;
        }
        const flushPendingAg = (dur?: number) => {
          const pending = ctx.pendingAg;
          if (!pending) return;
          delete ctx.pendingAg;
          const savedModel = ctx.model, savedEffort = ctx.effort;
          ctx.model = pending.model; ctx.effort = pending.effort;
          const validDur = dur !== undefined && dur >= 0.3 && dur <= 900 ? dur : undefined;
          const added = add('antigravity', ctx, pending.stamp, pending.stepId, pending.tokens, undefined, { tier: 'standard', effort: pending.effort, dur: validDur }, pending.replayed === true);
          if (added) ctx.lastReplyAt = pending.time;
          ctx.model = savedModel; ctx.effort = savedEffort;
        };
        const flushStaleAg = () => {
          if (root.tool === 'antigravity' && ctx.pendingAg && (velocityOnly || now - ctx.pendingAg.time >= 120_000)) {
            if (!ctx.session) ctx.session = path.basename(path.dirname(path.dirname(path.dirname(file))));
            flushPendingAg(undefined);
          }
        };
        flushStaleAg();
        if (tracked.offset === sourceSize && !velocityOnly) { tracked.dev = stat.dev; remember(tracked.mtime); continue; }
        const from = tracked.offset;
        // A prior reader could persist the copied parent as its own parent.
        // On the next append, recover only the identity of that file's owner.
        // Leave measured usage, event IDs, baseline counters and offsets intact.
        if (root.tool === 'codex' && from && ctx.session && ctx.parentSessionKey === ctx.session) {
          const savedOwner = ctx.session;
          const header = readLines(sourcePath, 0, from, r => {
            const p = r.payload ?? {};
            if (r.type !== 'session_meta' || !p.id || p.id === savedOwner || p.parent_thread_id !== savedOwner) return false;
            if (!codexHeader(ctx, p)) return false;
            ctx.account = p.creator_account_id ? accountKey(p.creator_account_id) : getAccount();
            ctx.entrypoint = p.originator === undefined ? null : lower(p.originator);
            if (evidence) codexHeader(evidenceContext, p);
            return false;
          });
          stats.bytesRead += header.bytes;
          ledger.note(root.tool, file, header.bytes, 0, 'replay');
        }
        const result = readLines(sourcePath, from, sourceSize, (r, recordEnd) => {
          if (root.tool === 'antigravity') {
            ctx.session = path.basename(path.dirname(path.dirname(path.dirname(file))));
            const stamp = typeof r.created_at === 'string' ? r.created_at : '';
            const eventTime = stamp ? Date.parse(stamp) : NaN;
            if (r.type === 'USER_INPUT') {
              flushPendingAg(undefined);
              if (Number.isFinite(eventTime)) ctx.lastInputAt = eventTime;
              return;
            }
            if (r.type !== 'PLANNER_RESPONSE') {
              if (ctx.pendingAg) {
                const dur = Number.isFinite(eventTime) && eventTime >= ctx.pendingAg.time ? (eventTime - ctx.pendingAg.time) / 1000 : undefined;
                flushPendingAg(dur);
              }
              return;
            }
            flushPendingAg(undefined);
            if (!stamp || !Number.isFinite(eventTime)) return;
            const toolCalls = Array.isArray(r.tool_calls) ? r.tool_calls : [];
            for (const tc of toolCalls) {
              if (!tc || typeof tc !== 'object') continue;
              markAction(ctx, tc.name, 'antigravity');
              const args = tc.args && typeof tc.args === 'object' ? tc.args : null;
              if (args) {
                for (const key of ['Cwd', 'DirectoryPath', 'Path', 'TargetFile']) {
                  const raw = typeof args[key] === 'string' ? args[key].replace(/^"|"$/g, '') : '';
                  if (raw.startsWith('/') && !raw.includes('/.gemini/') && !raw.startsWith('/tmp/')) {
                    const candidate = key === 'Cwd' || key === 'DirectoryPath' ? raw : path.dirname(raw);
                    if (candidate && candidate !== '/') { ctx.cwd = candidate.slice(0, 4096); break; }
                  }
                }
              }
            }
            const model = string(r.model) || 'unknown';
            const freshInput = integer(r.input_tokens);
            const cacheRead = integer(r.cache_read_tokens);
            const output = integer(r.output_tokens);
            if (freshInput + cacheRead + output === 0) return;
            const effort = agEffort(model);
            ctx.model = model; ctx.effort = effort;
            const stepId = r.step_index !== undefined && r.step_index !== null ? `${ctx.session}:${r.step_index}` : `${ctx.session}:${stamp}`;
            const tokens: Counts = { requests: 1, freshInput, cacheRead, cacheWrite: 0, output };
            const replayed = wasReplayed(eventTime, recordEnd);
            if (toolCalls.length > 0) {
              ctx.pendingAg = { stamp, time: eventTime, stepId, model, effort, tokens, ...(replayed ? { replayed: true } : {}) };
            } else {
              const added = add('antigravity', ctx, stamp, stepId, tokens, undefined, { tier: 'standard', effort, dur: undefined }, replayed);
              if (added) ctx.lastReplyAt = eventTime;
            }
            return;
          }
          if (root.tool === 'grok') {
            const turn = grokTurn(r);
            if (!turn) return;
            const time = Date.parse(turn.time), seenKey = digest('grok:' + JSON.stringify(turn.id));
            if (time < startHour || time >= endHour || (velocityOnly ? velocitySeen!.has(seenKey) : seen.has(seenKey))) return;
            if (velocityOnly) velocitySeen!.add(seenKey); else seen.add(seenKey, Math.floor(time / HOUR)); budgetTick();
            ctx.session = turn.session || path.basename(path.dirname(file));
            for (const { model, tokens } of turn.models) {
              ctx.model = model || metadata!.model.replace(/-build$/, '');
              add('grok', ctx, turn.time, null, tokens, undefined, { tier: 'unknown', effort: 'unknown', reasoning: 0 }, wasReplayed(time, recordEnd));
            }
            updateGrokSummary();
            return;
          }
          evidence?.observe(root.tool, evidenceContext, r);
          if (root.tool === 'claude_code') {
            const eventTime = typeof r.timestamp === 'string' ? Date.parse(r.timestamp) : NaN;
            if (r.type === 'user' && Number.isFinite(eventTime)) ctx.lastInputAt = eventTime;
            if (r.entrypoint !== undefined) ctx.entrypoint = lower(r.entrypoint);
            const parent = r.parentSessionKey ?? r.parentSessionId ?? r.parent_session_id;
            if (parent !== undefined) ctx.parentSessionKey = typeof parent === 'string' && parent ? parent.slice(0, 200) : null;
            if (r.type === 'summary' && config.sendSessionTitles) { ctx.title = string(r.summary); const summary = state.sessions[digest(root.tool + ':' + ctx.session)]; if (summary) { summary.title = ctx.title; state.metadataPending = true; } return; }
            if (r.type !== 'assistant' || !r.timestamp || !r.message?.usage) return;
            const msg = r.message, usage = msg.usage;
            ctx.model = string(msg.model) || 'unknown'; ctx.cwd = string(r.cwd, 4096); ctx.session = string(r.sessionId);
            if (!aggregate && getAccount() !== 'unknown') ctx.account = claudeSessionAccount(ctx.session);
            const tier = lower(usage.service_tier), effort = lower(r.effort ?? r.perTurnEffort), reasoning = integer(usage.output_tokens_details?.thinking_tokens);
            const time = Date.parse(r.timestamp), base = Math.max(ctx.lastInputAt ?? -Infinity, ctx.lastReplyAt ?? -Infinity), dur = Number.isFinite(base) ? (time - base) / 1000 : NaN;
            let accepted = false;
            const executorModel = ctx.model;
            for (const item of claudeUsage(r)) {
              ctx.model = item.model;
              // Advisor latency and thinking are not separately recorded. Do
              // not invent speed samples or count the executor's actions twice.
              const added = add(root.tool, ctx, r.timestamp, item.id, item.tokens, undefined, item.advisor ? { tier, effort } : { tier, effort, reasoning, dur }, wasReplayed(time, recordEnd));
              if (!item.advisor) accepted = added;
            }
            ctx.model = executorModel;
            if (accepted) {
              ctx.lastReplyAt = time;
              // Claude message identity gates its actions as well as tokens.
              // The session count spans files; a resumed file's context must
              // not replace it with that file's smaller action count.
              for (const part of Array.isArray(msg.content) ? msg.content : []) if (part && typeof part === 'object' && part.type === 'tool_use') markAction(ctx, part.name, root.tool);
            }
            return;
          }
          const p = r.payload ?? {};
          const eventTime = typeof r.timestamp === 'string' ? Date.parse(r.timestamp) : NaN;
          if (r.type === 'event_msg' && ['task_started', 'user_message'].includes(p.type) && Number.isFinite(eventTime)) ctx.lastInputAt = eventTime;
          if (r.type === 'response_item' && (typeof p.type === 'string' && (p.type.endsWith('_call_output') || p.type === 'tool_search_output' || (p.type === 'message' && p.role === 'user'))) && Number.isFinite(eventTime)) ctx.lastInputAt = eventTime;
          if (r.type === 'response_item' && ['function_call', 'custom_tool_call'].includes(p.type)) markAction(ctx, p.name, root.tool);
          if (r.type === 'session_meta') {
            if (!codexHeader(ctx, p)) return;
            ctx.cwd = string(p.cwd, 4096) || ctx.cwd;
            if (p.creator_account_id) ctx.account = accountKey(p.creator_account_id);
            ctx.model = string(p.base_instructions?.provenance?.model) || ctx.model;
            noteModel(root.tool, ctx.session, ctx.model);
            if (p.originator !== undefined) ctx.entrypoint = lower(p.originator);
          } else if (r.type === 'turn_context') {
            ctx.model = string(p.model) || ctx.model; ctx.cwd = string(p.cwd, 4096) || ctx.cwd;
            noteModel(root.tool, ctx.session, ctx.model);
            if (p.effort !== undefined) ctx.effort = lower(p.effort);
          } else if (r.type === 'event_msg' && p.type === 'thread_settings_applied') {
            const settings = p.thread_settings ?? {};
            ctx.tier = codexTier(settings.service_tier);
            if (settings.reasoning_effort !== undefined) ctx.effort = lower(settings.reasoning_effort);
            if (settings.model) ctx.model = string(settings.model) || ctx.model;
            noteModel(root.tool, ctx.session, ctx.model);
          } else if (r.type === 'event_msg' && p.type === 'task_complete') {
            if (Number.isFinite(eventTime)) addVelocity(root.tool, ctx, eventTime, counts(), { tier: ctx.tier, effort: ctx.effort, turnMs: integer(p.duration_ms), ttftMs: typeof p.time_to_first_token_ms === 'number' ? p.time_to_first_token_ms : undefined }, undefined, wasReplayed(eventTime, recordEnd));
          }
          if (r.type === 'token_usage_record' || p.type === 'token_usage_record') {
            const recordModel = string(p.model) || string(r.model);
            if (recordModel) { ctx.model = recordModel; noteModel(root.tool, ctx.session, ctx.model); }
            if (!ctx.records) {
              ctx.records = true;
              if (!velocityOnly) for (const [key, previous] of Object.entries(tracked!.fallback)) {
                const row = state.hours[key];
                if (row) { for (const k of fields) row[k] = Math.max(0, row[k] - previous[k]); state.pending[key] = true; }
              }
              for (const [key, previous] of Object.entries(tracked!.velocityFallback ?? {})) {
                const row = state.velocity[key];
                if (row && !wasReplayed(Date.parse(previous.hour), recordEnd)) {
                  for (const field of velocityFields) row[field] = Math.max(0, row[field] - previous[field]);
                  for (let i = 0; i < row.hist.length; i++) row.hist[i] = Math.max(0, row.hist[i] - previous.hist[i]);
                  state.velocityPending[key] = true;
                }
              }
              if (tracked!.velocityFallback) ctx.lastReplyAt = tracked!.fallbackLastReplyAt;
              delete tracked!.velocityFallback; delete tracked!.fallbackLastReplyAt;
              tracked!.fallback = {};
            }
            const u = p.usage ?? {}, cached = integer(u.cached_input_tokens), written = integer(u.cache_write_input_tokens);
            const time = typeof r.timestamp === 'string' ? Date.parse(r.timestamp) : NaN, base = Math.max(ctx.lastInputAt ?? -Infinity, ctx.lastReplyAt ?? -Infinity), dur = Number.isFinite(base) ? (time - base) / 1000 : NaN;
            const accepted = add(root.tool, ctx, r.timestamp, JSON.stringify(p.response_id || [p.turn_id ?? null, r.ordinal ?? null]), { requests: 1, freshInput: Math.max(integer(u.input_tokens) - cached - written, 0), cacheRead: cached, cacheWrite: written, output: integer(u.output_tokens) }, tracked, { tier: ctx.tier, effort: ctx.effort, reasoning: integer(u.reasoning_output_tokens), dur }, wasReplayed(time, recordEnd));
            if (accepted) ctx.lastReplyAt = time;
          } else if (p.type === 'token_count' || r.type === 'token_count') {
            const time = typeof r.timestamp === 'string' ? Date.parse(r.timestamp) : NaN;
            if (p.rate_limits && ctx.account !== 'unknown' && Number.isFinite(time)) {
              const rate = p.rate_limits, primary = rate.primary ?? {}, key = root.tool + ':' + ctx.account;
              if (!state.seats[key] || time >= Date.parse(state.seats[key].observedAt)) {
                const resetTime = typeof primary.resets_at === 'number' ? primary.resets_at * 1000 : Date.parse(primary.resets_at);
                state.seats[key] = { tool: root.tool, accountKey: ctx.account, plan: string(rate.plan_type) || null,
                  usedPercent: typeof primary.used_percent === 'number' && Number.isFinite(primary.used_percent) ? primary.used_percent : null,
                  windowMinutes: typeof primary.window_minutes === 'number' ? integer(primary.window_minutes) : null,
                  resetsAt: Number.isFinite(resetTime) && Math.abs(resetTime) < 8.64e15 ? new Date(resetTime).toISOString() : null,
                  creditsBalance: typeof rate.credits?.balance === 'number' || typeof rate.credits?.balance === 'string' ? String(rate.credits.balance).slice(0, 128) : null, observedAt: new Date(time).toISOString() };
                state.metadataPending = true;
                budgetTick();
              }
            }
            const total = p.info?.total_token_usage;
            if (!total || typeof total !== 'object') return;
            const current: Record<string, number> = {};
            for (const k of ['input_tokens', 'cached_input_tokens', 'cache_write_input_tokens', 'output_tokens', 'reasoning_output_tokens', 'total_tokens']) if (Object.hasOwn(total, k)) current[k] = integer(total[k]);
            if (!ctx.records && ctx.previous) {
              let delta: Record<string, number> = {};
              for (const k of Object.keys(current)) delta[k] = current[k] - (ctx.previous[k] ?? 0);
              if (Object.values(delta).some(n => n < 0)) delta = current;
              if (delta.total_tokens > 0) {
                const base = Math.max(ctx.lastInputAt ?? -Infinity, ctx.lastReplyAt ?? -Infinity), dur = Number.isFinite(base) ? (time - base) / 1000 : NaN;
                const accepted = add(root.tool, ctx, r.timestamp, JSON.stringify([file, r.timestamp, current]), { requests: 1, freshInput: Math.max((delta.input_tokens ?? 0) - (delta.cached_input_tokens ?? 0) - (delta.cache_write_input_tokens ?? 0), 0), cacheRead: delta.cached_input_tokens ?? 0, cacheWrite: delta.cache_write_input_tokens ?? 0, output: delta.output_tokens ?? 0 }, tracked, { tier: ctx.tier, effort: ctx.effort, reasoning: delta.reasoning_output_tokens ?? 0, dur }, wasReplayed(time, recordEnd));
                if (accepted) ctx.lastReplyAt = time;
              }
            }
            ctx.previous = current;
          }
        }, Boolean(evidence) && root.tool !== 'grok' && root.tool !== 'antigravity', root.tool === 'grok' ? grokFields : undefined);
        flushStaleAg();
        tracked.offset = result.offset; stats.bytesRead += result.bytes; ledger.note(root.tool, file, result.bytes, from, fresh ? 'new' : reset ? 'reset' : 'append');
        if (velocityOnly) {
          const normal = retainedState.files[file];
          if (!normal || !sameDevice(normal.dev, stat.dev) || normal.ino !== stat.ino || normal.offset < result.offset) {
            const previous = replayProgress[file];
            let start = startHour, end = endHour;
            const windows = (previous && sameDevice(previous.dev, stat.dev) && previous.ino === stat.ino ? previous.windows : []).filter(window => {
              if (window.offset === result.offset && window.start <= end && window.end >= start) { start = Math.min(start, window.start); end = Math.max(end, window.end); return false; }
              return true;
            });
            replayProgress[file] = { dev: stat.dev, ino: stat.ino, windows: [...windows, { start, end, offset: result.offset }] };
          }
        } else if (replayProgress[file]?.windows.every(window => window.offset <= result.offset)) delete replayProgress[file];
        if (evidence) { tracked.evidenceOffset = result.offset; tracked.evidenceContext = evidenceContext; }
        remember(stat.mtimeMs);
        tracked.dev = stat.dev; tracked.ino = stat.ino; tracked.size = stat.size; tracked.mtime = stat.mtimeMs;
        budgetTick();
      } catch (error) {
        if (error instanceof Error && error.message === 'state_capacity') throw error;
        // Gone between the stat and the open: no usage from it was counted yet.
        if ((error as NodeJS.ErrnoException).code === 'ENOENT' && (error as NodeJS.ErrnoException).path === sourcePath) continue;
        throw new Error('source_unreadable');
      }
      finally { cleanup(); }
    }
  }
  let sdk: ReadSummary['sdk'];
  if (!velocityOnly && sources.some(root => root.aggregate && root.tool === 'claude_code')) {
    seen.finish();
    // Journal deltas from a rebuild must recover onto its zeroed baseline,
    // never onto the pre-backfill totals in an older atomic snapshot.
    if (options.backfill) options.sdkReset?.();
    let sourceAccount = 'unknown';
    const capture = new SdkCapture(state, now, startHour, endHour, (session, cwd) => {
      const tag = launches.get(session), account = sourceAccount === 'unknown' || tag ? accounts.resolve(tag?.seat ?? '') : sourceAccount;
      return { account, project: tag?.project ?? projects.hint(cwd, 'claude_code', session).projectHint };
    }, options.sdkJournal, options.backfill, (file, bytes, from) => ledger.note('sdk', file, bytes, from, 'sdk'));
    // Newest folder first: a freshly started brain is read in its first pass.
    const aggregates = sources.filter(root => root.aggregate && root.tool === 'claude_code').map(root => ({ root, at: activity(root.path) })).sort((a, b) => b.at - a.at);
    for (const { root } of aggregates) {
      sourceAccount = claudeAccount(root.path, home, options.env ?? process.env, accounts);
      const captured = capture.root(root.path, since => root.files ?? (options.sdkWalk ? options.sdkWalk.files(root.path, visited, since, home) : files(root.path, visited, since, root.tool, home)));
      stats.files += captured.files; stats.bytesRead += captured.bytes; ledger.visit('sdk', captured.files);
    }
    capture.finish();
    sdk = { ...(options.sdkWalk?.stats() ?? { roots: aggregates.length, dirs: 0, indexed: 0, stat: 0, files: 0, walkMs: 0, swept: false }), readMs: Math.round(capture.readMs) };
    seen = new Seen(state, 'seen', 'seenPacked', cutoff);
  }
  const active = new Set(Object.values(state.hours).map(row => row.tool + ':' + row.sessionKey));
  for (const session of Object.values(state.sessions)) active.add(session.tool + ':' + session.sessionKey);
  projects.loadTags(active);
  // Newly learned identity also repairs open unknown rows without rewinding
  // fixed-root cursors. Zero replacements remove the old cloud account key.
  for (const [key, row] of Object.entries(state.hours)) if (row.tool === 'claude_code' && row.accountKey === 'unknown' && row.requests) {
    const account = resolved.get(row.sessionKey) ?? accounts.resolve(launches.get(row.sessionKey)?.seat ?? '');
    if (account === 'unknown') continue;
    const next = digest(JSON.stringify([row.tool, account, row.model, row.sessionKey, Math.floor(Date.parse(row.hour) / HOUR)]));
    const target = state.hours[next] ??= { ...row, ...counts(), accountKey: account };
    for (const field of fields) { target[field] += row[field]; row[field] = 0; }
    state.pending[next] = state.pending[key] = true;
  }
  if (!velocityOnly) for (const [key, row] of Object.entries(state.velocity)) if (row.tool === 'claude_code' && row.accountKey === 'unknown' && row.replies) {
    const account = resolved.get(row.sessionKey) ?? accounts.resolve(launches.get(row.sessionKey)?.seat ?? '');
    if (account === 'unknown') continue;
    const next = digest(JSON.stringify([row.tool, account, row.model, row.sessionKey, Math.floor(Date.parse(row.hour) / HOUR), row.tier, row.effort]));
    const target = state.velocity[next] ??= { ...row, ...velocityCounts(), accountKey: account };
    for (const field of velocityFields) { target[field] += row[field]; row[field] = 0; }
    for (let i = 0; i < row.hist.length; i++) { target.hist[i] += row.hist[i]; row.hist[i] = 0; }
    state.velocityPending[next] = state.velocityPending[key] = true;
  }
  // Reconcile open model='unknown' rows strictly when the same (tool, sessionKey)
  // has exactly one provable known model across the open state and current pass.
  // Sessions with 0 or >=2 distinct models stay 'unknown' (eco-6hoxj.165.158).
  for (const row of Object.values(state.hours)) if (row.requests) noteModel(row.tool, row.sessionKey, row.model);
  for (const row of Object.values(state.velocity)) if (row.replies || row.turns) noteModel(row.tool, row.sessionKey, row.model);
  const uniqueSessionModel = (tool: Tool, sessionKey: string): string | null => {
    if (!sessionKey || sessionKey === 'unknown') return null;
    const set = knownModels.get(tool + ':' + sessionKey);
    return set && set.size === 1 ? set.values().next().value! : null;
  };
  if (!velocityOnly) for (const [key, row] of Object.entries(state.hours)) if (row.model === 'unknown' && row.requests) {
    const model = uniqueSessionModel(row.tool, row.sessionKey);
    if (!model) continue;
    const next = digest(JSON.stringify([row.tool, row.accountKey, model, row.sessionKey, Math.floor(Date.parse(row.hour) / HOUR)]));
    const target = state.hours[next] ??= { ...row, ...counts(), model };
    for (const field of fields) { target[field] += row[field]; row[field] = 0; }
    for (const tracked of Object.values(state.files)) {
      const fb = tracked.fallback[key];
      if (!fb) continue;
      const dest = tracked.fallback[next] ??= counts();
      for (const field of fields) dest[field] += fb[field];
      delete tracked.fallback[key];
    }
    state.pending[next] = state.pending[key] = true;
  }
  for (const [key, row] of Object.entries(state.velocity)) if (row.model === 'unknown' && (row.replies || row.turns)) {
    const model = uniqueSessionModel(row.tool, row.sessionKey);
    if (!model) continue;
    const effort = row.tool === 'antigravity' && row.effort === 'unknown' ? agEffort(model) : row.effort;
    const next = digest(JSON.stringify([row.tool, row.accountKey, model, row.sessionKey, Math.floor(Date.parse(row.hour) / HOUR), row.tier, effort]));
    const target = state.velocity[next] ??= { ...row, ...velocityCounts(), model, effort };
    for (const field of velocityFields) { target[field] += row[field]; row[field] = 0; }
    for (let i = 0; i < row.hist.length; i++) { target.hist[i] += row.hist[i]; row.hist[i] = 0; }
    if (!velocityOnly) for (const tracked of Object.values(state.files)) {
      const fb = tracked.velocityFallback?.[key];
      if (!fb) continue;
      const dest = tracked.velocityFallback![next] ??= { ...fb, ...velocityCounts(), model, effort };
      for (const field of velocityFields) dest[field] += fb[field];
      for (let i = 0; i < fb.hist.length; i++) dest.hist[i] += fb.hist[i];
      delete tracked.velocityFallback![key];
    }
    state.velocityPending[next] = state.velocityPending[key] = true;
  }
  for (const [key, row] of Object.entries(state.hours)) {
    const sdk = row.tool === 'claude_code' ? launches.get(row.sessionKey) : undefined;
    const tagged = projects.tags.get(row.tool + ':' + row.sessionKey) ?? projects.folderTags.get(row.tool + ':' + row.sessionKey) ?? (sdk?.project ? { project: sdk.project } : undefined);
    if (tagged && (row.projectHint !== tagged.project || row.projectSource !== 'launch_tag')) {
      row.projectHint = tagged.project; row.projectSource = 'launch_tag'; state.pending[key] = true;
    }
  }
  for (const session of Object.values(state.sessions)) {
    const sdk = session.tool === 'claude_code' ? launches.get(session.sessionKey) : undefined;
    const tagged = projects.tags.get(session.tool + ':' + session.sessionKey) ?? projects.folderTags.get(session.tool + ':' + session.sessionKey) ?? (sdk?.project ? { project: sdk.project } : undefined);
    if (tagged && session.projectHint !== tagged.project) { session.projectHint = tagged.project; session.folderLabel = null; state.metadataPending = true; }
  }
  if (since < cutoff) { prune(state, cutoff); for (const ids of [seen, evidenceSeen]) ids?.remove(hour => hour * HOUR < cutoff); }
  // Privacy changes also apply to metadata read from an earlier state.
  for (const session of Object.values(state.sessions)) { if (!config.sendSessionTitles) session.title = null; if (config.sendFolderLabels === false || session.projectHint) session.folderLabel = null; }
  for (const [key, session] of Object.entries(state.sessions)) {
    if (evidence) {
      const collected = state.evidence?.[key];
      const repos = topRepositories(collected?.repos ?? []), branch = collected?.gitBranch ?? null;
      if (session.gitBranch !== branch || JSON.stringify(session.reposTouched) !== JSON.stringify(repos)) state.metadataPending = true;
      session.gitBranch = branch; session.reposTouched = repos;
    } else { delete session.gitBranch; delete session.reposTouched; }
  }
  seen.finish(); evidenceSeen?.finish();
  if (sdkStore(state)) hideSdkMetadata(state);
  state.version = sdkStore(state) ? 4 : 3;
  checkBudget();
  const resultState = velocityOnly ? Object.assign(retainedState, { velocity: state.velocity, velocityPending: state.velocityPending }) : state;
  if (Object.keys(replayProgress).length) resultState.velocityReplays = replayProgress; else delete resultState.velocityReplays;
  const rows = Object.values(resultState.hours);
  for (const [day, , row] of sdkRows(resultState)) for (const hour of sdkHours(day, row)) rows.push(hour);
  rows.sort((a, b) => a.hour < b.hour ? -1 : a.hour > b.hour ? 1 : a.tool < b.tool ? -1 : a.tool > b.tool ? 1 : a.sessionKey < b.sessionKey ? -1 : a.sessionKey > b.sessionKey ? 1 : 0);
  stats.rows = rows.length; stats.milliseconds = performance.now() - started; stats.peakMemoryBytes = peakMemory(); stats.read = ledger.summary(sdk);
  return { state: resultState, rows, stats };
}
