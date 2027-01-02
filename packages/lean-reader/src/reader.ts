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
import { actionCounts, counts, fields, HOUR, WINDOW, SETTLED, MAX_STATE, integer, string, peakMemory, sameDevice, type ActionKind, type Actions, type Config, type Context, type FileState, type Hour, type Options, type ReconciledVelocity, type SessionFallback, type State, type Tool, type Counts, type Stats, type Source, type Velocity, type ReadSummary } from './types.js';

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

const UNICODE_TRIM_RE = /^[\s\u00A0\u1680\u2000-\u200B\u2028\u2029\u202F\u205F\u3000\uFEFF]+|[\s\u00A0\u1680\u2000-\u200B\u2028\u2029\u202F\u205F\u3000\uFEFF]+$/g;
const trimUnicode = (value: string) => value.replace(UNICODE_TRIM_RE, '');
const UNKNOWN_SESSION_SENTINELS = new Set(['unknown', '(unknown)', 'none', 'null', 'n/a']);
const UNKNOWN_MODEL_SENTINELS = new Set(['unknown', '(unknown)', '(unknown model)', '<synthetic>', 'none', 'null', 'n/a']);
const PLACEHOLDER_MODEL_RE = /^model_placeholder(?:$|[_-])/i;
function isValidSessionKey(session: string | undefined): boolean {
  if (!session) return false;
  const lowered = trimUnicode(session).toLowerCase();
  return Boolean(lowered) && !UNKNOWN_SESSION_SENTINELS.has(lowered);
}
function isUnattributedModel(model: string | undefined, tool?: Tool): boolean {
  if (!model) return true;
  const lowered = trimUnicode(model).toLowerCase();
  return !lowered || UNKNOWN_MODEL_SENTINELS.has(lowered) || PLACEHOLDER_MODEL_RE.test(lowered) || (tool !== undefined && isWrongOriginModel(tool, lowered));
}
function capturedModel(tool: Tool, model: string | undefined): string {
  const trimmed = model ? trimUnicode(model) : '';
  if (!trimmed || isWrongOriginModel(tool, trimmed)) return 'unknown';
  return trimmed;
}
function isWrongOriginModel(tool: Tool, model: string): boolean {
  const lowered = trimUnicode(model).toLowerCase();
  if (!lowered) return false;
  if (tool === 'codex') return /^(?:claude|gemini|grok)/.test(lowered);
  if (tool === 'claude_code') return /^(?:gpt-|codex|gemini|grok|o[134](?:$|[-.]))/.test(lowered);
  if (tool === 'grok') return /^(?:claude|gpt-|codex|gemini|o[134](?:$|[-.]))/.test(lowered);
  if (tool === 'antigravity') return /^(?:gpt-|codex|grok|o[134](?:$|[-.]))/.test(lowered);
  return false;
}
function zeroCounts(c: Counts): boolean {
  return fields.every(f => c[f] <= 0);
}
function zeroVelocity(v: Velocity): boolean {
  return velocityFields.every(f => v[f] <= 0) && v.hist.every(n => n <= 0);
}
function copyVelocity(v: Velocity): Velocity {
  return { ...v, hist: [...v.hist] };
}

function prune(state: State, cutoff: number) {
  pruneSdk(state, cutoff);
  for (const [key, row] of Object.entries(state.hours)) if (Date.parse(row.hour) < cutoff && !state.pending[key]) delete state.hours[key];
  for (const [key, row] of Object.entries(state.velocity ?? {})) if (Date.parse(row.hour) < cutoff && !state.velocityPending?.[key]) delete state.velocity[key];
  if (state.pendingAt) {
    for (const key of Object.keys(state.pendingAt)) if (!state.pending[key]) delete state.pendingAt[key];
    if (!Object.keys(state.pendingAt).length) delete state.pendingAt;
  }
  if (state.velocityPendingAt) {
    for (const key of Object.keys(state.velocityPendingAt)) if (!state.velocityPending?.[key]) delete state.velocityPendingAt[key];
    if (!Object.keys(state.velocityPendingAt).length) delete state.velocityPendingAt;
  }
  for (const [fromKey, rec] of Object.entries(state.reconciledHours ?? {})) {
    if (Date.parse(rec.row.hour) < cutoff && !state.pending[fromKey] && !state.pending[rec.toKey]) delete state.reconciledHours![fromKey];
  }
  if (state.reconciledHours && !Object.keys(state.reconciledHours).length) delete state.reconciledHours;
  for (const [fromKey, rec] of Object.entries(state.reconciledVelocity ?? {})) {
    if (Date.parse(rec.row.hour) < cutoff && !state.velocityPending?.[fromKey] && !state.velocityPending?.[rec.toKey]) delete state.reconciledVelocity![fromKey];
  }
  if (state.reconciledVelocity && !Object.keys(state.reconciledVelocity).length) delete state.reconciledVelocity;
  for (const key in state.seen) if (state.seen[key] * HOUR < cutoff) delete state.seen[key];
  for (const key in state.evidenceSeen ?? {}) if (state.evidenceSeen![key] * HOUR < cutoff) delete state.evidenceSeen![key];
  for (const [key, evidence] of Object.entries(state.evidence ?? {})) if (evidence.lastSeen < cutoff && !state.metadataPending) delete state.evidence![key];
  // A plain cursor leaving the window stays as a compact settled entry, kept
  // SETTLED past its last sighting (archives keep their own size+mtime check).
  const hour = (cutoff + WINDOW) / HOUR;
  for (const [file, tracked] of Object.entries(state.files)) {
    for (const key of Object.keys(tracked.fallback)) if (!state.hours[key]) delete tracked.fallback[key];
    for (const key of Object.keys(tracked.velocityFallback ?? {})) if (!state.velocity[key]) delete tracked.velocityFallback![key];
    for (const [fromKey, rec] of Object.entries(tracked.reconciledFallback ?? {})) if (!state.hours[rec.toKey] || !tracked.fallback[rec.toKey]) delete tracked.reconciledFallback![fromKey];
    if (tracked.reconciledFallback && !Object.keys(tracked.reconciledFallback).length) delete tracked.reconciledFallback;
    for (const [fromKey, rec] of Object.entries(tracked.reconciledVelocityFallback ?? {})) if (!state.velocity[rec.toKey] || !tracked.velocityFallback?.[rec.toKey]) delete tracked.reconciledVelocityFallback![fromKey];
    if (tracked.reconciledVelocityFallback && !Object.keys(tracked.reconciledVelocityFallback).length) delete tracked.reconciledVelocityFallback;
    if (tracked.mtime < cutoff && !Object.keys(tracked.fallback).some(k => state.pending[k])) {
      if (!file.endsWith('.jsonl.zst') && tracked.offset >= tracked.size) (state.settled ??= {})[file] = [tracked.dev, tracked.ino, tracked.size, hour];
      delete state.files[file];
    }
  }
  if (state.sessionFallback) {
    for (const [sk, sf] of Object.entries(state.sessionFallback)) {
      for (const key of Object.keys(sf.fallback)) if (!state.hours[key]) delete sf.fallback[key];
      for (const key of Object.keys(sf.velocityFallback ?? {})) if (!state.velocity[key]) delete sf.velocityFallback![key];
      for (const [fromKey, rec] of Object.entries(sf.reconciledFallback ?? {})) if (!state.hours[rec.toKey] || !sf.fallback[rec.toKey]) delete sf.reconciledFallback![fromKey];
      if (sf.reconciledFallback && !Object.keys(sf.reconciledFallback).length) delete sf.reconciledFallback;
      for (const [fromKey, rec] of Object.entries(sf.reconciledVelocityFallback ?? {})) if (!state.velocity[rec.toKey] || !sf.velocityFallback?.[rec.toKey]) delete sf.reconciledVelocityFallback![fromKey];
      if (sf.reconciledVelocityFallback && !Object.keys(sf.reconciledVelocityFallback).length) delete sf.reconciledVelocityFallback;
      if (sf.velocityFallback && !Object.keys(sf.velocityFallback).length) { delete sf.velocityFallback; delete sf.fallbackLastReplyAt; }
      if (!Object.keys(sf.fallback).length && !sf.velocityFallback && !sf.reconciledFallback && !sf.reconciledVelocityFallback) delete state.sessionFallback[sk];
    }
    if (!Object.keys(state.sessionFallback).length) delete state.sessionFallback;
  }
  for (const [file, settled] of Object.entries(state.settled ?? {})) if ((hour - settled[3]) * HOUR > SETTLED) delete state.settled![file];
  if (!state.metadataPending) {
    for (const [key, session] of Object.entries(state.sessions)) if (Date.parse(session.lastSeen) < cutoff) delete state.sessions[key];
    for (const [key, seat] of Object.entries(state.seats)) if (Date.parse(seat.observedAt) < cutoff) delete state.seats[key];
  }
  if (state.sessionModels || state.sessionRecords || state.velocitySessionRecords || state.legacyFallbackFiles || state.legacyCodexSessions || state.legacyExplicitFiles) {
    const liveSessions = new Set<string>();
    for (const row of Object.values(state.hours)) liveSessions.add(row.tool + ':' + row.sessionKey);
    for (const row of Object.values(state.velocity ?? {})) liveSessions.add(row.tool + ':' + row.sessionKey);
    for (const session of Object.values(state.sessions)) liveSessions.add(session.tool + ':' + session.sessionKey);
    for (const rec of Object.values(state.reconciledHours ?? {})) liveSessions.add(rec.row.tool + ':' + rec.row.sessionKey);
    for (const rec of Object.values(state.reconciledVelocity ?? {})) liveSessions.add(rec.row.tool + ':' + rec.row.sessionKey);
    for (const [file, tracked] of Object.entries(state.files)) {
      if (isValidSessionKey(tracked.context.session)) {
        for (const tool of ['codex', 'claude_code', 'grok', 'antigravity'] as const) liveSessions.add(tool + ':' + tracked.context.session);
      }
      for (const savedSession of Object.keys(tracked.context.sessionSaved ?? {})) {
        if (isValidSessionKey(savedSession)) {
          for (const tool of ['codex', 'claude_code', 'grok', 'antigravity'] as const) liveSessions.add(tool + ':' + savedSession);
        }
      }
      for (const tool of ['codex', 'claude_code', 'grok', 'antigravity'] as const) liveSessions.add(tool + ':file:' + file);
    }
    if (state.sessionModels) {
      for (const key of Object.keys(state.sessionModels)) if (!liveSessions.has(key)) delete state.sessionModels[key];
      if (!Object.keys(state.sessionModels).length) delete state.sessionModels;
    }
    if (state.sessionRecords) {
      for (const [key, val] of Object.entries(state.sessionRecords)) {
        if (!liveSessions.has(key)) { delete state.sessionRecords[key]; continue; }
        if (Array.isArray(val)) {
          const kept = val.filter(h => h * HOUR >= cutoff);
          if (kept.length) state.sessionRecords[key] = kept;
          else delete state.sessionRecords[key];
        }
      }
      if (!Object.keys(state.sessionRecords).length) delete state.sessionRecords;
    }
    if (state.velocitySessionRecords) {
      for (const [key, val] of Object.entries(state.velocitySessionRecords)) {
        if (!liveSessions.has(key)) { delete state.velocitySessionRecords[key]; continue; }
        const kept = val.filter(h => h * HOUR >= cutoff);
        if (kept.length) state.velocitySessionRecords[key] = kept;
        else delete state.velocitySessionRecords[key];
      }
      if (!Object.keys(state.velocitySessionRecords).length) delete state.velocitySessionRecords;
    }
    if (state.legacyFallbackFiles) {
      for (const [file, owners] of Object.entries(state.legacyFallbackFiles)) {
        const kept = owners.filter(s => liveSessions.has('codex:' + s));
        if (kept.length) state.legacyFallbackFiles[file] = kept;
        else delete state.legacyFallbackFiles[file];
      }
      if (!Object.keys(state.legacyFallbackFiles).length) delete state.legacyFallbackFiles;
    }
    if (state.legacyCodexSessions) {
      const kept = state.legacyCodexSessions.filter(s => liveSessions.has('codex:' + s));
      if (kept.length) state.legacyCodexSessions = kept;
      else delete state.legacyCodexSessions;
    }
    if (state.legacyExplicitFiles) {
      const kept = state.legacyExplicitFiles.filter(fp =>
        fp === '*'
          ? Boolean(state.legacyCodexSessions?.length)
          : Boolean(state.files[fp] || state.velocityReplays?.[fp]),
      );
      if (kept.length) state.legacyExplicitFiles = kept;
      else delete state.legacyExplicitFiles;
    }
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
  const state = velocityOnly
    ? {
        ...emptyState(),
        velocity: retainedState.velocity ?? {},
        velocityPending: retainedState.velocityPending ?? {},
      }
    : retainedState;
  // States written by the pre-velocity reader remain valid and gain only the
  // additive velocity outbox when this bundle first opens them.
  state.velocity ??= {};
  state.velocityPending ??= {};
  const cutoff = Math.floor((now - WINDOW) / HOUR) * HOUR;
  const REBUILT_KEY = '__velocity_rebuilt__';
  // Preserve historical replay observation timestamps and Lamport clock floor
  // BEFORE expired replay windows are pruned so out-of-window historical
  // velocity backfills never lose their observation timestamps across normal
  // scans or consecutive historical backfills.
  const priorRebuilt = replayProgress[REBUILT_KEY];
  const savedRebuiltPendingAt: Record<string, number> = {};
  for (const [k, ts] of Object.entries(priorRebuilt?.pendingAt ?? {})) {
    if (retainedState.velocityPending?.[k] && typeof ts === 'number' && Number.isFinite(ts)) {
      savedRebuiltPendingAt[k] = ts;
    }
  }
  const savedRebuiltLastObserved =
    typeof priorRebuilt?.lastObservedMs === 'number' && Number.isFinite(priorRebuilt.lastObservedMs)
      ? priorRebuilt.lastObservedMs
      : undefined;
  for (const [file, progress] of Object.entries(replayProgress)) {
    const windows = progress.windows.filter(window => window.end > cutoff);
    if (windows.length) {
      if (progress.reconciled) {
        const kept: Record<string, ReconciledVelocity> = {};
        for (const [fromKey, rec] of Object.entries(progress.reconciled)) {
          const ts = Date.parse(rec.row.hour);
          if (windows.some(window => ts >= window.start && ts < window.end)) kept[fromKey] = rec;
        }
        replayProgress[file] = { ...progress, windows, ...(Object.keys(kept).length ? { reconciled: kept } : { reconciled: undefined }) };
        if (!Object.keys(kept).length) delete replayProgress[file].reconciled;
      } else {
        replayProgress[file] = { ...progress, windows };
      }
    } else {
      delete replayProgress[file];
    }
  }
  const velocityRebuiltWindows = !velocityOnly ? (replayProgress[REBUILT_KEY]?.windows ?? []) : [];
  const wasVelocityRebuilt = (stamp: number) => velocityRebuiltWindows.some(window => stamp >= window.start && stamp < window.end);
  if (!velocityOnly && replayProgress[REBUILT_KEY]) {
    // Synchronize state.reconciledVelocity inside any window rebuilt by a prior
    // velocity-backfill pass with the exact provisional reconciliations that
    // replay produced, so later model B arrivals always retract cleanly while
    // already-ambiguous replays never double-retract.
    for (const [fromKey, rec] of Object.entries(state.reconciledVelocity ?? {})) {
      if (wasVelocityRebuilt(Date.parse(rec.row.hour))) delete state.reconciledVelocity![fromKey];
    }
    for (const [fromKey, rec] of Object.entries(replayProgress[REBUILT_KEY].reconciled ?? {})) {
      if (wasVelocityRebuilt(Date.parse(rec.row.hour))) (state.reconciledVelocity ??= {})[fromKey] = rec;
    }
    if (state.reconciledVelocity && !Object.keys(state.reconciledVelocity).length) delete state.reconciledVelocity;
  }
  if (!velocityOnly) {
    for (const [key, ts] of Object.entries(savedRebuiltPendingAt)) {
      if (state.velocityPending[key]) {
        const cur = state.velocityPendingAt?.[key];
        (state.velocityPendingAt ??= {})[key] = cur !== undefined ? Math.max(cur, ts) : ts;
      }
    }
    if (savedRebuiltLastObserved !== undefined) {
      state.lastObservedMs = state.lastObservedMs !== undefined
        ? Math.max(state.lastObservedMs, savedRebuiltLastObserved)
        : savedRebuiltLastObserved;
    }
  }
  const since = options.since ? Date.parse(options.since) : cutoff;
  const until = options.until ? Date.parse(options.until) : now + HOUR;
  if (!Number.isFinite(since) || !Number.isFinite(until) || since >= until) throw new Error('invalid_window');
  const startHour = Math.floor(since / HOUR) * HOUR, endHour = Math.ceil(until / HOUR) * HOUR;
  const maxHorizon = Math.max(endHour, Math.ceil((now + HOUR) / HOUR) * HOUR);
  const inside = (hour: string) => Date.parse(hour) >= startHour && Date.parse(hour) < endHour;
  const rebuildVelocity = velocityOnly || options.backfill === true;
  const accountMap = velocityOnly ? velocityAccountMap(home, config) : null;
  const stats: Stats = { files: 0, bytesRead: 0, rows: 0, sent: 0, errors: 0, milliseconds: 0, peakMemoryBytes: 0, stateBytes: 0 };
  const ledger = new ReadLedger();
  prune(state, cutoff);
  narrowPacked(state);
  if (velocityOnly) narrowPacked(retainedState);
  let seen = new Seen(state, 'seen', 'seenPacked', cutoff);
  const velocitySeenState: { velocitySeen?: Record<string, number>; velocitySeenPacked?: Record<string, string> } = {
    velocitySeen: {},
    velocitySeenPacked: priorRebuilt?.seenPacked ? { ...priorRebuilt.seenPacked } : {},
  };
  const velocitySeen = new Seen(velocitySeenState, 'velocitySeen', 'velocitySeenPacked', cutoff);
  const addHourToMap = (map: Record<string, number[] | true>, key: string, h: number) => {
    const existing = map[key];
    if (Array.isArray(existing)) {
      if (!existing.includes(h)) { existing.push(h); existing.sort((a, b) => a - b); }
    } else if (existing !== true) {
      map[key] = [h];
    }
  };
  const addHourToNumMap = (map: Record<string, number[]>, key: string, h: number) => {
    const existing = map[key];
    if (existing) {
      if (!existing.includes(h)) { existing.push(h); existing.sort((a, b) => a - b); }
    } else {
      map[key] = [h];
    }
  };
  const retractedVelFallback: Record<string, number> = {};
  for (const [k, h] of Object.entries(priorRebuilt?.retractedFallback ?? {})) {
    const hourMs = h * HOUR;
    if (hourMs >= cutoff && (!rebuildVelocity || hourMs < startHour || hourMs >= endHour)) {
      retractedVelFallback[k] = h;
    }
  }
  const rebuiltSessionRecords: Record<string, number[]> = {};
  if (velocityOnly) {
    for (const [k, hours] of Object.entries(retainedState.velocitySessionRecords ?? {})) {
      for (const h of hours) {
        const hourMs = h * HOUR;
        if (hourMs >= cutoff && (hourMs < startHour || hourMs >= endHour)) addHourToNumMap(rebuiltSessionRecords, k, h);
      }
    }
  }
  for (const [k, hours] of Object.entries(priorRebuilt?.sessionRecords ?? {})) {
    for (const h of hours) {
      const hourMs = h * HOUR;
      if (hourMs >= cutoff && (!rebuildVelocity || hourMs < startHour || hourMs >= endHour)) addHourToNumMap(rebuiltSessionRecords, k, h);
    }
  }
  const rebuiltVelFallback: Record<string, SessionFallback> = {};
  const rebuiltPriorReconciled: Record<string, ReconciledVelocity> = {};
  if (velocityOnly) {
    for (const [fromKey, rec] of Object.entries(priorRebuilt?.reconciled ?? {})) {
      if (!inside(rec.row.hour)) {
        rebuiltPriorReconciled[fromKey] = { ...rec, counts: copyVelocity(rec.counts), row: { ...rec.row } };
      }
    }
  }
  for (const [sk, rsf] of Object.entries(priorRebuilt?.velocityFallback ?? {})) {
    const vf: Record<string, Velocity> = {};
    for (const [k, v] of Object.entries(rsf.velocityFallback ?? {})) {
      if (state.velocity[k] && Date.parse(v.hour) >= cutoff && (!rebuildVelocity || !inside(v.hour))) vf[k] = copyVelocity(v);
    }
    const rvf: Record<string, { toKey: string; counts: Velocity }> = {};
    for (const [fromKey, rec] of Object.entries(rsf.reconciledVelocityFallback ?? {})) {
      if (state.velocity[rec.toKey] && vf[rec.toKey] && Date.parse(rec.counts.hour) >= cutoff && (!rebuildVelocity || !inside(rec.counts.hour))) {
        rvf[fromKey] = { toKey: rec.toKey, counts: copyVelocity(rec.counts) };
      }
    }
    if (Object.keys(vf).length) {
      rebuiltVelFallback[sk] = {
        fallback: {},
        velocityFallback: vf,
        ...(Object.keys(rvf).length ? { reconciledVelocityFallback: rvf } : {}),
        ...(rsf.fallbackLastReplyAt !== undefined ? { fallbackLastReplyAt: rsf.fallbackLastReplyAt } : {}),
      };
    }
  }
  const evidenceSeen = !velocityOnly && config.sendEvidence === true ? new Seen(state, 'evidenceSeen', 'evidenceSeenPacked', cutoff) : null;
  // Bound admission while scanning as well as at atomic save. A large source
  // must stop before its ID/metadata maps can exhaust memory. Sampling avoids
  // serializing state for every reply; the writer enforces the exact ceiling.
  // IDs added this pass count at the packed size they will be saved at.
  const checkBudget = () => {
    const limit = MAX_STATE - seen.pendingBytes - (evidenceSeen?.pendingBytes ?? 0) - velocitySeen.pendingBytes;
    const velocityReplays = Object.keys(replayProgress).length ? replayProgress : undefined;
    stateBytes({ ...state, velocityReplays }, limit);
    if (velocityOnly) stateBytes({ ...retainedState, velocity: state.velocity, velocityPending: state.velocityPending, velocityReplays }, limit);
  };
  let scanObservedAt: number | undefined;
  const replayPendingAt: Record<string, number> = velocityOnly ? { ...savedRebuiltPendingAt } : {};
  const priorObservedMs = [retainedState.lastObservedMs, savedRebuiltLastObserved]
    .filter((v): v is number => typeof v === 'number' && Number.isFinite(v))
    .reduce((max, v) => Math.max(max, v), -Infinity);
  const bumpObserved = () => {
    if (scanObservedAt === undefined) {
      scanObservedAt = Number.isFinite(priorObservedMs) ? Math.max(now, priorObservedMs + 1) : now;
      if (!velocityOnly) state.lastObservedMs = scanObservedAt;
    }
    return scanObservedAt;
  };
  const markPending = (key: string) => {
    state.pending[key] = true;
    (state.pendingAt ??= {})[key] = bumpObserved();
  };
  const markVelocityPending = (key: string) => {
    state.velocityPending[key] = true;
    if (velocityOnly) replayPendingAt[key] = bumpObserved();
    else (state.velocityPendingAt ??= {})[key] = bumpObserved();
  };
  let admissions = 0, aggregate = false;
  // Glob rows are bounded compact tuples; serializing their growing day map
  // after every handful of files creates more garbage than capture itself.
  const budgetTick = () => { if (++admissions % (aggregate ? 4096 : 256) === 0) checkBudget(); };
  // Heal pre-R28 persisted checkpoints that recorded explicit token_usage_record
  // hours inside file.fallback / file.reconciledFallback after context.records
  // became true. Once context.records is true, genuine token_count fallback was
  // already retracted and can never be added again, so any leftover fallback
  // entries on that file are explicit-record pollution that would wrongly erase
  // out-of-window explicit usage during a partial backfill.
  if (!velocityOnly) {
    // Capture exact file->session provenance once when upgrading pre-R34
    // checkpoints (whose token_count seen IDs predated session qualification)
    // so legacy ID deduplication can never match an unrelated replacement session.
    if (state.seenFormat !== 4) {
      if (state.seenFormat === undefined) {
        const legacyOwners: Record<string, string[]> = {};
        let hasEmptyTracked = false;
        for (const [filePath, tracked] of Object.entries(state.files)) {
          if (!Object.keys(tracked.fallback).length) {
            if (!tracked.context.records) hasEmptyTracked = true;
            continue;
          }
          const owners = new Set<string>();
          for (const fk of Object.keys(tracked.fallback)) {
            owners.add(state.hours[fk]?.sessionKey || tracked.context.session || 'unknown');
          }
          if (owners.size) legacyOwners[filePath] = [...owners];
        }
        const preUpgradeUsageSessions = new Set<string>();
        for (const row of Object.values(state.hours)) {
          if (row.tool === 'codex' && row.requests > 0) preUpgradeUsageSessions.add(row.sessionKey);
        }
        if (hasEmptyTracked || (!Object.keys(legacyOwners).length && preUpgradeUsageSessions.size)) {
          if (preUpgradeUsageSessions.size) legacyOwners['*'] = [...preUpgradeUsageSessions];
        }
        if (Object.keys(legacyOwners).length) state.legacyFallbackFiles = legacyOwners;
      }
      const preUpgradeCodexSessions = new Set<string>(state.legacyCodexSessions ?? []);
      for (const row of Object.values(state.hours)) {
        if (row.tool === 'codex' && row.requests > 0) preUpgradeCodexSessions.add(row.sessionKey);
      }
      for (const row of Object.values(state.velocity ?? {})) {
        if (row.tool === 'codex' && (row.replies > 0 || row.turns > 0)) preUpgradeCodexSessions.add(row.sessionKey);
      }
      if (preUpgradeCodexSessions.size) state.legacyCodexSessions = [...preUpgradeCodexSessions];
      const preUpgradeExplicitFiles = new Set<string>(state.legacyExplicitFiles ?? []);
      for (const [fp, tr] of Object.entries(state.files)) {
        if (tr.context.records || Object.values(tr.context.sessionSaved ?? {}).some(s => s.records)) {
          preUpgradeExplicitFiles.add(fp);
        }
      }
      for (const fp of Object.keys(replayProgress)) {
        if (fp !== REBUILT_KEY) preUpgradeExplicitFiles.add(fp);
      }
      if (!preUpgradeExplicitFiles.size && !Object.keys(state.files).length && preUpgradeCodexSessions.size) {
        preUpgradeExplicitFiles.add('*');
      }
      if (preUpgradeExplicitFiles.size) state.legacyExplicitFiles = [...preUpgradeExplicitFiles];
      state.seenFormat = 4;
    }
    // Upgrade legacy R31/R32 boolean `sessionRecords[k] = true` entries into
    // exact UTC hour arrays seeded from all currently live usage/reply hours
    // (never turn-only or provisional fallback rows!) for both named and
    // file-scoped (`file:`) keys BEFORE adding new explicit hours or pruning
    // bounded backfills. When multiple anonymous files exist, seed each file's
    // `lastReplyAt` hour first and assign any earlier explicit anonymous hours
    // with unaccounted requests strictly to anonymous files whose `lastReplyAt`
    // is later than that hour (preserving multi-hour files without leaking
    // accounted hours onto unrelated files).
    if (state.sessionRecords) {
      const fallbackHourKeys = new Set<string>();
      const fallbackVelKeys = new Set<string>();
      for (const owner of [...Object.values(state.files), ...Object.values(state.sessionFallback ?? {})]) {
        for (const fk of Object.keys(owner.fallback)) fallbackHourKeys.add(fk);
        for (const vk of Object.keys(owner.velocityFallback ?? {})) fallbackVelKeys.add(vk);
      }
      const anonFileKeysByTool = new Map<string, Set<string>>();
      const addAnon = (tool: string, fp: string) => {
        let s = anonFileKeysByTool.get(tool);
        if (!s) anonFileKeysByTool.set(tool, s = new Set());
        s.add(fp);
      };
      for (const k of Object.keys(state.sessionRecords)) {
        const idx = k.indexOf(':file:');
        if (idx > 0) addAnon(k.slice(0, idx), k.slice(idx + 6));
      }
      for (const [fp, tr] of Object.entries(state.files)) {
        if (tr.context?.records && !isValidSessionKey(tr.context.session)) addAnon('codex', fp);
      }
      const anonExplicitHourReqs = new Map<string, Map<number, number>>();
      const anonExplicitVelReps = new Map<string, Map<number, number>>();
      for (const [hk, row] of Object.entries(state.hours)) {
        if (fallbackHourKeys.has(hk)) continue;
        if (!isValidSessionKey(row.sessionKey) && row.requests > 0) {
          const h = Math.floor(Date.parse(row.hour) / HOUR);
          if (h * HOUR >= cutoff) {
            let m = anonExplicitHourReqs.get(row.tool);
            if (!m) anonExplicitHourReqs.set(row.tool, m = new Map());
            m.set(h, (m.get(h) ?? 0) + row.requests);
          }
        }
      }
      for (const [vk, row] of Object.entries(state.velocity ?? {})) {
        if (fallbackVelKeys.has(vk)) continue;
        if (!isValidSessionKey(row.sessionKey) && row.replies > 0) {
          const h = Math.floor(Date.parse(row.hour) / HOUR);
          if (h * HOUR >= cutoff) {
            let m = anonExplicitVelReps.get(row.tool);
            if (!m) anonExplicitVelReps.set(row.tool, m = new Map());
            m.set(h, (m.get(h) ?? 0) + row.replies);
          }
        }
      }
      const anonLastHourCounts = new Map<string, Map<number, number>>();
      for (const [tool, fps] of anonFileKeysByTool) {
        const countsByHour = new Map<number, number>();
        for (const fp of fps) {
          const replyAt = state.files[fp]?.context?.lastReplyAt;
          if (typeof replyAt === 'number' && Number.isFinite(replyAt)) {
            const h = Math.floor(replyAt / HOUR);
            if (h * HOUR >= cutoff) countsByHour.set(h, (countsByHour.get(h) ?? 0) + 1);
          }
        }
        anonLastHourCounts.set(tool, countsByHour);
      }
      for (const [k, val] of Object.entries(state.sessionRecords)) {
        if (val !== true) continue;
        const colon = k.indexOf(':');
        const tool = (colon > 0 ? k.slice(0, colon) : '') as Tool;
        const sess = colon > 0 ? k.slice(colon + 1) : '';
        if (!sess) continue;
        const hours = new Set<number>();
        if (sess.startsWith('file:')) {
          const fp = sess.slice(5);
          const anonCount = anonFileKeysByTool.get(tool)?.size ?? 0;
          const hReqs = anonExplicitHourReqs.get(tool);
          const vReps = anonExplicitVelReps.get(tool);
          const allAnonHours = new Set<number>([...(hReqs?.keys() ?? []), ...(vReps?.keys() ?? [])]);
          if (anonCount > 1) {
            const replyAt = state.files[fp]?.context?.lastReplyAt;
            const hLast = typeof replyAt === 'number' && Number.isFinite(replyAt) ? Math.floor(replyAt / HOUR) : undefined;
            if (hLast !== undefined && hLast * HOUR >= cutoff) hours.add(hLast);
            const accountedByHour = anonLastHourCounts.get(tool);
            for (const h of allAnonHours) {
              const total = Math.max(hReqs?.get(h) ?? 0, vReps?.get(h) ?? 0);
              const accounted = accountedByHour?.get(h) ?? 0;
              if (total > accounted && (hLast === undefined || hLast > h)) hours.add(h);
            }
          } else {
            for (const h of allAnonHours) hours.add(h);
          }
        } else {
          for (const [hk, row] of Object.entries(state.hours)) {
            if (fallbackHourKeys.has(hk)) continue;
            if (row.tool === tool && row.sessionKey === sess && row.requests > 0) {
              const h = Math.floor(Date.parse(row.hour) / HOUR);
              if (h * HOUR >= cutoff) hours.add(h);
            }
          }
          for (const [vk, row] of Object.entries(state.velocity ?? {})) {
            if (fallbackVelKeys.has(vk)) continue;
            if (row.tool === tool && row.sessionKey === sess && row.replies > 0) {
              const h = Math.floor(Date.parse(row.hour) / HOUR);
              if (h * HOUR >= cutoff) hours.add(h);
            }
          }
        }
        if (hours.size) state.sessionRecords[k] = [...hours].sort((a, b) => a - b);
      }
    }
    for (const file of Object.values(state.files)) {
      if (file.context?.records) {
        const ownSession = file.context.session;
        const matchesOwn = (sk: string | undefined) => !ownSession || !sk || sk === ownSession;
        for (const k of Object.keys(file.fallback)) {
          if (matchesOwn(state.hours[k]?.sessionKey)) delete file.fallback[k];
        }
        if (file.reconciledFallback) {
          for (const [fk, rec] of Object.entries(file.reconciledFallback)) {
            if (matchesOwn(state.reconciledHours?.[fk]?.row.sessionKey ?? state.hours[rec.toKey]?.sessionKey)) delete file.reconciledFallback[fk];
          }
          if (!Object.keys(file.reconciledFallback).length) delete file.reconciledFallback;
        }
        if (file.velocityFallback) {
          for (const [k, fb] of Object.entries(file.velocityFallback)) {
            if (matchesOwn(fb.sessionKey)) delete file.velocityFallback[k];
          }
          if (!Object.keys(file.velocityFallback).length) { delete file.velocityFallback; delete file.fallbackLastReplyAt; }
        }
        if (file.reconciledVelocityFallback) {
          for (const [fk, rec] of Object.entries(file.reconciledVelocityFallback)) {
            if (matchesOwn(rec.counts.sessionKey)) delete file.reconciledVelocityFallback[fk];
          }
          if (!Object.keys(file.reconciledVelocityFallback).length) delete file.reconciledVelocityFallback;
        }
      }
    }
    // Synchronize rebuilt velocity ownership & explicit-record hours from any
    // prior velocity-only replay into ordinary state BEFORE scanning files so
    // stale pre-replay `velocityFallback` entries never mask extended replay
    // totals or survive across bounded backfills and file replacements.
    if (velocityRebuiltWindows.length || Object.keys(retractedVelFallback).length) {
      const dropRetractedOrRebuilt = (owner: SessionFallback, ownerKeyFor: (tool: Tool, sk: string) => string) => {
        for (const [k, fb] of Object.entries(owner.velocityFallback ?? {})) {
          const rfKey = `${ownerKeyFor(fb.tool, fb.sessionKey)}:${fb.hour}:${k}`;
          const legacyRfKey = `${ownerKeyFor(fb.tool, fb.sessionKey)}:${fb.hour}`;
          if (wasVelocityRebuilt(Date.parse(fb.hour)) || rfKey in retractedVelFallback || legacyRfKey in retractedVelFallback) delete owner.velocityFallback![k];
        }
        if (owner.velocityFallback && !Object.keys(owner.velocityFallback).length) {
          delete owner.velocityFallback;
          delete owner.fallbackLastReplyAt;
        }
        for (const [fromKey, rec] of Object.entries(owner.reconciledVelocityFallback ?? {})) {
          const rfKeyFrom = `${ownerKeyFor(rec.counts.tool, rec.counts.sessionKey)}:${rec.counts.hour}:${fromKey}`;
          const rfKeyTo = `${ownerKeyFor(rec.counts.tool, rec.counts.sessionKey)}:${rec.counts.hour}:${rec.toKey}`;
          const legacyRfKey = `${ownerKeyFor(rec.counts.tool, rec.counts.sessionKey)}:${rec.counts.hour}`;
          if (wasVelocityRebuilt(Date.parse(rec.counts.hour)) || rfKeyFrom in retractedVelFallback || rfKeyTo in retractedVelFallback || legacyRfKey in retractedVelFallback) delete owner.reconciledVelocityFallback![fromKey];
        }
        if (owner.reconciledVelocityFallback && !Object.keys(owner.reconciledVelocityFallback).length) {
          delete owner.reconciledVelocityFallback;
        }
      };
      for (const [filePath, f] of Object.entries(state.files)) {
        dropRetractedOrRebuilt(f, (tool, sk) => isValidSessionKey(sk) ? `${tool}:${sk}` : `${tool}:file:${filePath}`);
      }
      for (const [sk, sf] of Object.entries(state.sessionFallback ?? {})) {
        dropRetractedOrRebuilt(sf, () => sk);
      }
      if (state.reconciledVelocity && Object.keys(retractedVelFallback).length) {
        for (const [fromKey, rec] of Object.entries(state.reconciledVelocity)) {
          const base = `${rec.row.tool}:${rec.row.sessionKey}:${rec.row.hour}`;
          if (`${base}:${fromKey}` in retractedVelFallback || `${base}:${rec.toKey}` in retractedVelFallback || base in retractedVelFallback) {
            delete state.reconciledVelocity[fromKey];
          }
        }
        if (!Object.keys(state.reconciledVelocity).length) delete state.reconciledVelocity;
      }
      for (const [sk, rsf] of Object.entries(rebuiltVelFallback)) {
        for (const [k, v] of Object.entries(rsf.velocityFallback ?? {})) {
          const live = state.velocity[k];
          if (!live || (!live.replies && !live.turns)) continue;
          if (options.backfill && inside(v.hour)) continue;
          const dest = (state.sessionFallback ??= {})[sk] ??= { fallback: {} };
          const cur = (dest.velocityFallback ??= {})[k];
          if (cur) {
            for (const f of velocityFields) cur[f] += v[f];
            for (let i = 0; i < v.hist.length; i++) cur.hist[i] += v.hist[i];
          } else {
            dest.velocityFallback[k] = copyVelocity(v);
          }
          if (dest.fallbackLastReplyAt === undefined && rsf.fallbackLastReplyAt !== undefined) {
            dest.fallbackLastReplyAt = rsf.fallbackLastReplyAt;
          }
        }
        for (const [fromKey, rec] of Object.entries(rsf.reconciledVelocityFallback ?? {})) {
          if (options.backfill && inside(rec.counts.hour)) continue;
          const dest = state.sessionFallback?.[sk];
          if (dest?.velocityFallback?.[rec.toKey]) {
            (dest.reconciledVelocityFallback ??= {})[fromKey] = { toKey: rec.toKey, counts: copyVelocity(rec.counts) };
          }
        }
        delete rebuiltVelFallback[sk];
      }
      if (state.sessionFallback) {
        for (const [sk, sf] of Object.entries(state.sessionFallback)) {
          if (!Object.keys(sf.fallback).length && !sf.velocityFallback && !sf.reconciledFallback && !sf.reconciledVelocityFallback) {
            delete state.sessionFallback[sk];
          }
        }
        if (!Object.keys(state.sessionFallback).length) delete state.sessionFallback;
      }
      if (velocityRebuiltWindows.length && state.velocitySessionRecords) {
        for (const [k, hours] of Object.entries(state.velocitySessionRecords)) {
          const kept = hours.filter(h => !wasVelocityRebuilt(h * HOUR));
          if (kept.length) state.velocitySessionRecords[k] = kept;
          else delete state.velocitySessionRecords[k];
        }
        if (!Object.keys(state.velocitySessionRecords).length) delete state.velocitySessionRecords;
      }
    }
    for (const [k, hours] of Object.entries(rebuiltSessionRecords)) {
      for (const h of hours) {
        if (options.backfill && h * HOUR >= startHour && h * HOUR < endHour) continue;
        addHourToNumMap(state.velocitySessionRecords ??= {}, k, h);
      }
      delete rebuiltSessionRecords[k];
    }
  }
  const fallbackOwners = (): SessionFallback[] => [
    ...Object.values(state.files),
    ...Object.values(state.sessionFallback ?? {}),
    ...Object.values(rebuiltVelFallback),
  ];
  const realSession = (session: string | undefined): string =>
    isValidSessionKey(session) ? session! : '';
  const sessionRecordKey = (tool: Tool, session: string, filePath: string) =>
    realSession(session) ? `${tool}:${session}` : `${tool}:file:${filePath}`;
  const hasExplicitOutsideWindow = (tool: Tool, session: string): boolean => {
    if (!session) return false;
    for (const row of Object.values(retainedState.hours)) {
      if (row.tool === tool && row.sessionKey === session && row.requests > 0 && !inside(row.hour)) return true;
    }
    for (const row of Object.values(retainedState.velocity ?? {})) {
      if (row.tool === tool && row.sessionKey === session && row.replies > 0 && !inside(row.hour)) return true;
    }
    return false;
  };
  const stashTrackedFallback = (src: FileState, tool: Tool, fallbackSession: string, filePath: string) => {
    const ensure = (sk: string): SessionFallback =>
      (state.sessionFallback ??= {})[sessionRecordKey(tool, sk, filePath)] ??= { fallback: {} };
    for (const [k, v] of Object.entries(src.fallback)) {
      const sk = state.hours[k]?.sessionKey || fallbackSession || '';
      const dest = ensure(sk).fallback[k] ??= counts();
      for (const f of fields) dest[f] += v[f];
    }
    for (const [k, v] of Object.entries(src.velocityFallback ?? {})) {
      const sk = v.sessionKey || fallbackSession || '';
      const sf = ensure(sk);
      const dest = (sf.velocityFallback ??= {})[k] ??= { ...v, ...velocityCounts() };
      for (const f of velocityFields) dest[f] += v[f];
      for (let i = 0; i < v.hist.length; i++) dest.hist[i] += v.hist[i];
      if (sf.fallbackLastReplyAt === undefined && src.fallbackLastReplyAt !== undefined) {
        sf.fallbackLastReplyAt = src.fallbackLastReplyAt;
      }
    }
    for (const [fromKey, recFb] of Object.entries(src.reconciledFallback ?? {})) {
      const sk = state.reconciledHours?.[fromKey]?.row.sessionKey || state.hours[recFb.toKey]?.sessionKey || fallbackSession || '';
      const sf = ensure(sk);
      const dest = (sf.reconciledFallback ??= {})[fromKey];
      if (dest && dest.toKey === recFb.toKey) {
        for (const f of fields) dest.counts[f] += recFb.counts[f];
      } else {
        sf.reconciledFallback[fromKey] = { toKey: recFb.toKey, counts: { ...recFb.counts } };
      }
    }
    for (const [fromKey, recFb] of Object.entries(src.reconciledVelocityFallback ?? {})) {
      const sk = recFb.counts.sessionKey || fallbackSession || '';
      const sf = ensure(sk);
      const dest = (sf.reconciledVelocityFallback ??= {})[fromKey];
      if (dest && dest.toKey === recFb.toKey) {
        for (const f of velocityFields) dest.counts[f] += recFb.counts[f];
        for (let i = 0; i < recFb.counts.hist.length; i++) dest.counts.hist[i] += recFb.counts.hist[i];
      } else {
        sf.reconciledVelocityFallback[fromKey] = { toKey: recFb.toKey, counts: copyVelocity(recFb.counts) };
      }
    }
    src.fallback = {};
    delete src.velocityFallback;
    delete src.reconciledFallback;
    delete src.reconciledVelocityFallback;
    delete src.fallbackLastReplyAt;
  };
  if (options.backfill && !velocityOnly) {
    // A bounded SDK rebuild continues through ordinary run passes. Old full
    // cursors/watermarks must not conceal files beyond this pass's budget.
    delete state.sdkFiles; delete state.sdkRoots;
    // Zero rows act as replacement tombstones if a corrected source no longer
    // contains a formerly counted hour. Never leave a stale cloud total behind.
    for (const [key, row] of Object.entries(state.hours)) if (inside(row.hour)) { Object.assign(row, counts()); markPending(key); }
    seen.remove(hour => hour * HOUR >= startHour && hour * HOUR < endHour);
    for (const owner of fallbackOwners()) {
      for (const key of Object.keys(owner.fallback)) if (state.hours[key] && inside(state.hours[key].hour)) delete owner.fallback[key];
      for (const [key, row] of Object.entries(owner.velocityFallback ?? {})) if (inside(row.hour)) delete owner.velocityFallback![key];
      if (owner.velocityFallback && !Object.keys(owner.velocityFallback).length) { delete owner.velocityFallback; delete owner.fallbackLastReplyAt; }
      for (const [fromKey, rec] of Object.entries(owner.reconciledFallback ?? {})) if (state.hours[rec.toKey] && inside(state.hours[rec.toKey].hour)) delete owner.reconciledFallback![fromKey];
      if (owner.reconciledFallback && !Object.keys(owner.reconciledFallback).length) delete owner.reconciledFallback;
      for (const [fromKey, rec] of Object.entries(owner.reconciledVelocityFallback ?? {})) if (inside(rec.counts.hour)) delete owner.reconciledVelocityFallback![fromKey];
      if (owner.reconciledVelocityFallback && !Object.keys(owner.reconciledVelocityFallback).length) delete owner.reconciledVelocityFallback;
    }
    if (state.sessionFallback) {
      for (const [sk, sf] of Object.entries(state.sessionFallback)) {
        if (!Object.keys(sf.fallback).length && !sf.velocityFallback && !sf.reconciledFallback && !sf.reconciledVelocityFallback) delete state.sessionFallback[sk];
      }
      if (!Object.keys(state.sessionFallback).length) delete state.sessionFallback;
    }
    for (const [fromKey, rec] of Object.entries(state.reconciledHours ?? {})) if (inside(rec.row.hour)) delete state.reconciledHours![fromKey];
    if (state.reconciledHours && !Object.keys(state.reconciledHours).length) delete state.reconciledHours;
    for (const [fromKey, rec] of Object.entries(state.reconciledVelocity ?? {})) if (inside(rec.row.hour)) delete state.reconciledVelocity![fromKey];
    if (state.reconciledVelocity && !Object.keys(state.reconciledVelocity).length) delete state.reconciledVelocity;
    if (state.sessionRecords) {
      for (const [k, val] of Object.entries(state.sessionRecords)) {
        if (Array.isArray(val)) {
          const kept = val.filter(h => h * HOUR < startHour || h * HOUR >= endHour);
          if (kept.length) state.sessionRecords[k] = kept;
          else delete state.sessionRecords[k];
        } else {
          const colon = k.indexOf(':');
          const tool = (colon > 0 ? k.slice(0, colon) : '') as Tool;
          const sess = colon > 0 ? k.slice(colon + 1) : '';
          if (!sess || sess.startsWith('file:') || !hasExplicitOutsideWindow(tool, sess)) delete state.sessionRecords[k];
        }
      }
      if (!Object.keys(state.sessionRecords).length) delete state.sessionRecords;
    }
    if (state.velocitySessionRecords) {
      for (const [k, val] of Object.entries(state.velocitySessionRecords)) {
        const kept = val.filter(h => h * HOUR < startHour || h * HOUR >= endHour);
        if (kept.length) state.velocitySessionRecords[k] = kept;
        else delete state.velocitySessionRecords[k];
      }
      if (!Object.keys(state.velocitySessionRecords).length) delete state.velocitySessionRecords;
    }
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
    velocitySeen.remove(hour => hour * HOUR >= startHour && hour * HOUR < endHour);
    for (const [key, row] of Object.entries(state.velocity)) if (inside(row.hour)) {
      Object.assign(row, velocityCounts()); markVelocityPending(key);
    }
  }
  const projects = new Projects(home), visited = new Set<string>(), visitedFiles = new Set<string>();
  const accounts = new Accounts(home, options.env ?? process.env), launches = sdkLaunches(home, startHour);
  const resolved = new Map<string, string>();
  const knownModels = new Map<string, Set<string>>();
  for (const [key, models] of Object.entries(retainedState.sessionModels ?? {})) {
    const colon = key.indexOf(':');
    if (colon <= 0) {
      if (!velocityOnly && state.sessionModels) delete state.sessionModels[key];
      continue;
    }
    const tool = key.slice(0, colon) as Tool;
    const session = key.slice(colon + 1);
    if (!isValidSessionKey(session)) {
      if (!velocityOnly && state.sessionModels) delete state.sessionModels[key];
      continue;
    }
    const set = new Set<string>();
    for (const model of models) {
      if (!isUnattributedModel(model) && !isWrongOriginModel(tool, model) && set.size < 2) set.add(trimUnicode(model));
    }
    if (set.size) {
      knownModels.set(key, set);
      if (!velocityOnly && state.sessionModels) state.sessionModels[key] = [...set];
    } else if (!velocityOnly && state.sessionModels) {
      delete state.sessionModels[key];
    }
  }
  if (!velocityOnly && state.sessionModels && !Object.keys(state.sessionModels).length) delete state.sessionModels;
  const noteModel = (tool: Tool, session: string, model: string) => {
    if (!isValidSessionKey(session) || isUnattributedModel(model) || isWrongOriginModel(tool, model)) return;
    const normalized = trimUnicode(model);
    const key = tool + ':' + session;
    let set = knownModels.get(key);
    if (!set) knownModels.set(key, set = new Set());
    if (set.size < 2 && !set.has(normalized)) {
      set.add(normalized);
      if (!velocityOnly) {
        const persisted = (state.sessionModels ??= {})[key] ??= [];
        if (persisted.length < 2 && !persisted.includes(normalized)) persisted.push(normalized);
      }
    } else if (!velocityOnly && set.has(normalized)) {
      const persisted = (state.sessionModels ??= {})[key] ??= [];
      if (persisted.length < 2 && !persisted.includes(normalized)) persisted.push(normalized);
    }
  };
  const uniqueSessionModel = (tool: Tool, sessionKey: string): string | null => {
    if (!isValidSessionKey(sessionKey)) return null;
    const set = knownModels.get(tool + ':' + sessionKey);
    return set && set.size === 1 ? set.values().next().value! : null;
  };
  if (!velocityOnly) { accounts.save(); refreshSdk(state, launches, accounts); }
  const evidence = evidenceSeen ? new Evidence(home, state, evidenceSeen, startHour, endHour, budgetTick) : null;
  const markAction = (ctx: Context, name: unknown, tool?: Tool) => {
    if (!ctx.actions) ctx.actions = actionCounts();
    const kind = actionKind(name); ctx.actions[kind]++;
    const session = tool && ctx.session ? state.sessions[digest(tool + ':' + ctx.session)] : undefined;
    if (session) { if (!session.actions) session.actions = actionCounts(); session.actions[kind]++; state.metadataPending = true; }
  };
  let onOutOfWindow: (() => void) | null = null;
  const addVelocity = (tool: Tool, ctx: Context, stamp: number, tokens: Counts, meta?: { tier?: string; effort?: string; reasoning?: number; dur?: number; turnMs?: number; ttftMs?: number }, fallback?: FileState, alreadyReplayed = false) => {
    if (!Number.isFinite(stamp) || stamp < startHour || stamp >= endHour || ctx.model === '<synthetic>') {
      if (Number.isFinite(stamp) && ctx.model !== '<synthetic>' && (stamp < startHour || stamp >= endHour)) onOutOfWindow?.();
      return;
    }
    const hour = Math.floor(stamp / HOUR), tier = lower(meta?.tier ?? ctx.tier, tool === 'codex' ? 'standard' : 'unknown'), effort = lower(meta?.effort ?? ctx.effort);
    const sessionKey = ctx.session || 'unknown', model = capturedModel(tool, ctx.model);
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
    if (fallback && before && !alreadyReplayed) {
      if (!fallback.velocityFallback) { fallback.velocityFallback = {}; fallback.fallbackLastReplyAt = ctx.lastReplyAt; }
      const own = fallback.velocityFallback[key] ??= { ...row, ...velocityCounts() };
      for (const field of velocityFields) own[field] += row[field] - before[field];
      for (let i = 0; i < row.hist.length; i++) own.hist[i] += row.hist[i] - before.hist[i];
    }
    if (!alreadyReplayed) markVelocityPending(key);
    budgetTick();
    // A prior replay may already have uploaded this same source under the
    // current profile account. Replace that stale key with a zero row while
    // writing the corrected historical account row above. This is still a
    // velocity-only upload and keeps the additive table self-correcting.
    if (!alreadyReplayed && accountMap && account !== ctx.account) {
      const staleKey = digest(JSON.stringify([tool, ctx.account, model, sessionKey, hour, tier, effort]));
      const stale = state.velocity[staleKey] ??= { ...velocityCounts(), hour: new Date(hour * HOUR).toISOString(), tool, accountKey: ctx.account, model, sessionKey, tier, effort };
      stale.tier = tier; stale.effort = effort; markVelocityPending(staleKey); budgetTick();
    }
  };
  const addSessionMetadata = (ctx: Context, summary: import('./types.js').Session) => {
    if (ctx.parentSessionKey !== undefined && summary.parentSessionKey !== ctx.parentSessionKey) { summary.parentSessionKey = ctx.parentSessionKey; state.metadataPending = true; }
    if (ctx.entrypoint !== undefined && summary.entrypoint !== ctx.entrypoint) { summary.entrypoint = ctx.entrypoint; state.metadataPending = true; }
    if (summary.tool !== 'claude_code' && ctx.actions && JSON.stringify(summary.actions ?? null) !== JSON.stringify(ctx.actions)) { summary.actions = { ...ctx.actions }; state.metadataPending = true; }
  };
  const add = (tool: Tool, ctx: Context, stamp: unknown, id: string | null, tokens: Counts, file?: FileState, meta?: { tier?: string; effort?: string; reasoning?: number; dur?: number }, alreadyReplayed = false) => {
    const time = typeof stamp === 'string' ? Date.parse(stamp) : NaN;
    if (!Number.isFinite(time) || time < startHour || time >= endHour) {
      if (Number.isFinite(time)) onOutOfWindow?.();
      return false;
    }
    const hour = Math.floor(time / HOUR);
    let seenKey: string | null = null;
    if (id !== null) {
      seenKey = digest(tool + ':' + id);
      const deduped = velocityOnly ? velocitySeen.has(seenKey) : seen.has(seenKey);
      if (deduped) return false;
      if (velocityOnly) velocitySeen.add(seenKey, hour); else seen.add(seenKey, hour);
    }
    budgetTick();
    if (ctx.model === '<synthetic>') return false;
    const sessionKey = ctx.session || 'unknown', model = capturedModel(tool, ctx.model);
    noteModel(tool, sessionKey, model);
    const tag = tool === 'claude_code' ? launches.get(sessionKey) : undefined;
    if (tool === 'claude_code' && (ctx.account === 'unknown' || (aggregate && tag))) ctx.account = accounts.resolve(tag?.seat ?? '');
    const hint = tag?.project ? { projectHint: tag.project, projectSource: 'launch_tag' as const, folderLabel: null } : projects.hint(ctx.cwd, tool, sessionKey);
    if (aggregate && !velocityOnly) {
      addSdk(state, sessionKey, ctx.account, hint.projectHint, model, time, tokens);
      return true;
    }
    if (!velocityOnly) {
      const key = digest(JSON.stringify([tool, ctx.account, model, sessionKey, hour]));
      const row = state.hours[key] ??= { ...counts(), hour: new Date(hour * HOUR).toISOString(), tool, accountKey: ctx.account, model, sessionKey, projectHint: hint.projectHint, projectSource: hint.projectSource };
      row.projectHint = hint.projectHint; row.projectSource = hint.projectSource;
      for (const k of fields) row[k] = Math.min(Number.MAX_SAFE_INTEGER, row[k] + tokens[k]);
      markPending(key);
      if (file && !ctx.records) { const own = file.fallback[key] ??= counts(); for (const k of fields) own[k] += tokens[k]; }
      const sessionId = digest(tool + ':' + sessionKey), when = new Date(time).toISOString();
      const summary = state.sessions[sessionId] ??= { tool, sessionKey, title: null, folderLabel: null, projectHint: null, firstSeen: when, lastSeen: when };
      if (when < summary.firstSeen) summary.firstSeen = when;
      if (when >= summary.lastSeen) { summary.lastSeen = when; summary.projectHint = hint.projectHint; summary.folderLabel = config.sendFolderLabels === false ? null : hint.folderLabel; }
      summary.title = config.sendSessionTitles ? ctx.title : null;
      addSessionMetadata(ctx, summary);
      state.metadataPending = true;
    }
    const velocityAlreadyCounted = alreadyReplayed || (!velocityOnly && seenKey !== null && velocitySeen.has(seenKey));
    addVelocity(tool, ctx, time, tokens, meta, file && !ctx.records ? file : undefined, velocityAlreadyCounted);
    return true;
  };
  const discoveredSources = options.discovered ?? roots(home, options.env ?? process.env, config);
  // Archived Codex rollouts are only needed for the explicit velocity replay;
  // keeping them out of ordinary passes preserves the incremental footprint.
  // Velocity replay is the only mode that admits immutable archived Codex
  // rollouts. Ordinary passes must never decode a new .jsonl.zst file: doing
  // so turns the five-second incremental pass into a historical full scan.
  const sources: Source[] = velocityOnly ? archivedSources(discoveredSources) : discoveredSources;
  const velFallbackSeenIds = new Map<string, Set<string>>();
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
      // from appended replies or from hours already synchronized via replay.
      const unrebuiltLegacyFallback = !velocityOnly && tracked && !reset && !options.backfill
        && !tracked.context.records && !tracked.velocityFallback
        && Object.keys(tracked.fallback).some(k => !state.hours[k] || !wasVelocityRebuilt(Date.parse(state.hours[k].hour)));
      if (unrebuiltLegacyFallback) {
        let earliest = startHour;
        for (const key of Object.keys(tracked!.fallback)) earliest = Math.min(earliest, state.hours[key] ? Date.parse(state.hours[key].hour) : startHour);
        const seedModels = retainedState.sessionModels
          ? Object.fromEntries(Object.entries(retainedState.sessionModels).map(([k, v]) => [k, [...v]]))
          : undefined;
        const recovered = scanSource(
          {
            ...options,
            state: { ...emptyState(), ...(seedModels ? { sessionModels: seedModels } : {}) },
            config: { ...config, sendEvidence: false },
            velocityOnly: false,
            command: undefined,
            since: new Date(earliest).toISOString(),
            discovered: [{ tool: root.tool, path: root.path, files: [{ file, stat }] }],
          },
          { file, end: tracked!.offset },
        );
        ledger.note(root.tool, file, recovered.stats.bytesRead, 0, 'replay');
        const keptFb: Record<string, Velocity> = {};
        for (const [k, fb] of Object.entries(recovered.state.files[file]?.velocityFallback ?? {})) {
          if (!wasVelocityRebuilt(Date.parse(fb.hour))) keptFb[k] = fb;
        }
        tracked!.velocityFallback = keptFb;
        tracked!.fallbackLastReplyAt = recovered.state.files[file]?.fallbackLastReplyAt;
      }
      const fresh = !tracked;
      const isBoundedBackfill = options.backfill === true && !velocityOnly;
      // On any file reset (inode change, empty truncation, or replacement),
      // immediately preserve existing fallback ownership in `state.sessionFallback`
      // keyed by each entry's own session so empty resets and path reuse never
      // orphan or misattribute fallback counters across sessions.
      if (!velocityOnly && tracked && reset && !aggregate) {
        if (
          Object.keys(tracked.fallback).length
          || Object.keys(tracked.velocityFallback ?? {}).length
          || Object.keys(tracked.reconciledFallback ?? {}).length
          || Object.keys(tracked.reconciledVelocityFallback ?? {}).length
        ) {
          stashTrackedFallback(tracked, root.tool, tracked.context.session, file);
        }
      }
      const cloneSaved = (saved: Context['sessionSaved']): Context['sessionSaved'] =>
        saved
          ? Object.fromEntries(Object.entries(saved).map(([k, v]) => [k, {
              ...v,
              ...(v.previous ? { previous: { ...v.previous } } : {}),
              ...(v.actions ? { actions: { ...v.actions } } : {}),
              ...(v.ancestorHeaders ? { ancestorHeaders: [...v.ancestorHeaders] } : {}),
            }]))
          : undefined;
      const cloneContext = (c: Context): Context => ({
        ...c,
        ...(c.previous ? { previous: { ...c.previous } } : {}),
        ...(c.actions ? { actions: { ...c.actions } } : {}),
        ...(c.ancestorHeaders ? { ancestorHeaders: [...c.ancestorHeaders] } : {}),
        ...(c.pendingAg ? { pendingAg: { ...c.pendingAg, tokens: { ...c.pendingAg.tokens } } } : {}),
        ...(c.sessionSaved ? { sessionSaved: cloneSaved(c.sessionSaved) } : {}),
      });
      const priorTracked: FileState | undefined =
        isBoundedBackfill && tracked && !reset && !aggregate
          ? {
              ...tracked,
              context: cloneContext(tracked.context),
              ...(tracked.evidenceContext ? { evidenceContext: { ...tracked.evidenceContext } } : {}),
              fallback: Object.fromEntries(Object.entries(tracked.fallback).map(([k, v]) => [k, { ...v }])),
              ...(tracked.velocityFallback
                ? { velocityFallback: Object.fromEntries(Object.entries(tracked.velocityFallback).map(([k, v]) => [k, copyVelocity(v)])) }
                : {}),
              ...(tracked.reconciledFallback
                ? { reconciledFallback: Object.fromEntries(Object.entries(tracked.reconciledFallback).map(([k, v]) => [k, { toKey: v.toKey, counts: { ...v.counts } }])) }
                : {}),
              ...(tracked.reconciledVelocityFallback
                ? { reconciledVelocityFallback: Object.fromEntries(Object.entries(tracked.reconciledVelocityFallback).map(([k, v]) => [k, { toKey: v.toKey, counts: copyVelocity(v.counts) }])) }
                : {}),
            }
          : undefined;
      if (!tracked) { tracked = { dev: stat.dev, ino: stat.ino, size: stat.size, offset: 0, mtime: stat.mtimeMs, context: context(getAccount()), fallback: {} }; if (!aggregate) state.files[file] = tracked; budgetTick(); }
      if (reset || isBoundedBackfill || velocityOnly) {
        tracked.offset = 0; tracked.context = context(getAccount());
        // During a bounded backfill, isolate in-window fallback bookkeeping
        // from preserved out-of-window fallback entries in `priorTracked` and
        // `state.sessionFallback` so an explicit record seen during the backfill
        // never withdraws out-of-window fallback whose replacement lies outside
        // `[startHour, endHour)`.
        if (isBoundedBackfill) {
          tracked.fallback = {};
          delete tracked.velocityFallback;
          delete tracked.reconciledFallback;
          delete tracked.reconciledVelocityFallback;
          delete tracked.fallbackLastReplyAt;
        }
      }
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
        let sawOutOfWindow = false;
        onOutOfWindow = isBoundedBackfill ? () => { sawOutOfWindow = true; } : null;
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
        const fileExplicitSessions = new Set<string>();
        const priorHourReqs = new Map<string, number>();
        const priorHourOut = new Map<string, number>();
        const priorVelReps = new Map<string, number>();
        const priorVelOut = new Map<string, number>();
        const priorVelTurns = new Map<string, number>();
        const seenReqsInPass = new Map<string, number>();
        const seenOutInPass = new Map<string, number>();
        const seenVelRepsInPass = new Map<string, number>();
        const seenVelOutInPass = new Map<string, number>();
        const seenVelTurnsInPass = new Map<string, number>();
        const fileInLegacyExplicit = !velocityOnly && Boolean(
          state.legacyExplicitFiles?.includes(file) || state.legacyExplicitFiles?.includes('*'),
        );
        let lastMetaSession = '';
        let futureStopOffset: number | null = null;
        let futureStopCtx: Context | null = null;
        let futureStopEvidenceCtx: import('./types.js').EvidenceContext | undefined;
        const priorHighWater = reset ? 0 : Math.max(from, tracked.size);
        const noteFutureStop = (recordStart: number) => {
          if (futureStopOffset === null) {
            futureStopOffset = recordStart;
            futureStopCtx = cloneContext(ctx);
            futureStopEvidenceCtx = evidence ? { ...evidenceContext } : undefined;
          }
        };
        const retractLegacyHourRow = (tool: Tool, oldSession: string, hourNum: number, tokens: Counts, expectedModel: string, expectedAccount: string): boolean => {
          let bestKey: string | null = null, bestScore = -1;
          for (const [k, row] of Object.entries(state.hours)) {
            if (row.tool !== tool || row.sessionKey !== oldSession || Math.floor(Date.parse(row.hour) / HOUR) !== hourNum) continue;
            if (row.requests < tokens.requests || row.freshInput < tokens.freshInput || row.cacheRead < tokens.cacheRead || row.cacheWrite < tokens.cacheWrite || row.output < tokens.output) continue;
            const score = (row.model === expectedModel ? 4 : 0) + (row.accountKey === expectedAccount ? 2 : 0) + (row.requests === tokens.requests && row.output === tokens.output ? 1 : 0);
            if (score > bestScore) { bestScore = score; bestKey = k; }
          }
          if (!bestKey) return false;
          const row = state.hours[bestKey];
          for (const f of fields) row[f] = Math.max(0, row[f] - tokens[f]);
          markPending(bestKey);
          if (state.reconciledHours) {
            for (const [fk, rec] of Object.entries(state.reconciledHours)) {
              if (rec.toKey !== bestKey) continue;
              for (const f of fields) rec.counts[f] = Math.max(0, rec.counts[f] - tokens[f]);
              if (zeroCounts(rec.counts)) delete state.reconciledHours[fk];
            }
            if (!Object.keys(state.reconciledHours).length) delete state.reconciledHours;
          }
          return true;
        };
        const retractLegacyVelRow = (
          tool: Tool, oldSession: string, hourNum: number, tokens: Counts, reasoning: number, dur: number,
          expectedModel: string, expectedAccount: string, expectedTier: string | undefined, expectedEffort: string | undefined,
        ): boolean => {
          const normTier = lower(expectedTier, tool === 'codex' ? 'standard' : 'unknown');
          const normEffort = lower(expectedEffort);
          let bestKey: string | null = null, bestScore = -1;
          for (const [k, row] of Object.entries(state.velocity)) {
            if (row.tool !== tool || row.sessionKey !== oldSession || Math.floor(Date.parse(row.hour) / HOUR) !== hourNum) continue;
            if (row.replies < tokens.requests || row.freshInput < tokens.freshInput || row.cacheRead < tokens.cacheRead || row.cacheWrite < tokens.cacheWrite || row.output < tokens.output || row.reasoning < reasoning) continue;
            const score = (row.model === expectedModel ? 8 : 0) + (row.accountKey === expectedAccount ? 4 : 0) + (row.tier === normTier && row.effort === normEffort ? 2 : 0) + (row.replies === tokens.requests && row.output === tokens.output ? 1 : 0);
            if (score > bestScore) { bestScore = score; bestKey = k; }
          }
          if (!bestKey) return false;
          const row = state.velocity[bestKey];
          row.replies = Math.max(0, row.replies - tokens.requests);
          row.freshInput = Math.max(0, row.freshInput - tokens.freshInput);
          row.cacheRead = Math.max(0, row.cacheRead - tokens.cacheRead);
          row.cacheWrite = Math.max(0, row.cacheWrite - tokens.cacheWrite);
          row.output = Math.max(0, row.output - tokens.output);
          row.reasoning = Math.max(0, row.reasoning - reasoning);
          if (row.replies === 0) {
            row.timed = 0; row.sOut = 0; row.sDur = 0; row.sOutDur = 0; row.sOut2 = 0; row.sDur2 = 0;
            row.hist.fill(0);
          } else if (Number.isFinite(dur) && tokens.requests === 1 && tokens.output >= 50 && dur >= 0.3 && dur <= 900 && row.timed > 0) {
            const d = Math.round(dur * 1000) / 1000, o = tokens.output, b = histBucket(o / d);
            row.timed = Math.max(0, row.timed - 1);
            row.sOut = Math.max(0, row.sOut - o);
            row.sDur = Math.max(0, row.sDur - d);
            row.sOutDur = Math.max(0, row.sOutDur - o * d);
            row.sOut2 = Math.max(0, row.sOut2 - o * o);
            row.sDur2 = Math.max(0, row.sDur2 - d * d);
            row.hist[b] = Math.max(0, row.hist[b] - 1);
          }
          markVelocityPending(bestKey);
          if (state.reconciledVelocity) {
            for (const [fk, rec] of Object.entries(state.reconciledVelocity)) {
              if (rec.toKey !== bestKey) continue;
              rec.counts.replies = Math.max(0, rec.counts.replies - tokens.requests);
              rec.counts.freshInput = Math.max(0, rec.counts.freshInput - tokens.freshInput);
              rec.counts.cacheRead = Math.max(0, rec.counts.cacheRead - tokens.cacheRead);
              rec.counts.cacheWrite = Math.max(0, rec.counts.cacheWrite - tokens.cacheWrite);
              rec.counts.output = Math.max(0, rec.counts.output - tokens.output);
              rec.counts.reasoning = Math.max(0, rec.counts.reasoning - reasoning);
              if (zeroVelocity(rec.counts)) delete state.reconciledVelocity[fk];
            }
            if (!Object.keys(state.reconciledVelocity).length) delete state.reconciledVelocity;
          }
          return true;
        };
        const retractLegacyVelTurn = (
          tool: Tool, oldSession: string, hourNum: number, turnMs: number, ttftMs: number | undefined,
          expectedModel: string, expectedAccount: string,
        ): boolean => {
          let bestKey: string | null = null, bestScore = -1;
          for (const [k, row] of Object.entries(state.velocity)) {
            if (row.tool !== tool || row.sessionKey !== oldSession || Math.floor(Date.parse(row.hour) / HOUR) !== hourNum) continue;
            if (row.turns < 1 || row.turnMs < turnMs || (ttftMs !== undefined && (row.ttftN < 1 || row.ttftMs < ttftMs))) continue;
            const score = (row.model === expectedModel ? 4 : 0) + (row.accountKey === expectedAccount ? 2 : 0) + (row.turns === 1 ? 1 : 0);
            if (score > bestScore) { bestScore = score; bestKey = k; }
          }
          if (!bestKey) return false;
          const row = state.velocity[bestKey];
          row.turns = Math.max(0, row.turns - 1);
          row.turnMs = Math.max(0, row.turnMs - turnMs);
          if (ttftMs !== undefined) {
            row.ttftN = Math.max(0, row.ttftN - 1);
            row.ttftMs = Math.max(0, row.ttftMs - ttftMs);
          }
          markVelocityPending(bestKey);
          return true;
        };
        if (!velocityOnly && state.legacyCodexSessions?.length) {
          for (const row of Object.values(state.hours)) {
            if (row.tool !== root.tool || row.requests <= 0) continue;
            const shKey = `${row.sessionKey}:${Math.floor(Date.parse(row.hour) / HOUR)}`;
            priorHourReqs.set(shKey, (priorHourReqs.get(shKey) ?? 0) + row.requests);
            priorHourOut.set(shKey, (priorHourOut.get(shKey) ?? 0) + row.output);
          }
          for (const row of Object.values(state.velocity ?? {})) {
            if (row.tool !== root.tool || (row.replies <= 0 && row.turns <= 0)) continue;
            const shKey = `${row.sessionKey}:${Math.floor(Date.parse(row.hour) / HOUR)}`;
            if (row.replies > 0) {
              priorVelReps.set(shKey, (priorVelReps.get(shKey) ?? 0) + row.replies);
              priorVelOut.set(shKey, (priorVelOut.get(shKey) ?? 0) + row.output);
            }
            if (row.turns > 0) {
              priorVelTurns.set(shKey, (priorVelTurns.get(shKey) ?? 0) + row.turns);
            }
          }
        }
        const isActionableFuture = (tool: Tool, rec: Record<string, any>): boolean => {
          if (velocityOnly || isBoundedBackfill) return false;
          if (tool === 'antigravity') {
            if (rec.type !== 'PLANNER_RESPONSE') return false;
            const t = typeof rec.created_at === 'string' ? Date.parse(rec.created_at) : NaN;
            return Number.isFinite(t) && t >= endHour && (integer(rec.input_tokens) + integer(rec.cache_read_tokens) + integer(rec.output_tokens)) > 0;
          }
          if (tool === 'claude_code') {
            if (rec.type !== 'assistant' || !rec.message?.usage) return false;
            const t = typeof rec.timestamp === 'string' ? Date.parse(rec.timestamp) : NaN;
            return Number.isFinite(t) && t >= endHour;
          }
          if (tool === 'codex') {
            const t = typeof rec.timestamp === 'string' ? Date.parse(rec.timestamp) : NaN;
            if (!Number.isFinite(t) || t < endHour) return false;
            const pl = rec.payload ?? {};
            if (rec.type === 'token_usage_record' || pl.type === 'token_usage_record') {
              const u = pl.usage;
              if (!u || typeof u !== 'object' || Array.isArray(u)) return false;
              const cached = integer(u.cached_input_tokens), written = integer(u.cache_write_input_tokens);
              const total = Math.max(integer(u.input_tokens) - cached - written, 0) + cached + written + integer(u.output_tokens);
              if (total <= 0) return false;
              const rm = string(pl.model) || string(rec.model);
              if (rm && capturedModel('codex', rm) === '<synthetic>') return false;
              return true;
            }
            if (rec.type === 'token_count' || pl.type === 'token_count') {
              return Boolean(pl.info?.total_token_usage && typeof pl.info.total_token_usage === 'object');
            }
            if (rec.type === 'event_msg' && (pl.type === 'task_complete' || pl.type === 'task_started' || pl.type === 'thread_settings_applied')) return true;
            if (rec.type === 'session_meta' || rec.type === 'turn_context') return true;
            return false;
          }
          return false;
        };
        const applySessionTransition = (
          prevSession: string,
          hasIncomingParent: boolean,
          prevParent: string | null | undefined,
          prevAncestor: string | undefined,
          prevAncestors: string[] | undefined,
          prevEntrypoint: string | null | undefined,
          prevTurnId: string | null | undefined,
        ) => {
          if (!velocityOnly && !aggregate && (
            Object.keys(tracked!.fallback).length
            || Object.keys(tracked!.velocityFallback ?? {}).length
            || Object.keys(tracked!.reconciledFallback ?? {}).length
            || Object.keys(tracked!.reconciledVelocityFallback ?? {}).length
          )) {
            stashTrackedFallback(tracked!, root.tool, prevSession, file);
          }
          if (prevSession) {
            (ctx.sessionSaved ??= {})[prevSession] = {
              model: ctx.model,
              cwd: ctx.cwd,
              account: ctx.account,
              title: ctx.title,
              ...(ctx.previous ? { previous: { ...ctx.previous } } : {}),
              records: ctx.records,
              tier: ctx.tier,
              effort: ctx.effort,
              ...(ctx.lastInputAt !== undefined ? { lastInputAt: ctx.lastInputAt } : {}),
              ...(ctx.lastReplyAt !== undefined ? { lastReplyAt: ctx.lastReplyAt } : {}),
              ...(ctx.actions ? { actions: { ...ctx.actions } } : {}),
              ...(prevParent !== undefined ? { parentSessionKey: prevParent } : {}),
              ...(prevAncestor !== undefined ? { ancestorHeader: prevAncestor } : {}),
              ...(prevAncestors?.length ? { ancestorHeaders: [...prevAncestors] } : {}),
              ...(prevEntrypoint !== undefined ? { entrypoint: prevEntrypoint } : {}),
              ...(prevTurnId !== undefined ? { turnId: prevTurnId } : {}),
            };
          }
          const saved = ctx.sessionSaved?.[ctx.session];
          if (saved) {
            ctx.model = saved.model;
            ctx.cwd = saved.cwd;
            ctx.account = saved.account;
            ctx.title = saved.title;
            if (saved.previous) ctx.previous = { ...saved.previous }; else delete ctx.previous;
            ctx.records = saved.records;
            ctx.tier = saved.tier ?? 'standard';
            ctx.effort = saved.effort ?? 'unknown';
            if (saved.lastInputAt !== undefined) ctx.lastInputAt = saved.lastInputAt; else delete ctx.lastInputAt;
            if (saved.lastReplyAt !== undefined) ctx.lastReplyAt = saved.lastReplyAt; else delete ctx.lastReplyAt;
            if (saved.actions) ctx.actions = { ...saved.actions }; else delete ctx.actions;
            if (!hasIncomingParent && saved.parentSessionKey !== undefined) ctx.parentSessionKey = saved.parentSessionKey;
            const sameParent = !hasIncomingParent || ctx.parentSessionKey === saved.parentSessionKey;
            if (sameParent && saved.ancestorHeader !== undefined) ctx.ancestorHeader = saved.ancestorHeader;
            if (sameParent && saved.ancestorHeaders?.length) ctx.ancestorHeaders = [...saved.ancestorHeaders];
            if (saved.entrypoint !== undefined) ctx.entrypoint = saved.entrypoint; else delete ctx.entrypoint;
            if (saved.turnId !== undefined) ctx.turnId = saved.turnId; else delete ctx.turnId;
            delete ctx.sessionSaved![ctx.session];
          } else {
            ctx.model = 'unknown';
            ctx.cwd = '';
            ctx.account = getAccount();
            ctx.title = null;
            ctx.records = false;
            delete ctx.previous;
            ctx.tier = 'standard';
            ctx.effort = 'unknown';
            delete ctx.lastInputAt;
            delete ctx.lastReplyAt;
            delete ctx.actions;
            delete ctx.entrypoint;
            delete ctx.turnId;
          }
        };
        const result = readLines(sourcePath, from, sourceSize, (r, recordEnd, recordStart) => {
          // Defer actionable future-dated records (`time >= endHour`) during
          // ordinary incremental scans without stalling later valid in-window
          // records in the same file: record the first deferred offset/context
          // so the cursor revisits it once the clock advances, while continuing
          // to process subsequent in-window records immediately.
          if (isActionableFuture(root.tool, r)) {
            noteFutureStop(recordStart);
            return;
          }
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
              if (recordEnd > priorHighWater) markAction(ctx, tc.name, 'antigravity');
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
            if (eventTime < startHour || eventTime >= endHour) onOutOfWindow?.();
            const effort = agEffort(model);
            ctx.model = model; ctx.effort = effort;
            const stepId = r.step_index !== undefined && r.step_index !== null ? `${ctx.session}:${r.step_index}` : `${ctx.session}:${stamp}`;
            const tokens: Counts = { requests: 1, freshInput, cacheRead, cacheWrite: 0, output };
            const replayed = wasReplayed(eventTime, recordEnd) || (!velocityOnly && velocitySeen.has(digest('antigravity:' + stepId)));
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
            if (!velocityOnly && !isBoundedBackfill && Number.isFinite(time) && time >= endHour) {
              noteFutureStop(recordStart);
              return;
            }
            if (time < startHour || time >= endHour) { if (Number.isFinite(time)) onOutOfWindow?.(); return; }
            if (velocityOnly ? velocitySeen.has(seenKey) : seen.has(seenKey)) return;
            const hour = Math.floor(time / HOUR);
            if (velocityOnly) velocitySeen.add(seenKey, hour); else seen.add(seenKey, hour); budgetTick();
            ctx.session = turn.session || path.basename(path.dirname(file));
            const velocityAlreadyCounted = wasReplayed(time, recordEnd) || (!velocityOnly && velocitySeen.has(seenKey));
            for (const { model, tokens } of turn.models) {
              ctx.model = model || metadata!.model.replace(/-build$/, '');
              add('grok', ctx, turn.time, null, tokens, undefined, { tier: 'unknown', effort: 'unknown', reasoning: 0 }, velocityAlreadyCounted);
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
          if (r.type === 'event_msg' && p.type === 'task_started') {
            if (typeof p.turn_id === 'string' && p.turn_id) ctx.turnId = p.turn_id.slice(0, 200);
            else delete ctx.turnId;
          }
          if (r.type === 'event_msg' && ['task_started', 'user_message'].includes(p.type) && Number.isFinite(eventTime)) ctx.lastInputAt = eventTime;
          if (r.type === 'response_item' && (typeof p.type === 'string' && (p.type.endsWith('_call_output') || p.type === 'tool_search_output' || (p.type === 'message' && p.role === 'user'))) && Number.isFinite(eventTime)) ctx.lastInputAt = eventTime;
          if (r.type === 'response_item' && ['function_call', 'custom_tool_call'].includes(p.type) && recordEnd > priorHighWater) markAction(ctx, p.name, root.tool);
          if (r.type === 'session_meta') {
            const prevSession = ctx.session;
            const prevParent = ctx.parentSessionKey;
            const prevAncestor = ctx.ancestorHeader;
            const prevAncestors = ctx.ancestorHeaders ? [...ctx.ancestorHeaders] : undefined;
            const prevEntrypoint = ctx.entrypoint;
            const prevTurnId = ctx.turnId;
            const hasIncomingParent = (p.parentSessionKey ?? p.parent_session_id ?? p.parent_thread_id) !== undefined;
            if (!codexHeader(ctx, p)) return;
            lastMetaSession = ctx.session;
            if (ctx.session && ctx.session !== prevSession) {
              applySessionTransition(prevSession, hasIncomingParent, prevParent, prevAncestor, prevAncestors, prevEntrypoint, prevTurnId);
            }
            ctx.cwd = string(p.cwd, 4096) || ctx.cwd;
            if (p.creator_account_id) ctx.account = accountKey(p.creator_account_id);
            const metaModel = string(p.base_instructions?.provenance?.model);
            if (metaModel) { ctx.model = capturedModel(root.tool, metaModel); noteModel(root.tool, ctx.session, ctx.model); }
            if (p.originator !== undefined) ctx.entrypoint = lower(p.originator);
          } else if (r.type === 'turn_context') {
            const turnModel = string(p.model);
            if (turnModel) { ctx.model = capturedModel(root.tool, turnModel); noteModel(root.tool, ctx.session, ctx.model); }
            ctx.cwd = string(p.cwd, 4096) || ctx.cwd;
            if (p.effort !== undefined) ctx.effort = lower(p.effort);
          } else if (r.type === 'event_msg' && p.type === 'thread_settings_applied') {
            const settings = p.thread_settings ?? {};
            ctx.tier = codexTier(settings.service_tier);
            if (settings.reasoning_effort !== undefined) ctx.effort = lower(settings.reasoning_effort);
            if (settings.model) { const settingModel = string(settings.model); if (settingModel) { ctx.model = capturedModel(root.tool, settingModel); noteModel(root.tool, ctx.session, ctx.model); } }
          } else if (r.type === 'event_msg' && p.type === 'task_complete') {
            delete ctx.turnId;
            if (Number.isFinite(eventTime)) {
              if (eventTime < startHour || eventTime >= endHour) {
                onOutOfWindow?.();
              } else {
                const curTurnOwner = realSession(ctx.session) || file;
                const turnKey = digest(root.tool + ':task_complete:' + JSON.stringify([
                  curTurnOwner,
                  r.timestamp,
                  integer(p.duration_ms),
                  typeof p.time_to_first_token_ms === 'number' ? p.time_to_first_token_ms : null,
                  p.turn_id ?? null,
                ]));
                const turnHour = Math.floor(eventTime / HOUR);
                const effTurnSession = ctx.session || 'unknown';
                const alreadySeenTurn = velocityOnly ? velocitySeen.has(turnKey) : seen.has(turnKey);
                if (alreadySeenTurn) {
                  if (!velocityOnly) {
                    const tShKey = `${effTurnSession}:${turnHour}`;
                    seenVelTurnsInPass.set(tShKey, (seenVelTurnsInPass.get(tShKey) ?? 0) + 1);
                  }
                } else {
                  // Backward-compatible upgrade migration for pre-R36 task_complete
                  // keys computed from literal sentinel sessions (e.g. "unknown")
                  // or pre-inline-switch headerless/meta sessions on full re-read.
                  let matchedTurnSeen: { key: string; capSession: string; capShKey: string } | null = null;
                  let matchedTurnVel: { key: string; capSession: string; capShKey: string } | null = null;
                  if (!velocityOnly && (reset || from === 0) && state.legacyCodexSessions?.length) {
                    const legacyTurnCandidates: { owner: string; capSession: string }[] = [];
                    if (ctx.session && !realSession(ctx.session)) {
                      legacyTurnCandidates.push({ owner: ctx.session, capSession: ctx.session });
                    }
                    const preMetaOwner = lastMetaSession || file;
                    const preMetaSess = lastMetaSession || 'unknown';
                    if (preMetaOwner !== curTurnOwner && !legacyTurnCandidates.some(c => c.owner === preMetaOwner && c.capSession === preMetaSess)) {
                      legacyTurnCandidates.push({ owner: preMetaOwner, capSession: preMetaSess });
                    }
                    for (const cand of legacyTurnCandidates) {
                      if (!state.legacyCodexSessions.includes(cand.capSession)) continue;
                      const capShKey = `${cand.capSession}:${turnHour}`;
                      if ((seenVelTurnsInPass.get(capShKey) ?? 0) >= (priorVelTurns.get(capShKey) ?? 0)) continue;
                      const legacyTurnKey = digest(root.tool + ':task_complete:' + JSON.stringify([
                        cand.owner,
                        r.timestamp,
                        integer(p.duration_ms),
                        typeof p.time_to_first_token_ms === 'number' ? p.time_to_first_token_ms : null,
                        p.turn_id ?? null,
                      ]));
                      if (!matchedTurnSeen && seen.has(legacyTurnKey)) {
                        matchedTurnSeen = { key: legacyTurnKey, capSession: cand.capSession, capShKey };
                        break;
                      }
                      if (!matchedTurnVel && velocitySeen.has(legacyTurnKey)) {
                        matchedTurnVel = { key: legacyTurnKey, capSession: cand.capSession, capShKey };
                      }
                    }
                  }
                  const turnDurMs = integer(p.duration_ms);
                  const turnTtftMs = typeof p.time_to_first_token_ms === 'number' ? p.time_to_first_token_ms : undefined;
                  if (matchedTurnSeen) {
                    seen.removeIf(id => id === matchedTurnSeen!.key.slice(0, 16));
                    seen.add(turnKey, turnHour);
                    if (velocitySeen.has(matchedTurnSeen.key)) velocitySeen.removeIf(id => id === matchedTurnSeen!.key.slice(0, 16));
                    seenVelTurnsInPass.set(matchedTurnSeen.capShKey, (seenVelTurnsInPass.get(matchedTurnSeen.capShKey) ?? 0) + 1);
                    if (matchedTurnSeen.capSession !== effTurnSession) {
                      const movedTurn = retractLegacyVelTurn(root.tool, matchedTurnSeen.capSession, turnHour, turnDurMs, turnTtftMs, capturedModel(root.tool, ctx.model), ctx.account);
                      if (movedTurn) addVelocity(root.tool, ctx, eventTime, counts(), { tier: ctx.tier, effort: ctx.effort, turnMs: turnDurMs, ttftMs: turnTtftMs }, undefined, false);
                    }
                  } else {
                    if (velocityOnly) velocitySeen.add(turnKey, turnHour); else seen.add(turnKey, turnHour);
                    let movedTurnVel = false;
                    if (matchedTurnVel) {
                      velocitySeen.removeIf(id => id === matchedTurnVel!.key.slice(0, 16));
                      seenVelTurnsInPass.set(matchedTurnVel.capShKey, (seenVelTurnsInPass.get(matchedTurnVel.capShKey) ?? 0) + 1);
                      if (matchedTurnVel.capSession !== effTurnSession) {
                        movedTurnVel = retractLegacyVelTurn(root.tool, matchedTurnVel.capSession, turnHour, turnDurMs, turnTtftMs, capturedModel(root.tool, ctx.model), ctx.account);
                      }
                    }
                    const velocityAlreadyCounted = wasReplayed(eventTime, recordEnd) || (!velocityOnly && velocitySeen.has(turnKey)) || (Boolean(matchedTurnVel) && !movedTurnVel);
                    addVelocity(root.tool, ctx, eventTime, counts(), { tier: ctx.tier, effort: ctx.effort, turnMs: turnDurMs, ttftMs: turnTtftMs }, undefined, velocityAlreadyCounted);
                  }
                }
              }
            }
          }
          if (r.type === 'token_usage_record' || p.type === 'token_usage_record') {
            const time = typeof r.timestamp === 'string' ? Date.parse(r.timestamp) : NaN;
            const u = p.usage;
            // Require a valid finite timestamp and a non-empty numeric usage
            // payload before establishing explicit ownership, switching inline
            // session context, or retracting valid provisional fallback.
            if (!Number.isFinite(time) || !u || typeof u !== 'object' || Array.isArray(u)) return;
            const cached = integer(u.cached_input_tokens), written = integer(u.cache_write_input_tokens);
            const freshInput = Math.max(integer(u.input_tokens) - cached - written, 0);
            const output = integer(u.output_tokens);
            if (freshInput + cached + written + output === 0) return;
            if (time >= maxHorizon) { onOutOfWindow?.(); return; }
            const recordModel = string(p.model) || string(r.model);
            // Respect inline thread/session IDs on explicit records when they
            // identify a distinct non-ancestor session, isolating context and
            // model attribution even when no `session_meta` header intervened.
            // Normalize each candidate before falling through so sentinel
            // placeholders like "unknown", "n/a", or whitespace never mask a
            // subsequent valid identifier.
            const inlineNamed =
              realSession(string(p.thread_id))
              || realSession(string(r.thread_id))
              || realSession(string(p.session_id))
              || realSession(string(r.session_id));
            const inlineIsAncestor = Boolean(
              inlineNamed && ctx.session && (
                inlineNamed === ctx.parentSessionKey
                || inlineNamed === ctx.ancestorHeader
                || ctx.ancestorHeaders?.includes(inlineNamed)
              ),
            );
            const willSwitchInline = Boolean(inlineNamed && inlineNamed !== ctx.session && !inlineIsAncestor);
            // Evaluate `<synthetic>` against the destination session's model
            // (after inline resolution) rather than the previous owner's model.
            const targetModel = recordModel
              ? capturedModel(root.tool, recordModel)
              : willSwitchInline
                ? (ctx.sessionSaved?.[inlineNamed]?.model ?? 'unknown')
                : ctx.model;
            if (targetModel === '<synthetic>') return;
            if (willSwitchInline) {
              const prevSession = ctx.session;
              const prevParent = ctx.parentSessionKey;
              const prevAncestor = ctx.ancestorHeader;
              const prevAncestors = ctx.ancestorHeaders ? [...ctx.ancestorHeaders] : undefined;
              const prevEntrypoint = ctx.entrypoint;
              const prevTurnId = ctx.turnId;
              ctx.session = inlineNamed;
              delete ctx.parentSessionKey;
              delete ctx.ancestorHeader;
              delete ctx.ancestorHeaders;
              applySessionTransition(prevSession, false, prevParent, prevAncestor, prevAncestors, prevEntrypoint, prevTurnId);
            }
            if (recordModel) { ctx.model = capturedModel(root.tool, recordModel); noteModel(root.tool, ctx.session, ctx.model); }
            const recordInWindow = time >= startHour && time < endHour;
            const namedSession = realSession(ctx.session);
            const stashedKey = sessionRecordKey(root.tool, ctx.session, file);
            if (recordInWindow) {
              fileExplicitSessions.add(stashedKey);
              if (!aggregate) {
                const recHour = Math.floor(time / HOUR);
                if (velocityOnly) addHourToNumMap(rebuiltSessionRecords, stashedKey, recHour);
                else addHourToMap(state.sessionRecords ??= {}, stashedKey, recHour);
              }
            }
            const ownerId = namedSession || file;
            const explicitTurnId = p.turn_id ?? ctx.turnId ?? null;
            const recordId = JSON.stringify(
              p.response_id || [ownerId, explicitTurnId, r.ordinal ?? null, r.timestamp ?? null],
            );
            // Named records only match their own session; anonymous/sentinel
            // records only match anonymous/sentinel entries (never a named session).
            const matchesSession = (sessionKey: string | undefined) =>
              namedSession ? sessionKey === namedSession : !realSession(sessionKey);
            const stashed = !velocityOnly && (!isBoundedBackfill || recordInWindow) ? state.sessionFallback?.[stashedKey] : undefined;
            const stashedRebuiltVel = velocityOnly && recordInWindow ? rebuiltVelFallback[stashedKey] : undefined;
            const newlyRetractedVel = new Map<string, number>();
            const resolveVelocityRow = (key: string, previous: Velocity): { targetKey: string; row: Velocity | undefined } => {
              let targetKey = key;
              let row = state.velocity[targetKey];
              if ((!row || row.replies < previous.replies || row.output < previous.output) && isUnattributedModel(previous.model, previous.tool)) {
                const directRec = !velocityOnly ? state.reconciledVelocity?.[key] : undefined;
                if (directRec) {
                  const recRow = state.velocity[directRec.toKey];
                  if (recRow && recRow.replies >= previous.replies && recRow.output >= previous.output) {
                    targetKey = directRec.toKey;
                    row = recRow;
                  }
                }
                if (!row || row.replies < previous.replies || row.output < previous.output) {
                  const inferredModel = !isUnattributedModel(ctx.model, previous.tool) ? trimUnicode(ctx.model) : uniqueSessionModel(previous.tool, previous.sessionKey);
                  if (inferredModel) {
                    const inferredEffort = previous.tool === 'antigravity' && previous.effort === 'unknown' ? agEffort(inferredModel) : previous.effort;
                    const altKey = digest(JSON.stringify([previous.tool, previous.accountKey, inferredModel, previous.sessionKey, Math.floor(Date.parse(previous.hour) / HOUR), previous.tier, inferredEffort]));
                    const altRow = state.velocity[altKey];
                    if (altRow && altRow.replies >= previous.replies && altRow.output >= previous.output) {
                      targetKey = altKey;
                      row = altRow;
                    }
                  }
                }
                if (!row || row.replies < previous.replies || row.output < previous.output) {
                  const matches = Object.entries(state.velocity).filter(([, cand]) =>
                    !isUnattributedModel(cand.model, cand.tool) &&
                    cand.hour === previous.hour && cand.tool === previous.tool &&
                    cand.accountKey === previous.accountKey && cand.sessionKey === previous.sessionKey &&
                    cand.tier === previous.tier && cand.replies >= previous.replies && cand.output >= previous.output);
                  if (matches.length === 1) {
                    targetKey = matches[0][0];
                    row = matches[0][1];
                  }
                }
              }
              return { targetKey, row };
            };
            const retractFrom = (src: SessionFallback, requireSessionMatch: boolean, srcOwnerKey?: string) => {
              if (!velocityOnly) {
                for (const [key, previous] of Object.entries(src.fallback)) {
                  const row = state.hours[key];
                  if (row && (!requireSessionMatch || matchesSession(row.sessionKey))) {
                    for (const k of fields) row[k] = Math.max(0, row[k] - previous[k]);
                    markPending(key);
                    delete src.fallback[key];
                  }
                }
                for (const [fromKey, recFb] of Object.entries(src.reconciledFallback ?? {})) {
                  const rec = state.reconciledHours?.[fromKey];
                  if (rec && rec.toKey === recFb.toKey && (!requireSessionMatch || matchesSession(rec.row.sessionKey))) {
                    for (const k of fields) rec.counts[k] = Math.max(0, rec.counts[k] - recFb.counts[k]);
                    if (zeroCounts(rec.counts)) delete state.reconciledHours![fromKey];
                    delete src.reconciledFallback![fromKey];
                  }
                }
                if (src.reconciledFallback && !Object.keys(src.reconciledFallback).length) delete src.reconciledFallback;
                if (state.reconciledHours && !Object.keys(state.reconciledHours).length) delete state.reconciledHours;
              }
              const retractedRecKeys = new Set<string>();
              let retractedVelocityFallback = false;
              for (const [key, previous] of Object.entries(src.velocityFallback ?? {})) {
                if (requireSessionMatch && !matchesSession(previous.sessionKey)) continue;
                delete src.velocityFallback![key];
                retractedVelocityFallback = true;
                const { targetKey, row } = resolveVelocityRow(key, previous);
                const prevHourMs = Date.parse(previous.hour);
                const ownerKey = srcOwnerKey ?? sessionRecordKey(previous.tool, previous.sessionKey, file);
                const rfKey = `${ownerKey}:${previous.hour}:${key}`;
                const legacyRfKey = `${ownerKey}:${previous.hour}`;
                const alreadyHandledInVelocity = wasReplayed(prevHourMs, recordEnd) || (!velocityOnly && (rfKey in retractedVelFallback || legacyRfKey in retractedVelFallback));
                if (row && !alreadyHandledInVelocity) {
                  if (velocityOnly) newlyRetractedVel.set(rfKey, Math.floor(prevHourMs / HOUR));
                  for (const field of velocityFields) row[field] = Math.max(0, row[field] - previous[field]);
                  for (let i = 0; i < row.hist.length; i++) row.hist[i] = Math.max(0, row.hist[i] - previous.hist[i]);
                  markVelocityPending(targetKey);
                  if (!velocityOnly && state.reconciledVelocity) {
                    const rec = state.reconciledVelocity[key];
                    if (rec && rec.toKey === targetKey) {
                      for (const field of velocityFields) rec.counts[field] = Math.max(0, rec.counts[field] - previous[field]);
                      for (let i = 0; i < rec.counts.hist.length; i++) rec.counts.hist[i] = Math.max(0, rec.counts.hist[i] - previous.hist[i]);
                      if (zeroVelocity(rec.counts)) delete state.reconciledVelocity[key];
                      retractedRecKeys.add(key);
                    }
                  } else if (velocityOnly) {
                    for (const [fromKey, rec] of Object.entries(rebuiltPriorReconciled)) {
                      if (rec.toKey !== targetKey) continue;
                      for (const field of velocityFields) rec.counts[field] = Math.max(0, rec.counts[field] - previous[field]);
                      for (let i = 0; i < rec.counts.hist.length; i++) rec.counts.hist[i] = Math.max(0, rec.counts.hist[i] - previous.hist[i]);
                      if (zeroVelocity(rec.counts)) delete rebuiltPriorReconciled[fromKey];
                      retractedRecKeys.add(fromKey);
                    }
                  }
                }
              }
              if (!velocityOnly) {
                for (const [fromKey, recFb] of Object.entries(src.reconciledVelocityFallback ?? {})) {
                  if (requireSessionMatch && !matchesSession(recFb.counts.sessionKey)) continue;
                  delete src.reconciledVelocityFallback![fromKey];
                  const recHourMs = Date.parse(recFb.counts.hour);
                  const ownerKey = srcOwnerKey ?? sessionRecordKey(recFb.counts.tool, recFb.counts.sessionKey, file);
                  const recRfKeyFrom = `${ownerKey}:${recFb.counts.hour}:${fromKey}`;
                  const recRfKeyTo = `${ownerKey}:${recFb.counts.hour}:${recFb.toKey}`;
                  const legacyRecRfKey = `${ownerKey}:${recFb.counts.hour}`;
                  const alreadyHandledInVelocity = wasReplayed(recHourMs, recordEnd) || recRfKeyFrom in retractedVelFallback || recRfKeyTo in retractedVelFallback || legacyRecRfKey in retractedVelFallback;
                  if (retractedRecKeys.has(fromKey) || alreadyHandledInVelocity) continue;
                  const rec = state.reconciledVelocity?.[fromKey];
                  if (rec && rec.toKey === recFb.toKey) {
                    for (const field of velocityFields) rec.counts[field] = Math.max(0, rec.counts[field] - recFb.counts[field]);
                    for (let i = 0; i < rec.counts.hist.length; i++) rec.counts.hist[i] = Math.max(0, rec.counts.hist[i] - recFb.counts.hist[i]);
                    if (zeroVelocity(rec.counts)) delete state.reconciledVelocity![fromKey];
                  }
                }
                if (src.reconciledVelocityFallback && !Object.keys(src.reconciledVelocityFallback).length) delete src.reconciledVelocityFallback;
                if (state.reconciledVelocity && !Object.keys(state.reconciledVelocity).length) delete state.reconciledVelocity;
              }
              if (retractedVelocityFallback && src === tracked) ctx.lastReplyAt = src.fallbackLastReplyAt;
              if (src.velocityFallback && !Object.keys(src.velocityFallback).length) { delete src.velocityFallback; delete src.fallbackLastReplyAt; }
            };
            if (!ctx.records) {
              ctx.records = true;
              retractFrom(tracked!, true, stashedKey);
              if (!velocityOnly && (Object.keys(tracked!.fallback).length || tracked!.velocityFallback || tracked!.reconciledFallback || tracked!.reconciledVelocityFallback)) {
                stashTrackedFallback(tracked!, root.tool, '', file);
              }
            }
            if (!velocityOnly && isBoundedBackfill && recordInWindow && priorTracked) {
              if (Object.keys(priorTracked.fallback).length || priorTracked.velocityFallback || priorTracked.reconciledFallback || priorTracked.reconciledVelocityFallback) {
                retractFrom(priorTracked, true, stashedKey);
              }
            }
            if (namedSession && (!isBoundedBackfill || recordInWindow)) {
              for (const [otherPath, other] of Object.entries(state.files)) {
                if (other === tracked) continue;
                if (Object.keys(other.fallback).length || other.velocityFallback || other.reconciledFallback || other.reconciledVelocityFallback) {
                  retractFrom(other, true, sessionRecordKey(root.tool, namedSession, otherPath));
                }
              }
            }
            if (velocityOnly && recordInWindow) {
              const fbIds = velFallbackSeenIds.get(stashedKey);
              if (fbIds?.size) {
                velocitySeen.removeIf(id => fbIds.has(id));
                velFallbackSeenIds.delete(stashedKey);
              }
            }
            if (stashed) {
              retractFrom(stashed, false, stashedKey);
              if (!Object.keys(stashed.fallback).length && !stashed.velocityFallback && !stashed.reconciledFallback && !stashed.reconciledVelocityFallback) {
                delete state.sessionFallback![stashedKey];
                if (!Object.keys(state.sessionFallback!).length) delete state.sessionFallback;
              }
            }
            if (stashedRebuiltVel) {
              retractFrom(stashedRebuiltVel, false, stashedKey);
              if (!stashedRebuiltVel.velocityFallback && !stashedRebuiltVel.reconciledVelocityFallback) {
                delete rebuiltVelFallback[stashedKey];
              }
            }
            // In velocity-only replay, also retract retained ordinary fallback
            // outside `[startHour, endHour)` from `state.velocity` without
            // mutating `retainedState.files` or `retainedState.sessionFallback`,
            // recording per-row retraction witnesses after the full sweep so
            // multi-model and multi-file fallbacks in the same hour are ALL retracted.
            if (velocityOnly && recordInWindow) {
              const retractRetainedReadOnly = (owner: SessionFallback, ownerKey: string, requireSessionMatch: boolean) => {
                for (const [key, previous] of Object.entries(owner.velocityFallback ?? {})) {
                  if (previous.tool !== root.tool) continue;
                  if (requireSessionMatch && !matchesSession(previous.sessionKey)) continue;
                  if (inside(previous.hour)) continue;
                  const rfKey = `${ownerKey}:${previous.hour}:${key}`;
                  const legacyRfKey = `${ownerKey}:${previous.hour}`;
                  if (rfKey in retractedVelFallback || legacyRfKey in retractedVelFallback) continue;
                  const { targetKey, row } = resolveVelocityRow(key, previous);
                  if (!row) continue;
                  newlyRetractedVel.set(rfKey, Math.floor(Date.parse(previous.hour) / HOUR));
                  for (const field of velocityFields) row[field] = Math.max(0, row[field] - previous[field]);
                  for (let i = 0; i < row.hist.length; i++) row.hist[i] = Math.max(0, row.hist[i] - previous.hist[i]);
                  markVelocityPending(targetKey);
                  for (const [fromKey, rec] of Object.entries(rebuiltPriorReconciled)) {
                    if (rec.toKey !== targetKey) continue;
                    for (const field of velocityFields) rec.counts[field] = Math.max(0, rec.counts[field] - previous[field]);
                    for (let i = 0; i < rec.counts.hist.length; i++) rec.counts.hist[i] = Math.max(0, rec.counts.hist[i] - previous.hist[i]);
                    if (zeroVelocity(rec.counts)) delete rebuiltPriorReconciled[fromKey];
                  }
                }
              };
              if (namedSession) {
                for (const [retFile, retOwner] of Object.entries(retainedState.files)) {
                  if (retOwner.velocityFallback) retractRetainedReadOnly(retOwner, sessionRecordKey(root.tool, namedSession, retFile), true);
                }
              } else {
                const retOwn = retainedState.files[file];
                if (retOwn?.velocityFallback) retractRetainedReadOnly(retOwn, stashedKey, true);
              }
              const retStashed = retainedState.sessionFallback?.[stashedKey];
              if (retStashed?.velocityFallback) retractRetainedReadOnly(retStashed, stashedKey, false);
            }
            for (const [rfKey, rfHour] of newlyRetractedVel) retractedVelFallback[rfKey] = rfHour;
            const base = Math.max(ctx.lastInputAt ?? -Infinity, ctx.lastReplyAt ?? -Infinity), dur = Number.isFinite(base) ? (time - base) / 1000 : NaN;
            // Backward-compatible upgrade deduplication for pre-R37 checkpoints:
            // Strictly gated on file reset/full-read (`reset || from === 0`) AND
            // files present in `state.legacyExplicitFiles` at upgrade time so
            // ordinary appends and newly added files can NEVER match or consume
            // another record's or another session's historical identity.
            const effRecSession = ctx.session || 'unknown';
            const recHour = Math.floor(time / HOUR);
            const shKey = `${effRecSession}:${recHour}`;
            const newRecKey = digest(root.tool + ':' + recordId);
            const alreadySeenNew = !velocityOnly && recordInWindow && seen.has(newRecKey);
            if (alreadySeenNew) {
              seenReqsInPass.set(shKey, (seenReqsInPass.get(shKey) ?? 0) + 1);
              seenOutInPass.set(shKey, (seenOutInPass.get(shKey) ?? 0) + output);
              if (velocitySeen.has(newRecKey)) {
                seenVelRepsInPass.set(shKey, (seenVelRepsInPass.get(shKey) ?? 0) + 1);
                seenVelOutInPass.set(shKey, (seenVelOutInPass.get(shKey) ?? 0) + output);
              }
            }
            const hasHoursCapacity = (capShKey: string) =>
              (seenReqsInPass.get(capShKey) ?? 0) < (priorHourReqs.get(capShKey) ?? 0)
              && (seenOutInPass.get(capShKey) ?? 0) + output <= (priorHourOut.get(capShKey) ?? 0);
            const hasVelCapacity = (capShKey: string) =>
              (seenVelRepsInPass.get(capShKey) ?? 0) < (priorVelReps.get(capShKey) ?? 0)
              && (seenVelOutInPass.get(capShKey) ?? 0) + output <= (priorVelOut.get(capShKey) ?? 0);
            let matchedSeenLegacy: { key: string; capSession: string; capShKey: string } | null = null;
            let matchedVelLegacy: { key: string; capSession: string; capShKey: string } | null = null;
            const preMetaSession = lastMetaSession || 'unknown';
            const recTokens: Counts = { requests: 1, freshInput, cacheRead: cached, cacheWrite: written, output };
            const recReasoning = integer(u.reasoning_output_tokens);
            const recModelNorm = capturedModel(root.tool, ctx.model);
            if (!velocityOnly && recordInWindow && (reset || from === 0) && fileInLegacyExplicit && state.legacyCodexSessions?.length) {
              if (!p.response_id && !alreadySeenNew) {
                const legacyCandidates: { key: string; capSession: string; capShKey: string }[] = [];
                const seenCand = new Set<string>();
                const pushCand = (idTuple: unknown[], capSession: string) => {
                  if (!state.legacyCodexSessions?.includes(capSession)) return;
                  const key = digest(root.tool + ':' + JSON.stringify(idTuple));
                  if (key === newRecKey) return;
                  const capShKey = `${capSession}:${recHour}`;
                  const tag = `${key}:${capShKey}`;
                  if (seenCand.has(tag)) return;
                  seenCand.add(tag);
                  legacyCandidates.push({ key, capSession, capShKey });
                };
                const pushOwnerTuples = (candOwner: string, capSession: string) => {
                  // R34/R35 3-tuple without active turn inheritance
                  pushCand([candOwner, p.turn_id ?? null, r.ordinal ?? null], capSession);
                  // R34 timestamp-qualified 4-tuple (when active turn_id was not inherited, or headerless/sentinel owner differed)
                  pushCand([candOwner, p.turn_id ?? null, r.ordinal ?? null, r.timestamp ?? null], capSession);
                  if (explicitTurnId != null) {
                    // R35 3-tuple with active turn inheritance
                    pushCand([candOwner, explicitTurnId, r.ordinal ?? null], capSession);
                    // R35/R36 4-tuple with alternate pre-upgrade owner
                    pushCand([candOwner, explicitTurnId, r.ordinal ?? null, r.timestamp ?? null], capSession);
                  }
                };
                // Primary session (current effRecSession)
                pushOwnerTuples(ownerId, effRecSession);
                if (ctx.session && !realSession(ctx.session)) pushOwnerTuples(ctx.session, effRecSession);
                pushCand([p.turn_id ?? null, r.ordinal ?? null], effRecSession);
                // Pre-R36 session before inline thread_id/session_id switching
                // (headerless files used owner=file & session='unknown'; sentinel
                // headers used owner=file or literal sentinel; meta(s)+inline(x) used 's').
                if (preMetaSession !== effRecSession) {
                  const preOwner = realSession(lastMetaSession) || file;
                  pushOwnerTuples(preOwner, preMetaSession);
                  if (lastMetaSession && !realSession(lastMetaSession)) pushOwnerTuples(lastMetaSession, preMetaSession);
                  pushCand([p.turn_id ?? null, r.ordinal ?? null], preMetaSession);
                }
                for (const cand of legacyCandidates) {
                  if (!matchedSeenLegacy && seen.has(cand.key) && hasHoursCapacity(cand.capShKey)) {
                    matchedSeenLegacy = cand;
                    break;
                  }
                  if (!matchedVelLegacy && velocitySeen.has(cand.key) && hasVelCapacity(cand.capShKey)) {
                    matchedVelLegacy = cand;
                  }
                }
              } else if (p.response_id && preMetaSession !== effRecSession && state.legacyCodexSessions.includes(preMetaSession)) {
                const preShKey = `${preMetaSession}:${recHour}`;
                if (alreadySeenNew && (priorHourReqs.get(shKey) ?? 0) === 0 && hasHoursCapacity(preShKey)) {
                  matchedSeenLegacy = { key: newRecKey, capSession: preMetaSession, capShKey: preShKey };
                } else if (!alreadySeenNew && velocitySeen.has(newRecKey) && (priorVelReps.get(shKey) ?? 0) === 0 && hasVelCapacity(preShKey)) {
                  matchedVelLegacy = { key: newRecKey, capSession: preMetaSession, capShKey: preShKey };
                }
              }
            }
            if (matchedSeenLegacy) {
              const ownershipChanged = matchedSeenLegacy.capSession !== effRecSession;
              const hadVelLegacy = velocitySeen.has(matchedSeenLegacy.key);
              if (ownershipChanged) {
                const movedHour = retractLegacyHourRow(root.tool, matchedSeenLegacy.capSession, recHour, recTokens, recModelNorm, ctx.account);
                if (movedHour) {
                  const movedVel = retractLegacyVelRow(root.tool, matchedSeenLegacy.capSession, recHour, recTokens, recReasoning, dur, recModelNorm, ctx.account, ctx.tier, ctx.effort);
                  seen.removeIf(id => id === matchedSeenLegacy!.key.slice(0, 16));
                  if (hadVelLegacy) velocitySeen.removeIf(id => id === matchedSeenLegacy!.key.slice(0, 16));
                  seenReqsInPass.set(matchedSeenLegacy.capShKey, (seenReqsInPass.get(matchedSeenLegacy.capShKey) ?? 0) + 1);
                  seenOutInPass.set(matchedSeenLegacy.capShKey, (seenOutInPass.get(matchedSeenLegacy.capShKey) ?? 0) + output);
                  if (movedVel || hadVelLegacy) {
                    seenVelRepsInPass.set(matchedSeenLegacy.capShKey, (seenVelRepsInPass.get(matchedSeenLegacy.capShKey) ?? 0) + 1);
                    seenVelOutInPass.set(matchedSeenLegacy.capShKey, (seenVelOutInPass.get(matchedSeenLegacy.capShKey) ?? 0) + output);
                  }
                  const velSkip = !movedVel && (wasReplayed(time, recordEnd) || (priorVelReps.get(matchedSeenLegacy.capShKey) ?? 0) > 0);
                  const accepted = add(root.tool, ctx, r.timestamp, recordId, recTokens, undefined, { tier: ctx.tier, effort: ctx.effort, reasoning: recReasoning, dur }, velSkip);
                  if (accepted) ctx.lastReplyAt = time;
                } else {
                  seen.removeIf(id => id === matchedSeenLegacy!.key.slice(0, 16));
                  seen.add(newRecKey, recHour);
                  seenReqsInPass.set(matchedSeenLegacy.capShKey, (seenReqsInPass.get(matchedSeenLegacy.capShKey) ?? 0) + 1);
                  seenOutInPass.set(matchedSeenLegacy.capShKey, (seenOutInPass.get(matchedSeenLegacy.capShKey) ?? 0) + output);
                  if (hadVelLegacy) {
                    velocitySeen.removeIf(id => id === matchedSeenLegacy!.key.slice(0, 16));
                    seenVelRepsInPass.set(matchedSeenLegacy.capShKey, (seenVelRepsInPass.get(matchedSeenLegacy.capShKey) ?? 0) + 1);
                    seenVelOutInPass.set(matchedSeenLegacy.capShKey, (seenVelOutInPass.get(matchedSeenLegacy.capShKey) ?? 0) + output);
                  }
                }
              } else {
                seen.removeIf(id => id === matchedSeenLegacy!.key.slice(0, 16));
                seen.add(newRecKey, recHour);
                seenReqsInPass.set(matchedSeenLegacy.capShKey, (seenReqsInPass.get(matchedSeenLegacy.capShKey) ?? 0) + 1);
                seenOutInPass.set(matchedSeenLegacy.capShKey, (seenOutInPass.get(matchedSeenLegacy.capShKey) ?? 0) + output);
                if (hadVelLegacy) {
                  velocitySeen.removeIf(id => id === matchedSeenLegacy!.key.slice(0, 16));
                  seenVelRepsInPass.set(matchedSeenLegacy.capShKey, (seenVelRepsInPass.get(matchedSeenLegacy.capShKey) ?? 0) + 1);
                  seenVelOutInPass.set(matchedSeenLegacy.capShKey, (seenVelOutInPass.get(matchedSeenLegacy.capShKey) ?? 0) + output);
                }
              }
            } else {
              let movedVelLegacy = false;
              if (matchedVelLegacy && matchedVelLegacy.capSession !== effRecSession) {
                movedVelLegacy = retractLegacyVelRow(root.tool, matchedVelLegacy.capSession, recHour, recTokens, recReasoning, dur, recModelNorm, ctx.account, ctx.tier, ctx.effort);
              }
              if (matchedVelLegacy && movedVelLegacy) {
                velocitySeen.removeIf(id => id === matchedVelLegacy!.key.slice(0, 16));
              }
              const velAlreadyReplayed = movedVelLegacy ? false : (wasReplayed(time, recordEnd) || Boolean(matchedVelLegacy));
              const accepted = add(root.tool, ctx, r.timestamp, recordId, recTokens, undefined, { tier: ctx.tier, effort: ctx.effort, reasoning: recReasoning, dur }, velAlreadyReplayed);
              if (accepted) {
                ctx.lastReplyAt = time;
                if (matchedVelLegacy) {
                  if (!movedVelLegacy) velocitySeen.removeIf(id => id === matchedVelLegacy!.key.slice(0, 16));
                  seenVelRepsInPass.set(matchedVelLegacy.capShKey, (seenVelRepsInPass.get(matchedVelLegacy.capShKey) ?? 0) + 1);
                  seenVelOutInPass.set(matchedVelLegacy.capShKey, (seenVelOutInPass.get(matchedVelLegacy.capShKey) ?? 0) + output);
                }
              }
            }
          } else if (p.type === 'token_count' || r.type === 'token_count') {
            const time = typeof r.timestamp === 'string' ? Date.parse(r.timestamp) : NaN;
            if (Number.isFinite(time) && (time < startHour || time >= endHour)) onOutOfWindow?.();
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
            const recKey = sessionRecordKey(root.tool, ctx.session, file);
            const hasRecordedHours = (val: number[] | true | undefined): boolean =>
              Array.isArray(val) ? val.length > 0 : val === true;
            const hasPersistedExplicit =
              hasRecordedHours(state.sessionRecords?.[recKey])
              || hasRecordedHours(retainedState.sessionRecords?.[recKey])
              || (velocityOnly
                ? hasRecordedHours(rebuiltSessionRecords[recKey])
                : hasRecordedHours(state.velocitySessionRecords?.[recKey]) || hasRecordedHours(rebuiltSessionRecords[recKey]));
            const sessionHasExplicitRecords =
              fileExplicitSessions.has(recKey)
              || hasPersistedExplicit;
            if (!ctx.records && !sessionHasExplicitRecords && ctx.previous) {
              let delta: Record<string, number> = {};
              for (const k of Object.keys(current)) delta[k] = current[k] - (ctx.previous[k] ?? 0);
              if (Object.values(delta).some(n => n < 0)) delta = current;
              if (delta.total_tokens > 0) {
                const base = Math.max(ctx.lastInputAt ?? -Infinity, ctx.lastReplyAt ?? -Infinity), dur = Number.isFinite(base) ? (time - base) / 1000 : NaN;
                const tcId = JSON.stringify([file, ctx.session || '', r.timestamp, current]);
                const tcHour = Number.isFinite(time) ? Math.floor(time / HOUR) : -1;
                const newTcKey = digest(root.tool + ':' + tcId);
                // Backward-compatible upgrade deduplication for pre-R31 checkpoints
                // that stored token_count IDs without `ctx.session`: only honor a
                // legacy ID when this exact session was captured in
                // `state.legacyFallbackFiles[file]` at upgrade time, and migrate
                // the legacy ID in place so unrelated replacement sessions never
                // collide even after counting and resetting their own fallback in
                // the same hour.
                const legacyTcKey = !velocityOnly && Number.isFinite(time) && time >= startHour && time < endHour && !seen.has(newTcKey)
                  ? digest(root.tool + ':' + JSON.stringify([file, r.timestamp, current]))
                  : null;
                const effSession = ctx.session || 'unknown';
                const legacyOwners = state.legacyFallbackFiles?.[file] ?? state.legacyFallbackFiles?.['*'];
                const sameSessionHadLegacy = Boolean(
                  legacyTcKey
                  && legacyOwners?.includes(effSession)
                  && seen.has(legacyTcKey),
                );
                if (sameSessionHadLegacy) {
                  seen.removeIf(id => id === legacyTcKey!.slice(0, 16));
                  seen.add(newTcKey, tcHour);
                } else {
                  const accepted = add(root.tool, ctx, r.timestamp, tcId, { requests: 1, freshInput: Math.max((delta.input_tokens ?? 0) - (delta.cached_input_tokens ?? 0) - (delta.cache_write_input_tokens ?? 0), 0), cacheRead: delta.cached_input_tokens ?? 0, cacheWrite: delta.cache_write_input_tokens ?? 0, output: delta.output_tokens ?? 0 }, tracked, { tier: ctx.tier, effort: ctx.effort, reasoning: delta.reasoning_output_tokens ?? 0, dur }, wasReplayed(time, recordEnd));
                  if (accepted) {
                    ctx.lastReplyAt = time;
                    if (velocityOnly) {
                      const sKey = sessionRecordKey(root.tool, ctx.session, file);
                      let set = velFallbackSeenIds.get(sKey);
                      if (!set) velFallbackSeenIds.set(sKey, set = new Set());
                      set.add(newTcKey.slice(0, 16));
                    }
                  }
                }
              }
            }
            ctx.previous = current;
          }
        }, Boolean(evidence) && root.tool !== 'grok' && root.tool !== 'antigravity', root.tool === 'grok' ? grokFields : undefined);
        flushStaleAg();
        onOutOfWindow = null;
        stats.bytesRead += result.bytes; ledger.note(root.tool, file, result.bytes, from, fresh ? 'new' : reset ? 'reset' : 'append');
        const fileOwnerKeys = new Set<string>();
        fileOwnerKeys.add(sessionRecordKey(root.tool, ctx.session, file));
        for (const s of Object.keys(ctx.sessionSaved ?? {})) if (s) fileOwnerKeys.add(sessionRecordKey(root.tool, s, file));
        const hasOutOfWindowSessionFallback = [...fileOwnerKeys].some(ok => {
          const sf = state.sessionFallback?.[ok];
          if (!sf) return false;
          return Object.keys(sf.fallback).some(k => state.hours[k] && !inside(state.hours[k].hour))
            || Object.values(sf.velocityFallback ?? {}).some(fb => !inside(fb.hour))
            || Object.values(sf.reconciledFallback ?? {}).some(rec => state.hours[rec.toKey] && !inside(state.hours[rec.toKey].hour))
            || Object.values(sf.reconciledVelocityFallback ?? {}).some(rec => !inside(rec.counts.hour));
        });
        const hasPreservedOutOfWindowFallback = Boolean(
          (priorTracked && (
            Object.keys(priorTracked.fallback).length
            || Object.keys(priorTracked.velocityFallback ?? {}).length
            || Object.keys(priorTracked.reconciledFallback ?? {}).length
            || Object.keys(priorTracked.reconciledVelocityFallback ?? {}).length
          ))
          || hasOutOfWindowSessionFallback,
        );
        // Every in-window usage, velocity, and task_complete event incorporated
        // during a bounded backfill is deduplicated by `state.seen` (not by
        // `replayProgress`), so preserving the ordinary incremental cursor here
        // never suppresses deferred Antigravity responses (`pendingAg`) while
        // keeping out-of-window records and session fallback ownership intact.
        if (isBoundedBackfill && !aggregate && (sawOutOfWindow || hasPreservedOutOfWindowFallback)) {
          if (priorTracked) {
            const priorSess = priorTracked.context.session;
            if (!priorTracked.context.records) {
              for (const [k, v] of Object.entries(tracked.fallback)) {
                if ((state.hours[k]?.sessionKey || '') === (priorSess || 'unknown')) {
                  priorTracked.fallback[k] = v;
                  delete tracked.fallback[k];
                }
              }
              for (const [k, v] of Object.entries(tracked.velocityFallback ?? {})) {
                if ((v.sessionKey || '') === (priorSess || 'unknown')) {
                  (priorTracked.velocityFallback ??= {})[k] = v;
                  delete tracked.velocityFallback![k];
                }
              }
              if (tracked.velocityFallback && !Object.keys(tracked.velocityFallback).length) delete tracked.velocityFallback;
              if (priorTracked.fallbackLastReplyAt === undefined && tracked.fallbackLastReplyAt !== undefined) {
                priorTracked.fallbackLastReplyAt = tracked.fallbackLastReplyAt;
              }
            }
            if (
              Object.keys(tracked.fallback).length
              || tracked.velocityFallback
              || tracked.reconciledFallback
              || tracked.reconciledVelocityFallback
            ) {
              stashTrackedFallback(tracked, root.tool, ctx.session, file);
            }
            priorTracked.dev = stat.dev;
            state.files[file] = priorTracked;
            remember(priorTracked.mtime);
          } else {
            if (
              Object.keys(tracked.fallback).length
              || tracked.velocityFallback
              || tracked.reconciledFallback
              || tracked.reconciledVelocityFallback
            ) {
              stashTrackedFallback(tracked, root.tool, ctx.session, file);
            }
            tracked.offset = 0;
            tracked.size = 0;
            tracked.dev = stat.dev;
            tracked.ino = stat.ino;
            tracked.mtime = stat.mtimeMs;
            tracked.context = context(getAccount());
            delete tracked.evidenceOffset;
            delete tracked.evidenceContext;
            remember(stat.mtimeMs);
          }
          budgetTick();
          continue;
        }
        const finalOffset = futureStopOffset ?? result.offset;
        tracked.offset = finalOffset;
        if (velocityOnly) {
          const normal = retainedState.files[file];
          if (!normal || !sameDevice(normal.dev, stat.dev) || normal.ino !== stat.ino || normal.offset < finalOffset) {
            const previous = replayProgress[file];
            let start = startHour, end = endHour;
            const windows = (previous && sameDevice(previous.dev, stat.dev) && previous.ino === stat.ino ? previous.windows : []).filter(window => {
              if (window.offset === finalOffset && window.start <= end && window.end >= start) { start = Math.min(start, window.start); end = Math.max(end, window.end); return false; }
              return true;
            });
            replayProgress[file] = { dev: stat.dev, ino: stat.ino, windows: [...windows, { start, end, offset: finalOffset }] };
          }
        } else if (replayProgress[file]?.windows.every(window => window.offset <= finalOffset)) delete replayProgress[file];
        remember(stat.mtimeMs);
        if (futureStopOffset !== null && futureStopCtx) {
          tracked.context = futureStopCtx;
          if (evidence) { tracked.evidenceOffset = finalOffset; tracked.evidenceContext = futureStopEvidenceCtx; }
        } else if (evidence) {
          tracked.evidenceOffset = finalOffset; tracked.evidenceContext = evidenceContext;
        }
        tracked.dev = stat.dev; tracked.ino = stat.ino; tracked.size = stat.size; tracked.mtime = stat.mtimeMs;
        budgetTick();
      } catch (error) {
        onOutOfWindow = null;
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
    for (const rec of Object.values(state.reconciledHours ?? {})) if (rec.toKey === key) { rec.toKey = next; rec.row.accountKey = account; }
    markPending(next); markPending(key);
  }
  if (!velocityOnly) for (const [key, row] of Object.entries(state.velocity)) if (row.tool === 'claude_code' && row.accountKey === 'unknown' && row.replies) {
    const account = resolved.get(row.sessionKey) ?? accounts.resolve(launches.get(row.sessionKey)?.seat ?? '');
    if (account === 'unknown') continue;
    const next = digest(JSON.stringify([row.tool, account, row.model, row.sessionKey, Math.floor(Date.parse(row.hour) / HOUR), row.tier, row.effort]));
    const target = state.velocity[next] ??= { ...row, ...velocityCounts(), accountKey: account };
    for (const field of velocityFields) { target[field] += row[field]; row[field] = 0; }
    for (let i = 0; i < row.hist.length; i++) { target.hist[i] += row.hist[i]; row.hist[i] = 0; }
    for (const rec of Object.values(state.reconciledVelocity ?? {})) if (rec.toKey === key) { rec.toKey = next; rec.row.accountKey = account; }
    markVelocityPending(next); markVelocityPending(key);
  }
  // Reconcile open unattributed rows strictly when the same (tool, sessionKey)
  // has exactly one provable known model across persisted session evidence,
  // open state, and the current pass. If a second distinct model appears on a
  // later pass, retract prior provisional attributions back to unattributed.
  for (const row of Object.values(retainedState.hours)) if (row.requests) noteModel(row.tool, row.sessionKey, row.model);
  if (!velocityOnly && state.hours !== retainedState.hours) {
    for (const row of Object.values(state.hours)) if (row.requests) noteModel(row.tool, row.sessionKey, row.model);
  }
  for (const row of Object.values(state.velocity)) if (row.replies || row.turns) noteModel(row.tool, row.sessionKey, row.model);
  if (!velocityOnly) {
    for (const [fromKey, rec] of Object.entries(state.reconciledHours ?? {})) {
      const currentUnique = uniqueSessionModel(rec.row.tool, rec.row.sessionKey);
      if (currentUnique === rec.model) continue;
      const dest = state.hours[rec.toKey];
      if (dest) {
        for (const field of fields) dest[field] = Math.max(0, dest[field] - rec.counts[field]);
        markPending(rec.toKey);
      }
      const restored = state.hours[fromKey] ??= { ...rec.row, ...counts() };
      for (const field of fields) restored[field] = Math.min(Number.MAX_SAFE_INTEGER, restored[field] + rec.counts[field]);
      markPending(fromKey);
      for (const tracked of fallbackOwners()) {
        const recFb = tracked.reconciledFallback?.[fromKey];
        if (!recFb) continue;
        const currentFb = tracked.fallback[recFb.toKey];
        if (currentFb) {
          for (const field of fields) currentFb[field] = Math.max(0, currentFb[field] - recFb.counts[field]);
          if (zeroCounts(currentFb)) delete tracked.fallback[recFb.toKey];
        }
        const backFb = tracked.fallback[fromKey] ??= counts();
        for (const field of fields) backFb[field] += recFb.counts[field];
        delete tracked.reconciledFallback![fromKey];
        if (!Object.keys(tracked.reconciledFallback!).length) delete tracked.reconciledFallback;
      }
      delete state.reconciledHours![fromKey];
    }
    if (state.reconciledHours && !Object.keys(state.reconciledHours).length) delete state.reconciledHours;
    for (const [fromKey, rec] of Object.entries(state.reconciledVelocity ?? {})) {
      const currentUnique = uniqueSessionModel(rec.row.tool, rec.row.sessionKey);
      if (currentUnique === rec.model) continue;
      const dest = state.velocity[rec.toKey];
      if (dest) {
        for (const field of velocityFields) dest[field] = Math.max(0, dest[field] - rec.counts[field]);
        for (let i = 0; i < dest.hist.length; i++) dest.hist[i] = Math.max(0, dest.hist[i] - rec.counts.hist[i]);
        markVelocityPending(rec.toKey);
      }
      const restored = state.velocity[fromKey] ??= { ...rec.row, ...velocityCounts() };
      for (const field of velocityFields) restored[field] = Math.min(Number.MAX_SAFE_INTEGER, restored[field] + rec.counts[field]);
      for (let i = 0; i < restored.hist.length; i++) restored.hist[i] += rec.counts.hist[i];
      markVelocityPending(fromKey);
      for (const tracked of fallbackOwners()) {
        const recFb = tracked.reconciledVelocityFallback?.[fromKey];
        if (!recFb) continue;
        const currentFb = tracked.velocityFallback?.[recFb.toKey];
        if (currentFb) {
          for (const field of velocityFields) currentFb[field] = Math.max(0, currentFb[field] - recFb.counts[field]);
          for (let i = 0; i < currentFb.hist.length; i++) currentFb.hist[i] = Math.max(0, currentFb.hist[i] - recFb.counts.hist[i]);
          if (zeroVelocity(currentFb)) delete tracked.velocityFallback![recFb.toKey];
        }
        const backFb = (tracked.velocityFallback ??= {})[fromKey] ??= { ...rec.row, ...velocityCounts() };
        for (const field of velocityFields) backFb[field] += recFb.counts[field];
        for (let i = 0; i < backFb.hist.length; i++) backFb.hist[i] += recFb.counts.hist[i];
        delete tracked.reconciledVelocityFallback![fromKey];
        if (!Object.keys(tracked.reconciledVelocityFallback!).length) delete tracked.reconciledVelocityFallback;
      }
      delete state.reconciledVelocity![fromKey];
    }
    if (state.reconciledVelocity && !Object.keys(state.reconciledVelocity).length) delete state.reconciledVelocity;
  }
  if (!velocityOnly) for (const [key, row] of Object.entries(state.hours)) if (isUnattributedModel(row.model, row.tool) && row.requests) {
    const model = uniqueSessionModel(row.tool, row.sessionKey);
    if (!model) continue;
    const next = digest(JSON.stringify([row.tool, row.accountKey, model, row.sessionKey, Math.floor(Date.parse(row.hour) / HOUR)]));
    const target = state.hours[next] ??= { ...row, ...counts(), model };
    const delta: Counts = { requests: row.requests, freshInput: row.freshInput, cacheRead: row.cacheRead, cacheWrite: row.cacheWrite, output: row.output };
    for (const field of fields) { target[field] += delta[field]; row[field] = 0; }
    const existingRec = (state.reconciledHours ??= {})[key];
    if (existingRec && existingRec.toKey === next && existingRec.model === model) {
      for (const field of fields) existingRec.counts[field] += delta[field];
    } else {
      state.reconciledHours[key] = {
        fromKey: key, toKey: next, model, counts: delta,
        row: { hour: row.hour, tool: row.tool, accountKey: row.accountKey, model: row.model, sessionKey: row.sessionKey, projectHint: row.projectHint, projectSource: row.projectSource },
      };
    }
    for (const tracked of fallbackOwners()) {
      const fb = tracked.fallback[key];
      if (!fb) continue;
      const dest = tracked.fallback[next] ??= counts();
      for (const field of fields) dest[field] += fb[field];
      const recFb = (tracked.reconciledFallback ??= {})[key];
      if (recFb && recFb.toKey === next) {
        for (const field of fields) recFb.counts[field] += fb[field];
      } else {
        tracked.reconciledFallback[key] = { toKey: next, counts: { ...fb } };
      }
      delete tracked.fallback[key];
    }
    markPending(next); markPending(key);
  }
  const rebuiltVelocityReconciled: Record<string, ReconciledVelocity> = {};
  for (const [key, row] of Object.entries(state.velocity)) if (isUnattributedModel(row.model, row.tool) && (row.replies || row.turns) && (!velocityOnly || inside(row.hour))) {
    const model = uniqueSessionModel(row.tool, row.sessionKey);
    if (!model) continue;
    const effort = row.tool === 'antigravity' && row.effort === 'unknown' ? agEffort(model) : row.effort;
    const next = digest(JSON.stringify([row.tool, row.accountKey, model, row.sessionKey, Math.floor(Date.parse(row.hour) / HOUR), row.tier, effort]));
    const target = state.velocity[next] ??= { ...row, ...velocityCounts(), model, effort };
    const delta = copyVelocity(row);
    for (const field of velocityFields) { target[field] += delta[field]; row[field] = 0; }
    for (let i = 0; i < row.hist.length; i++) { target.hist[i] += delta.hist[i]; row.hist[i] = 0; }
    const recEntry: ReconciledVelocity = {
      fromKey: key, toKey: next, model, effort, counts: delta,
      row: { hour: row.hour, tool: row.tool, accountKey: row.accountKey, model: row.model, sessionKey: row.sessionKey, tier: row.tier, effort: row.effort },
    };
    if (velocityOnly) {
      const existingRec = rebuiltVelocityReconciled[key];
      if (existingRec && existingRec.toKey === next && existingRec.model === model) {
        for (const field of velocityFields) existingRec.counts[field] += delta[field];
        for (let i = 0; i < existingRec.counts.hist.length; i++) existingRec.counts.hist[i] += delta.hist[i];
      } else {
        rebuiltVelocityReconciled[key] = recEntry;
      }
    } else {
      const existingRec = (state.reconciledVelocity ??= {})[key];
      if (existingRec && existingRec.toKey === next && existingRec.model === model) {
        for (const field of velocityFields) existingRec.counts[field] += delta[field];
        for (let i = 0; i < existingRec.counts.hist.length; i++) existingRec.counts.hist[i] += delta.hist[i];
      } else {
        state.reconciledVelocity[key] = recEntry;
      }
    }
    for (const tracked of (velocityOnly ? Object.values(state.files) : fallbackOwners())) {
      const fb = tracked.velocityFallback?.[key];
      if (!fb) continue;
      const dest = tracked.velocityFallback![next] ??= { ...fb, ...velocityCounts(), model, effort };
      for (const field of velocityFields) dest[field] += fb[field];
      for (let i = 0; i < fb.hist.length; i++) dest.hist[i] += fb.hist[i];
      const recFb = (tracked.reconciledVelocityFallback ??= {})[key];
      if (recFb && recFb.toKey === next) {
        for (const field of velocityFields) recFb.counts[field] += fb[field];
        for (let i = 0; i < recFb.counts.hist.length; i++) recFb.counts.hist[i] += fb.hist[i];
      } else {
        tracked.reconciledVelocityFallback[key] = { toKey: next, counts: copyVelocity(fb) };
      }
      delete tracked.velocityFallback![key];
    }
    markVelocityPending(next); markVelocityPending(key);
  }
  // Also align any retained velocityFallback ledger keys whose state.velocity
  // source row was already reconciled to a known model during an earlier
  // velocityOnly replay (which cannot mutate retainedState.files directly).
  if (!velocityOnly) for (const tracked of fallbackOwners()) {
    for (const [key, fb] of Object.entries(tracked.velocityFallback ?? {})) {
      if (!isUnattributedModel(fb.model, fb.tool)) continue;
      const model = uniqueSessionModel(fb.tool, fb.sessionKey);
      if (!model) continue;
      const effort = fb.tool === 'antigravity' && fb.effort === 'unknown' ? agEffort(model) : fb.effort;
      const next = digest(JSON.stringify([fb.tool, fb.accountKey, model, fb.sessionKey, Math.floor(Date.parse(fb.hour) / HOUR), fb.tier, effort]));
      if (next === key) continue;
      const dest = tracked.velocityFallback![next] ??= { ...fb, ...velocityCounts(), model, effort };
      for (const field of velocityFields) dest[field] += fb[field];
      for (let i = 0; i < fb.hist.length; i++) dest.hist[i] += fb.hist[i];
      const recFb = (tracked.reconciledVelocityFallback ??= {})[key];
      if (recFb && recFb.toKey === next) {
        for (const field of velocityFields) recFb.counts[field] += fb[field];
        for (let i = 0; i < recFb.counts.hist.length; i++) recFb.counts.hist[i] += fb.hist[i];
      } else {
        tracked.reconciledVelocityFallback[key] = { toKey: next, counts: copyVelocity(fb) };
      }
      delete tracked.velocityFallback![key];
    }
  }
  for (const [key, row] of Object.entries(state.hours)) {
    const sdk = row.tool === 'claude_code' ? launches.get(row.sessionKey) : undefined;
    const tagged = projects.tags.get(row.tool + ':' + row.sessionKey) ?? projects.folderTags.get(row.tool + ':' + row.sessionKey) ?? (sdk?.project ? { project: sdk.project } : undefined);
    if (tagged && (row.projectHint !== tagged.project || row.projectSource !== 'launch_tag')) {
      row.projectHint = tagged.project; row.projectSource = 'launch_tag'; markPending(key);
    }
  }
  for (const session of Object.values(state.sessions)) {
    const sdk = session.tool === 'claude_code' ? launches.get(session.sessionKey) : undefined;
    const tagged = projects.tags.get(session.tool + ':' + session.sessionKey) ?? projects.folderTags.get(session.tool + ':' + session.sessionKey) ?? (sdk?.project ? { project: sdk.project } : undefined);
    if (tagged && session.projectHint !== tagged.project) { session.projectHint = tagged.project; session.folderLabel = null; state.metadataPending = true; }
  }
  if (since < cutoff) {
    prune(state, cutoff);
    for (const ids of [seen, evidenceSeen, velocitySeen]) ids?.remove(hour => hour * HOUR < cutoff);
    for (const [k, h] of Object.entries(retractedVelFallback)) if (h * HOUR < cutoff) delete retractedVelFallback[k];
    for (const [k, hours] of Object.entries(rebuiltSessionRecords)) {
      const kept = hours.filter(h => h * HOUR >= cutoff);
      if (kept.length) rebuiltSessionRecords[k] = kept;
      else delete rebuiltSessionRecords[k];
    }
  }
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
  if (!velocityOnly && !options.backfill) {
    // Only release velocitySeen IDs once the ordinary scan has actually
    // incorporated them into `state.seen`, so an intervening empty/unrelated
    // scan never drops replay protection.
    velocitySeen.removeIf(id => seen.has(id));
    // Release velocity-retraction witnesses once neither an active velocity
    // fallback ledger nor any uncaught-up velocitySeen ID in that hour remains.
    const activeVelFbKeys = new Set<string>();
    for (const [filePath, f] of Object.entries(state.files)) {
      for (const [k, fb] of Object.entries(f.velocityFallback ?? {})) {
        const base = `${sessionRecordKey(fb.tool, fb.sessionKey, filePath)}:${fb.hour}`;
        activeVelFbKeys.add(`${base}:${k}`);
        activeVelFbKeys.add(base);
      }
      for (const [fk, rec] of Object.entries(f.reconciledVelocityFallback ?? {})) {
        const base = `${sessionRecordKey(rec.counts.tool, rec.counts.sessionKey, filePath)}:${rec.counts.hour}`;
        activeVelFbKeys.add(`${base}:${fk}`);
        activeVelFbKeys.add(`${base}:${rec.toKey}`);
        activeVelFbKeys.add(base);
      }
    }
    for (const [sk, sf] of Object.entries(state.sessionFallback ?? {})) {
      for (const [k, fb] of Object.entries(sf.velocityFallback ?? {})) {
        const base = `${sk}:${fb.hour}`;
        activeVelFbKeys.add(`${base}:${k}`);
        activeVelFbKeys.add(base);
      }
      for (const [fk, rec] of Object.entries(sf.reconciledVelocityFallback ?? {})) {
        const base = `${sk}:${rec.counts.hour}`;
        activeVelFbKeys.add(`${base}:${fk}`);
        activeVelFbKeys.add(`${base}:${rec.toKey}`);
        activeVelFbKeys.add(base);
      }
    }
    for (const [sk, sf] of Object.entries(rebuiltVelFallback)) {
      for (const [k, fb] of Object.entries(sf.velocityFallback ?? {})) {
        const base = `${sk}:${fb.hour}`;
        activeVelFbKeys.add(`${base}:${k}`);
        activeVelFbKeys.add(base);
      }
      for (const [fk, rec] of Object.entries(sf.reconciledVelocityFallback ?? {})) {
        const base = `${sk}:${rec.counts.hour}`;
        activeVelFbKeys.add(`${base}:${fk}`);
        activeVelFbKeys.add(`${base}:${rec.toKey}`);
        activeVelFbKeys.add(base);
      }
    }
    for (const [rfKey, rfHour] of Object.entries(retractedVelFallback)) {
      if (rfHour * HOUR < cutoff || (!activeVelFbKeys.has(rfKey) && !velocitySeen.hasHour(rfHour))) {
        delete retractedVelFallback[rfKey];
      }
    }
  }
  velocitySeen.finish();
  const keptVelocitySeenPacked = velocitySeenState.velocitySeenPacked && Object.keys(velocitySeenState.velocitySeenPacked).length
    ? velocitySeenState.velocitySeenPacked
    : undefined;
  if (sdkStore(state)) hideSdkMetadata(state);
  state.version = sdkStore(state) ? 4 : 3;
  checkBudget();
  if (velocityOnly) {
    const prev = replayProgress[REBUILT_KEY];
    let start = startHour, end = endHour;
    const windows = (prev?.windows ?? []).filter(window => {
      if (window.start <= end && window.end >= start) { start = Math.min(start, window.start); end = Math.max(end, window.end); return false; }
      return true;
    });
    const reconciled = { ...rebuiltPriorReconciled, ...rebuiltVelocityReconciled };
    const nextVelFallback: Record<string, SessionFallback> = { ...rebuiltVelFallback };
    for (const [filePath, tracked] of Object.entries(state.files)) {
      for (const [k, v] of Object.entries(tracked.velocityFallback ?? {})) {
        const sk = sessionRecordKey(v.tool, v.sessionKey, filePath);
        const sf = nextVelFallback[sk] ??= { fallback: {} };
        const dest = (sf.velocityFallback ??= {})[k] ??= { ...v, ...velocityCounts() };
        for (const field of velocityFields) dest[field] += v[field];
        for (let i = 0; i < v.hist.length; i++) dest.hist[i] += v.hist[i];
        if (sf.fallbackLastReplyAt === undefined && tracked.fallbackLastReplyAt !== undefined) {
          sf.fallbackLastReplyAt = tracked.fallbackLastReplyAt;
        }
      }
      for (const [fromKey, recFb] of Object.entries(tracked.reconciledVelocityFallback ?? {})) {
        const sk = sessionRecordKey(recFb.counts.tool, recFb.counts.sessionKey, filePath);
        const sf = nextVelFallback[sk] ??= { fallback: {} };
        (sf.reconciledVelocityFallback ??= {})[fromKey] = { toKey: recFb.toKey, counts: copyVelocity(recFb.counts) };
      }
    }
    const liveReplayPendingAt: Record<string, number> = {};
    for (const [k, ts] of Object.entries(replayPendingAt)) if (state.velocityPending[k]) liveReplayPendingAt[k] = ts;
    const replayLastObserved = scanObservedAt ?? savedRebuiltLastObserved;
    replayProgress[REBUILT_KEY] = {
      dev: 0, ino: 0,
      windows: [...windows, { start, end, offset: 0 }],
      ...(Object.keys(reconciled).length ? { reconciled } : {}),
      ...(Object.keys(liveReplayPendingAt).length ? { pendingAt: liveReplayPendingAt } : {}),
      ...(replayLastObserved !== undefined ? { lastObservedMs: replayLastObserved } : {}),
      ...(keptVelocitySeenPacked ? { seenPacked: keptVelocitySeenPacked } : {}),
      ...(Object.keys(nextVelFallback).length ? { velocityFallback: nextVelFallback } : {}),
      ...(Object.keys(retractedVelFallback).length ? { retractedFallback: retractedVelFallback } : {}),
      ...(Object.keys(rebuiltSessionRecords).length ? { sessionRecords: rebuiltSessionRecords } : {}),
    };
  } else if (keptVelocitySeenPacked || Object.keys(rebuiltVelFallback).length || Object.keys(retractedVelFallback).length || Object.keys(rebuiltSessionRecords).length) {
    replayProgress[REBUILT_KEY] = {
      dev: 0, ino: 0, windows: [],
      ...(keptVelocitySeenPacked ? { seenPacked: keptVelocitySeenPacked } : {}),
      ...(Object.keys(rebuiltVelFallback).length ? { velocityFallback: rebuiltVelFallback } : {}),
      ...(Object.keys(retractedVelFallback).length ? { retractedFallback: retractedVelFallback } : {}),
      ...(Object.keys(rebuiltSessionRecords).length ? { sessionRecords: rebuiltSessionRecords } : {}),
    };
  } else {
    delete replayProgress[REBUILT_KEY];
  }
  const resultState = velocityOnly
    ? Object.assign(retainedState, { velocity: state.velocity, velocityPending: state.velocityPending })
    : state;
  if (Object.keys(replayProgress).length) resultState.velocityReplays = replayProgress; else delete resultState.velocityReplays;
  const rows = Object.values(resultState.hours);
  for (const [day, , row] of sdkRows(resultState)) for (const hour of sdkHours(day, row)) rows.push(hour);
  rows.sort((a, b) => a.hour < b.hour ? -1 : a.hour > b.hour ? 1 : a.tool < b.tool ? -1 : a.tool > b.tool ? 1 : a.sessionKey < b.sessionKey ? -1 : a.sessionKey > b.sessionKey ? 1 : 0);
  stats.rows = rows.length; stats.milliseconds = performance.now() - started; stats.peakMemoryBytes = peakMemory(); stats.read = ledger.summary(sdk);
  return { state: resultState, rows, stats };
}
