export type Tool = 'claude_code' | 'codex' | 'grok' | 'antigravity';
export type Counts = { requests: number; freshInput: number; cacheRead: number; cacheWrite: number; output: number };
export type PendingAg = { stamp: string; time: number; stepId: string; model: string; effort: string; tokens: Counts; replayed?: boolean };
export type Hour = Counts & { hour: string; tool: Tool; accountKey: string; model: string; sessionKey: string; projectHint: string | null; projectSource: 'launch_tag' | 'git_repo' | 'none' };
export type RepoTouch = { name: string; events: number };
export type ActionKind = 'edit' | 'shell' | 'read' | 'search' | 'web' | 'browser' | 'mcp' | 'agent' | 'other';
export type Actions = Record<ActionKind, number>;
export type Session = { tool: Tool; sessionKey: string; title: string | null; folderLabel: string | null; projectHint: string | null; firstSeen: string; lastSeen: string; gitBranch?: string | null; reposTouched?: RepoTouch[]; parentSessionKey?: string | null; entrypoint?: string | null; actions?: Actions | null };
export type EvidenceContext = { parentSessionKey?: string | null; ancestorHeader?: string; ancestorHeaders?: string[]; cwd: string; session: string; gitBranch?: string | null; time?: number };
export type Seat = { tool: Tool; accountKey: string; plan: string | null; usedPercent: number | null; windowMinutes: number | null; resetsAt: string | null; creditsBalance: string | null; observedAt: string };
export type SavedSessionContext = {
  model: string; cwd: string; account: string; title: string | null;
  previous?: Record<string, number>; records: boolean;
  tier?: string; effort?: string; lastInputAt?: number; lastReplyAt?: number; actions?: Actions;
  parentSessionKey?: string | null; ancestorHeader?: string; ancestorHeaders?: string[]; entrypoint?: string | null; turnId?: string | null;
};
export type Context = { ancestorHeader?: string; ancestorHeaders?: string[]; model: string; cwd: string; session: string; account: string; title: string | null; previous?: Record<string, number>; records: boolean; tier?: string; effort?: string; lastInputAt?: number; lastReplyAt?: number; parentSessionKey?: string | null; entrypoint?: string | null; turnId?: string | null; actions?: Actions; pendingAg?: PendingAg; sessionSaved?: Record<string, SavedSessionContext> };
export type ReconciledHour = { fromKey: string; toKey: string; model: string; counts: Counts; row: Omit<Hour, keyof Counts> };
export type ReconciledVelocity = {
  fromKey: string; toKey: string; model: string; effort: string;
  counts: Velocity;
  row: Pick<Velocity, 'hour' | 'tool' | 'accountKey' | 'model' | 'sessionKey' | 'tier' | 'effort'>;
};
export type SessionFallback = {
  fallback: Record<string, Counts>;
  velocityFallback?: Record<string, Velocity>;
  fallbackLastReplyAt?: number;
  reconciledFallback?: Record<string, { toKey: string; counts: Counts }>;
  reconciledVelocityFallback?: Record<string, { toKey: string; counts: Velocity }>;
};
export type FileState = {
  dev: number; ino: number; size: number; offset: number; mtime: number; context: Context;
  fallback: Record<string, Counts>; velocityFallback?: Record<string, Velocity>; fallbackLastReplyAt?: number;
  reconciledFallback?: Record<string, { toKey: string; counts: Counts }>;
  reconciledVelocityFallback?: Record<string, { toKey: string; counts: Velocity }>;
  evidenceOffset?: number; evidenceContext?: EvidenceContext;
};
// Glob roots retain compact UTC-day/session totals and separately pruned cursors.
export type SdkCursor = [dev: number, ino: number, size: number, offset: number, mtime: number];
// A plain cursor that left the window: the file was read to its end. Claude's
// transcript lease backdates kept sessions to seven days old, back inside the
// window; an unchanged file then needs no second read from byte 0.
export type SettledCursor = [dev: number, ino: number, size: number, hour: number];
export type SdkSession = [session: string, account: string, project: string | null, first: number, last: number, hours: Record<string, number[]>, pending: boolean];
export type Velocity = {
  hour: string; tool: Tool; accountKey: string; model: string; sessionKey: string; tier: string; effort: string;
  replies: number; freshInput: number; cacheRead: number; cacheWrite: number; output: number; reasoning: number;
  timed: number; sOut: number; sDur: number; sOutDur: number; sOut2: number; sDur2: number; hist: number[];
  turns: number; turnMs: number; ttftMs: number; ttftN: number;
};
export type State = {
  sdkFiles?: Record<string, SdkCursor>;
  sdkRoots?: Record<string, number>;
  sdkCommit?: number;
  sdk?: Record<string, Record<string, SdkSession>>;
  settled?: Record<string, SettledCursor>;
  version: 1 | 2 | 3 | 4; files: Record<string, FileState>; hours: Record<string, Hour>; velocity: Record<string, Velocity>; seen: Record<string, number>;
  velocityPending: Record<string, boolean>;
  velocityReplays?: Record<string, {
    dev: number; ino: number;
    windows: { start: number; end: number; offset: number }[];
    reconciled?: Record<string, ReconciledVelocity>;
    pendingAt?: Record<string, number>;
    lastObservedMs?: number;
    seenPacked?: Record<string, string>;
    velocityFallback?: Record<string, SessionFallback>;
    retractedFallback?: Record<string, number>;
    sessionRecords?: Record<string, number[]>;
  }>;
  sessionModels?: Record<string, string[]>;
  sessionFallback?: Record<string, SessionFallback>;
  sessionRecords?: Record<string, number[] | true>;
  velocitySessionRecords?: Record<string, number[]>;
  seenFormat?: 2 | 3 | 4;
  legacyFallbackFiles?: Record<string, string[]>;
  legacyCodexSessions?: string[];
  legacyExplicitFiles?: string[];
  reconciledHours?: Record<string, ReconciledHour>;
  reconciledVelocity?: Record<string, ReconciledVelocity>;
  sessions: Record<string, Session>; seats: Record<string, Seat>; pending: Record<string, boolean>;
  pendingAt?: Record<string, number>;
  velocityPendingAt?: Record<string, number>;
  lastObservedMs?: number;
  evidence?: Record<string, { repos: RepoTouch[]; gitBranch: string | null; branchAt: number; lastSeen: number }>;
  evidenceSeen?: Record<string, number>;
  seenPacked?: Record<string, string>; evidenceSeenPacked?: Record<string, string>;
  sessionAck?: string;
  metadataPending: boolean; lastSend: string | null; lastError: string | null; failures: number; nextSend: number;
  footprint: { milliseconds: number; peakMemoryBytes: number; stateBytes: number } | null;
};
export type AllowanceRow = {
  tool: 'claude_code' | 'codex'; accountKey: string; bucket: string; slot: string; plan: string | null; modelScope: string | null;
  windowSeconds: number | null; usedPercent: number | null; remainingPercent: number | null; resetsAt: string | null;
  resetPrecision: string | null; exhausted: boolean; accountState: string | null; observedAt: string;
};
/** One account's sign-in state, banked resets and credit balance at one
 * snapshot. Reset and credit IDs, titles and descriptions never leave the
 * reader; only counts, expiry instants, types, statuses and the balance do. */
export type AccountStatusRow = {
  tool: 'claude_code' | 'codex'; accountKey: string; observedAt: string; accountState: string | null;
  signedIn: boolean | null; authState: string | null;
  resets: { available: number | null; credits: { expiresAt: string | null; resetType: string | null; status: string | null }[] } | null;
  credits: { balance: string | null; hasCredits: boolean | null; unlimited: boolean | null } | null;
};
/** Account status rows wait in their own queue, sent in their own uploads, so
 * a cloud that predates them never holds back allowance readings. */
export type StatusOutbox = {
  pending: Record<string, AccountStatusRow>; seen: Record<string, string>;
  lastSend: string | null; lastError: string | null; failures: number; nextSend: number;
};
export type Outbox = {
  version: 1; pending: Record<string, AllowanceRow>; seen: Record<string, string>;
  lastSend: string | null; lastError: string | null; readError: string | null; failures: number; nextSend: number;
  status: StatusOutbox;
};
export type Config = { allowanceFile?: string; credentialsFrom?: string; endpoint?: string; roots?: (string | { tool: Tool; path: string })[]; rootsOnly?: boolean; velocityAccountMapFile?: string; sendSessionTitles?: boolean; sendFolderLabels?: boolean; sendEvidence?: boolean; sendVelocity?: boolean; dryRun?: boolean };
export type SourceFile = { file: string; stat: import('node:fs').Stats };
export type Source = { tool: Tool; path: string; aggregate?: boolean; files?: SourceFile[] };
export type Options = { home?: string; env?: Record<string, string | undefined>; config?: Config; state?: State; since?: string; until?: string; backfill?: boolean; velocityOnly?: boolean; now?: number; stateDir?: string; command?: string; dryRun?: boolean; discovered?: Source[]; sdkJournal?: (commit: import('./sdk-reader.js').SdkCommit) => void; sdkReset?: () => void; sdkWalk?: SdkWalker };
export type ReadEntry = { file: string; bytes: number; from: number; why: 'append' | 'new' | 'reset' | 'evidence' | 'replay' | 'sdk' };
export type SdkWalkStats = { roots: number; dirs: number; indexed: number; stat: number; files: number; walkMs: number; swept: boolean };
export type SdkWalker = { files(root: string, visited: Set<string>, since: number, home: string): Iterable<SourceFile>; stats(): SdkWalkStats };
/** Where a pass read its bytes; reader.log carries it with every pass. */
export type ReadSummary = { sources: Record<string, { files: number; read: number; bytes: number; settled?: number }>; top: ReadEntry[]; sdk?: SdkWalkStats & { readMs: number } };
export type LocalT3Stats = { files: number; rows: number; hit: boolean } | { error: string };
export type UploadReceipt = { startedAt: number; endedAt: number; outcome: 'ack' | 'failed'; wire: string; content: string; hours: number; velocity: number; sessions: number; seats: number };
export type Stats = { files: number; bytesRead: number; rows: number; sent: number; errors: number; milliseconds: number; peakMemoryBytes: number; stateBytes: number; read?: ReadSummary; t3Local?: LocalT3Stats; timing?: Record<string, number> };
export const HOUR = 3_600_000;
export const WINDOW = 8 * 24 * HOUR;
// A settled cursor outlives its last sighting by Claude's 30-day transcript retention.
export const SETTLED = 30 * 24 * HOUR;
// The serialized state ceiling. Loading holds the file's text and its parse at once
// (23 MB of heap for a 9.3 MB state), so the LaunchAgent's V8 heap is four times it.
export const MAX_STATE = 64 * 1024 * 1024;
export const HEAP_MB = 4 * MAX_STATE / 1024 / 1024;
export const counts = (): Counts => ({ requests: 0, freshInput: 0, cacheRead: 0, cacheWrite: 0, output: 0 });
export const actionCounts = (): Actions => ({ edit: 0, shell: 0, read: 0, search: 0, web: 0, browser: 0, mcp: 0, agent: 0, other: 0 });
export const fields = ['requests', 'freshInput', 'cacheRead', 'cacheWrite', 'output'] as const;
export const string = (x: unknown, max = 512): string => typeof x === 'string' ? x.slice(0, max) : '';
export const integer = (x: unknown): number => typeof x === 'number' && Number.isFinite(x) ? Math.max(0, Math.min(Number.MAX_SAFE_INTEGER, Math.trunc(x))) : 0;
export const peakMemory = (): number => process.resourceUsage().maxRSS * 1024;
// macOS APFS assigns st_dev dynamically on boot from BSD disk minor numbers
// (major 1: ((dev >>> 24) & 0xff) === 1), so a reboot or volume attach order
// change shifts st_dev across every tracked file on the same APFS volume while
// 64-bit APFS inodes remain persistent. Tolerate same-major Darwin APFS device
// shifts while keeping strict inode, size, and mtime invariants.
export const sameDevice = (saved: number, current: number, platform: NodeJS.Platform = process.platform): boolean => {
  if (saved === current) return true;
  if (platform !== 'darwin') return false;
  return Number.isInteger(saved) && Number.isInteger(current)
    && saved > 0 && current > 0
    && ((saved >>> 24) & 0xff) === 1
    && ((current >>> 24) & 0xff) === 1;
};
