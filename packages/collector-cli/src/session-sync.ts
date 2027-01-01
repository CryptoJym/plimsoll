import { openLedgerDatabase, ledgerConnectionWorkerSource } from "./ledger-connection";
import { buildWorkspaceEconomics } from "../../shared/src/economics/service";
import { usageFactFromEvent } from "../../shared/src/economics/event-adapter";
import type { Period,UsageFact } from "../../shared/src/economics/contracts";
import { createRequire } from "node:module";
import crypto from "node:crypto";
import { Worker } from "node:worker_threads";
import Database from "better-sqlite3";

import type { CollectorConfig } from "./config";
import { assertCollectorPrivacyMode, collectorBufferPath } from "./config";
import { deterministicEventId } from "./normalizer";
import { hasUnsafeOutboundString, sealOutboundSessionRow } from "./outbound-envelope";
import { BOUNDED_SQL_READ_PREDICATE, BoundedSqlReadError, boundedSqlRows } from "./bounded-sql-read";
import { TransportError } from "./http-transport";
import { SyncStorageBusyError, SyncStorageRetryController } from "./sqlite-contention";
import { terminalPrivacyEligibilitySql } from "./privacy-disposition";
import { POSTGRES_UUID_RE as DELIVERY_UUID_RE, RETENTION_DELIVERY_ID_WORKER_SOURCE } from "./delivery-id";
import { chunkHistoryEnvelopes, postHistoryBatch } from "./upload-history";
import { deliveryItemId } from "./delivery-ack";
import { pinnedUploadUrl } from "./http-transport";
import { MAX_EVENT_UPLOAD_BATCH_SIZE } from "./upload";
import {
  aiWorkSessionSyncBatchSchema,
  type AiWorkIngestBatch,
  type AiWorkSessionSyncRow,
} from "../../shared/src/index";
import {
  ensureSessionSummarySchema,
  listSessionSummaryPendingIds,
  sessionSummaryCurrent,
  updateSessionSummary,
  type SessionReadQuery,
  type SessionSnapshot,
  type SessionSummaryRead,
  type SessionSummaryUpdateResult,
} from "./session-summary";

export type { SessionSnapshot } from "./session-summary";
export { dischargeBlockedSessionWork } from "./session-summary";

/** Even a sustained event backlog must give the session planner a turn. */
export const SESSION_SYNC_MAX_DEFERRAL_MS = 60_000;
/** Cloud accepts at most this much database/collector clock displacement. */
export const SESSION_SYNC_MAX_CLOCK_SKEW_MS = 60_000;
/** Extra local scheduling slack after the cloud's latest possible commit. */
export const SESSION_SYNC_LEASE_SLACK_MS = 5_000;
/** The incremental uploader may retry lease acquisition for this long. */
const SESSION_SYNC_LEASE_ACQUISITION_BUDGET_MS = 1_000;

export function shouldDeferDaemonSessionSync(input: {
  batchCapReached: boolean;
  remainingDelivery: number;
  maxBatchesPerCycle: number;
  elapsedSinceLastSessionPassMs: number;
}): boolean {
  return input.batchCapReached &&
    input.remainingDelivery > input.maxBatchesPerCycle * MAX_EVENT_UPLOAD_BATCH_SIZE &&
    input.elapsedSinceLastSessionPassMs < SESSION_SYNC_MAX_DEFERRAL_MS;
}

/**
 * Session sync (issue 0037 / cloud Phase D1): the ledger stitches sessions
 * from events (session_id on every row — issue 0008's repo stitching rides
 * the same ids), but the hosted workspace's AiWorkSession table held 0 rows,
 * so per-session and per-person analytics had nothing to stand on. This
 * module recomputes one SNAPSHOT per session from the ledger and pushes it
 * over the existing ingest transport (postHistoryBatch — same auth, retries,
 * fail-closed semantics) as a `kind: "session_sync"` batch.
 *
 * Invariants (the upload-history house rules):
 * - Event rows are never marked. The daemon's live handle is borrowed for
 *   snapshot reads; the incremental path also stores one durable per-session
 *   accumulator/HWM and the existing `maintenance_state` horizon row so a
 *   restart can catch up without `upload-history --sessions`.
 * - Idempotency comes from deterministic session ids: the cloud upserts by
 *   id with a grow-only guard, so re-sending the same snapshots updates rows
 *   in place. The daemon horizon only remembers which local walk succeeded.
 * - Privacy parity: only canonical linkage hashes, privacy-safe actor aliases
 *   and typed counters cross. Raw non-UUID session ids are deterministically
 *   replaced and never leave the machine. The shared outbound sealer runs
 *   both while rows are built and immediately before batch construction.
 * - Honest numbers: costUsd sums PRICED events only; pricedEvents says how
 *   many. An unpriced session renders "unpriced" in the audit, never $0.00.
 */

/**
 * Postgres accepts any RFC-shaped hex UUID for a uuid column regardless of
 * version bits (the upload-history event-id rule). Session ids must follow
 * the SAME passthrough or the session row id stops matching what the event
 * lane stored: claude session ids (UUIDv4) live in events.session_id, codex
 * session ids (UUIDv7) live as their UUID value — both pass through verbatim.
 * Lowercased because Postgres normalizes uuid text output to
 * lowercase, keeping text-level joins exact.
 */
const POSTGRES_UUID_RE = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;

/**
 * Deterministic UUID for ledger session ids the cloud's uuid column would
 * reject. Same ledger id → same UUID on every run, so cloud upserts dedupe
 * re-sends without exporting the original. The namespace part
 * ("session-sync") is deliberately distinct from the event
 * lane's "workspace-backfill", so a session id that happens to equal some
 * event's raw id can never collide into the same derived UUID.
 */
export function ensureUuidSessionId(rawId: string): { id: string; derived: boolean } {
  if (POSTGRES_UUID_RE.test(rawId)) {
    return { id: rawId.toLowerCase(), derived: false };
  }
  return { id: deterministicEventId(["session-sync", rawId]), derived: true };
}

// better-sqlite3 steps synchronously. On a long-lived session, GROUP BY can
// spend minutes doing index-to-table lookups; keep that exact SQL and its
// SQLite aggregation semantics, but step it on a read-only worker connection.
const sessionReadWorkerSource = `
  const { parentPort, workerData } = require('node:worker_threads');
  const Database = require(workerData.sqliteModule);
  ${ledgerConnectionWorkerSource}
  const db = openLedgerDatabase(workerData.ledgerPath, { readonly: true, fileMustExist: true });
  ${RETENTION_DELIVERY_ID_WORKER_SOURCE}
  parentPort.on('message', (message) => {
    let timer;
    try {
      const rows = [];
      for (const query of message.queries) {
        if (Number.isFinite(query.maxMs) && query.maxMs > 0) {
          timer = setTimeout(() => db.interrupt(), query.maxMs);
        }
        rows.push(...db.prepare(query.sql).all(query.params));
        if (timer) { clearTimeout(timer); timer = undefined; }
      }
      parentPort.postMessage({ id: message.id, rows });
    } catch (error) {
      if (timer) clearTimeout(timer);
      parentPort.postMessage({
        id: message.id,
        error: error && error.code === 'SQLITE_INTERRUPT'
          ? 'session_summary_read_interrupted'
          : error && /^SQLITE_(BUSY|LOCKED)/.test(error.code)
          ? 'sync_storage_busy'
          : error instanceof Error ? error.message : String(error),
      });
    }
  });
`;

type SessionReadWorkerReply = { id: number; rows?: unknown[]; error?: string };

/** Reuse one read-only worker across all bounded session-summary slices. */
function createPersistentLedgerReader(ledger: Database.Database): {
  read: SessionSummaryRead;
  close: () => Promise<void>;
} {
  if (ledger.name === ":memory:") {
    return {
      read: async <T>(queries: SessionReadQuery[]) =>
        queries.flatMap(query => ledger.prepare(query.sql).all(query.params) as T[]),
      close: async () => {},
    };
  }
  const workerOptions = {
    eval: true,
    execArgv: [],
    workerData: {
      ledgerPath: ledger.name,
      sqliteModule: createRequire(import.meta.url).resolve("better-sqlite3"),
      postgresUuid: DELIVERY_UUID_RE,
    },
  };
  let nextId = 1;
  const pending = new Map<number, {
    resolve: (rows: unknown[]) => void;
    reject: (error: Error) => void;
    timer?: ReturnType<typeof setTimeout>;
  }>();
  let worker: Worker;
  let workerError: Error | null = null;
  let closed = false;
  let restartPromise: Promise<void> | null = null;
  const failPending = (error: Error) => {
    for (const waiter of pending.values()) {
      if (waiter.timer) clearTimeout(waiter.timer);
      waiter.reject(error);
    }
    pending.clear();
  };
  const spawnWorker = () => {
    const instance = new Worker(sessionReadWorkerSource, workerOptions);
    instance.on("message", (message: SessionReadWorkerReply) => {
      const waiter = pending.get(message.id);
      if (!waiter) return;
      pending.delete(message.id);
      if (waiter.timer) clearTimeout(waiter.timer);
      if (message.error) waiter.reject(new Error(message.error));
      else waiter.resolve(message.rows ?? []);
    });
    instance.on("error", (error) => {
      if (instance !== worker) return;
      workerError = error;
      failPending(error);
    });
    return instance;
  };
  worker = spawnWorker();
  const restartAfterTimeout = () => {
    const doomed = worker;
    failPending(new Error("session_summary_read_interrupted"));
    restartPromise = doomed.terminate().then(() => {
      if (!closed && worker === doomed) {
        workerError = null;
        worker = spawnWorker();
      }
    }).finally(() => {
      restartPromise = null;
    });
  };
  return {
    read: async <T>(queries: SessionReadQuery[]) => {
      if (restartPromise) await restartPromise;
      if (closed) throw new Error("session_summary_reader_closed");
      if (workerError) throw workerError;
      const id = nextId++;
      return new Promise<T[]>((resolve, reject) => {
        const maxMs = queries
          .map((query) => query.maxMs)
          .filter((value): value is number => typeof value === "number" && Number.isFinite(value) && value > 0)
          .sort((a, b) => a - b)[0];
        const waiter: {
          resolve: (rows: unknown[]) => void;
          reject: (error: Error) => void;
          timer?: ReturnType<typeof setTimeout>;
        } = {
          resolve: resolve as (rows: unknown[]) => void,
          reject,
        };
        if (maxMs !== undefined) {
          waiter.timer = setTimeout(() => {
            if (!pending.has(id)) return;
            restartAfterTimeout();
          }, maxMs);
        }
        pending.set(id, waiter);
        worker.postMessage({ id, queries });
      });
    },
    close: async () => {
      closed = true;
      if (restartPromise) await restartPromise;
      failPending(new Error("session_summary_reader_closed"));
      await worker.terminate();
    },
  };
}

/** Step read-only queries on a one-shot worker connection; rows of all queries, in order. */
export function readLedgerOffThread<T>(ledger: Database.Database, queries: SessionReadQuery[]): Promise<T[]> {
  if (queries.length === 0) return Promise.resolve([]);
  const reader = createPersistentLedgerReader(ledger);
  return reader.read<T>(queries).finally(() => reader.close());
}

/**
 * One aggregate row per session, recomputed from the ledger. Scope is
 * created_at <= until (the upload-history watermark semantics) so two runs
 * over the same --until see the IDENTICAL snapshot set — that is what makes
 * the idempotent re-run proof exact while the daemon keeps appending.
 *
 * A summary has project/account identity only when every event agrees.
 * Multi-project and failover sessions remain summaries; project economics
 * comes from collectSessionProjectAllocations, never dominant event counts. Sessions are single-source in
 * practice (one tool per session id) — max(source) only breaks impossible
 * ties deterministically.
 */
export function collectSessionSnapshots(
  ledger: Database.Database,
  options: { until: string; sessionIds?: string[] },
): SessionSnapshot[] {
  return sessionSnapshotQueries(ledger, options).flatMap(query =>
    ledger.prepare(query.sql).all(query.params) as SessionSnapshot[]);
}

function sessionSnapshotQueries(
  ledger: Database.Database,
  options: { until: string; sessionIds?: string[] },
): SessionReadQuery[] {
  // An explicit empty id list is "send nothing", never an omitted filter
  // (omitting sessionIds is the full walk). SQLite caps bind variables
  // (999 on conservative builds); chunk well under that cap.
  if (options.sessionIds && options.sessionIds.length === 0) return [];
  if (options.sessionIds && options.sessionIds.length > 400) {
    const out: SessionReadQuery[] = [];
    for (let start = 0; start < options.sessionIds.length; start += 400) {
      out.push(
        ...sessionSnapshotQueries(ledger, {
          until: options.until,
          sessionIds: options.sessionIds.slice(start, start + 400),
        }),
      );
    }
    return out;
  }

  const eventPrivacyEligible = terminalPrivacyEligibilitySql(ledger, "e");
  const filters: string[] = [
    "e.session_id is not null",
    eventPrivacyEligible,
    "e.created_at <= @until",
  ];
  const params: Record<string, unknown> = { until: options.until };
  if (options.sessionIds && options.sessionIds.length > 0) {
    const names = options.sessionIds.map((_, index) => `@sid${index}`);
    filters.push(`e.session_id in (${names.join(", ")})`);
    options.sessionIds.forEach((value, index) => {
      params[`sid${index}`] = value;
    });
  }

  return [{
    sql: `select
         e.session_id as sessionId,
         max(e.source) as source,
         min(e.observed_at) as startedAt,
         max(e.observed_at) as endedAt,
         count(*) as events,
         coalesce(sum(e.input_tokens), 0) as inputTokens,
         coalesce(sum(e.output_tokens), 0) as outputTokens,
         coalesce(sum(e.cache_read_tokens), 0) as cacheReadTokens,
         coalesce(sum(e.cache_creation_tokens), 0) as cacheCreationTokens,
         sum(case when e.cost_usd is not null then 1 else 0 end) as pricedEvents,
         coalesce(sum(e.cost_usd), 0) as costUsd,
         case when count(e.repo_hash) = count(*) and count(distinct e.repo_hash) = 1
           then min(e.repo_hash) else null end as repoHash,
         case when count(e.repo_hash) = count(*) and count(distinct e.repo_hash) = 1
           and count(e.branch_hash) = count(*) and count(distinct e.branch_hash) = 1
           then min(e.branch_hash) else null end as branchHash,
         case when count(e.account_hash) = count(*) and count(distinct e.account_hash) = 1
           then min(e.account_hash) else null end as accountHash
       from buffered_events e
       where ${filters.join(" and ")}
       group by e.session_id
       order by min(e.observed_at) asc`,
    params,
  }];
}

async function collectSessionSnapshotsOffThread(
  ledger: Database.Database,
  options: { until: string; sessionIds?: string[] },
): Promise<SessionSnapshot[]> {
  return readLedgerOffThread<SessionSnapshot>(ledger, sessionSnapshotQueries(ledger, options));
}

export type SessionSkipReason = "source_invalid" | "schema_invalid" | "forbidden_content";

export type NormalizedSessionRow =
  | { ok: true; row: AiWorkSessionSyncRow; bytes: number; idDerived: boolean }
  | { ok: false; reason: SessionSkipReason; detail: string };

/** Snapshot → wire row. Anything that fails the strict schema or carries a
 * forbidden metadata field is skipped with a reason — never silently. */
export function buildSessionSyncRow(snapshot: SessionSnapshot): NormalizedSessionRow {
  if (hasUnsafeOutboundString(snapshot.sessionId)) {
    return { ok: false, reason: "forbidden_content", detail: "unsafe session id" };
  }
  const ensured = ensureUuidSessionId(snapshot.sessionId);
  const metadata: Record<string, unknown> = {};
  if (snapshot.branchHash) metadata.branchHash = snapshot.branchHash;
  if (snapshot.accountHash) metadata.externalActorId = snapshot.accountHash;

  const candidate = {
    session: {
      id: ensured.id,
      source: snapshot.source,
      dataMode: "metadata",
      startedAt: snapshot.startedAt,
      endedAt: snapshot.endedAt,
      ...(snapshot.repoHash ? { projectKey: snapshot.repoHash } : {}),
      intent: "unknown",
      metadata,
    },
    totals: {
      events: snapshot.events,
      inputTokens: snapshot.inputTokens ?? 0,
      outputTokens: snapshot.outputTokens ?? 0,
      cacheReadTokens: snapshot.cacheReadTokens ?? 0,
      cacheCreationTokens: snapshot.cacheCreationTokens ?? 0,
      pricedEvents: snapshot.pricedEvents ?? 0,
      // Sums of float costs can pick up 1e-18-scale negative dust; clamp,
      // never invent: a session with no priced events keeps costUsd 0 AND
      // pricedEvents 0 — the audit renders that as "unpriced".
      costUsd: Math.max(0, snapshot.costUsd ?? 0),
    },
  };

  const sealed = sealOutboundSessionRow(candidate);
  if (!sealed.ok) {
    const sourceValid = [
      "anthropic_admin", "anthropic_usage", "claude_code", "codex", "grok",
      "github", "openai_usage", "manual", "unknown",
    ].includes(snapshot.source);
    const reason: SessionSkipReason = !sourceValid
      ? "source_invalid"
      : sealed.reason === "privacy"
        ? "forbidden_content"
        : "schema_invalid";
    return { ok: false, reason, detail: `shared outbound sealer: ${sealed.reason}` };
  }

  return {
    ok: true,
    row: sealed.row,
    bytes: Buffer.byteLength(JSON.stringify(sealed.row)),
    idDerived: ensured.derived,
  };
}

/** Distinct non-null session ids across just-uploaded event batches — the
 * daemon's "sessions touched since the last sync" set (no extra state). */
export function sessionIdsFromBatches(batches: Array<AiWorkIngestBatch | null>): string[] {
  const ids = new Set<string>();
  for (const batch of batches) {
    for (const entry of batch?.events ?? []) {
      const sessionId = entry.event.sessionId;
      if (typeof sessionId === "string" && sessionId.trim()) ids.add(sessionId);
    }
  }
  return [...ids];
}

/**
 * Durable daemon session-sync horizon (eco-6hoxj.70.1).
 *
 * The 5-minute path used to refresh only session ids from just-uploaded
 * event batches plus an in-memory pending set. A 503/budget failure that
 * outlived the process, or a ledger session whose events were already
 * marked uploaded, never entered a later touched window — hosted ingest
 * then had to be repaired with `upload-history --sessions`.
 *
 * The planner keeps that fast path and adds a ledger catch-up: until one
 * full walk succeeds, every cycle walks every eligible session; after that,
 * a cycle sends pending ids, just-uploaded batch ids, and sessions with
 * `created_at` after the last successful horizon. Restart reloads the row.
 */
export const DAEMON_SESSION_SYNC_STATE_KEY = "session_sync_daemon_v1";
export const DAEMON_SESSION_SYNC_SCHEMA_VERSION = 1 as const;
const MAX_PENDING_SESSION_IDS = 8_000;
const SESSION_ID_PAGE_SIZE = 5_000;
const MAX_SESSION_ID_CHARS = 128;

export type DaemonSessionSyncState = {
  schemaVersion: typeof DAEMON_SESSION_SYNC_SCHEMA_VERSION;
  /** False until a full walk uploads complete summaries and carries the rest. */
  caughtUp: boolean;
  lastSuccessfulUntil: string | null;
  pendingSessionIds: string[];
  /** Explicit cloud rejections are retained locally and excluded from the
   * next automatic walk. They are not counted as acknowledged progress. */
  blockedSessionIds?: string[];
  /** Bounded diagnostics for unfinished reads; removed when the id completes. */
  pendingSessionReads?: Array<{ sessionId: string; reason: string; cycles: number }>;
  clockSkewRefusalStreak?: number;
  clockSkewServerTime?: string | null;
  clockSkewRetryAt?: string | null;
};

export type DaemonSessionSyncPlan = {
  skip: boolean;
  /** Omit (undefined) for a full walk; otherwise the incremental id set. */
  sessionIds: string[] | undefined;
  until: string;
  reason: "full_catchup" | "incremental" | "skip";
  state: DaemonSessionSyncState;
};

export function emptyDaemonSessionSyncState(): DaemonSessionSyncState {
  return {
    schemaVersion: DAEMON_SESSION_SYNC_SCHEMA_VERSION,
    caughtUp: false,
    lastSuccessfulUntil: null,
    pendingSessionIds: [],
    blockedSessionIds: [],
    pendingSessionReads: [],
    clockSkewRefusalStreak: 0,
    clockSkewServerTime: null,
    clockSkewRetryAt: null,
  };
}

function ensureSessionSyncStateTable(db: Database.Database) {
  db.exec(`
    create table if not exists maintenance_state (
      key text primary key,
      value text not null,
      updated_at text not null
    );
  `);
}

function sanitizeSessionIds(ids: unknown): string[] | null {
  if (!Array.isArray(ids)) return null;
  if (ids.length > MAX_PENDING_SESSION_IDS) return null;
  const unique: string[] = [];
  const seen = new Set<string>();
  for (const value of ids) {
    if (typeof value !== "string") return null;
    const id = value.trim();
    if (!id || id.length > MAX_SESSION_ID_CHARS) return null;
    if (seen.has(id)) continue;
    seen.add(id);
    unique.push(id);
  }
  return unique;
}

function mergeSessionIds(...groups: Array<Iterable<string>>): string[] {
  const seen = new Set<string>();
  const out: string[] = [];
  for (const group of groups) {
    for (const value of group) {
      const id = value.trim();
      if (!id || id.length > MAX_SESSION_ID_CHARS || seen.has(id)) continue;
      seen.add(id);
      out.push(id);
    }
  }
  return out;
}

function sanitizePendingSessionReads(value: unknown, pendingIds: string[]):
  NonNullable<DaemonSessionSyncState["pendingSessionReads"]> {
  if (!Array.isArray(value)) return [];
  const pending = new Set(pendingIds);
  const seen = new Set<string>();
  return value.slice(0, MAX_PENDING_SESSION_IDS).filter((entry) => {
    if (!entry || typeof entry.sessionId !== "string" || !pending.has(entry.sessionId) ||
        seen.has(entry.sessionId) || typeof entry.reason !== "string" ||
        !/^[a-z0-9_]{1,96}$/.test(entry.reason) || !Number.isSafeInteger(entry.cycles) ||
        entry.cycles < 1) return false;
    seen.add(entry.sessionId);
    return true;
  }).map(({ sessionId, reason, cycles }) => ({ sessionId, reason, cycles: Math.min(cycles, 65_535) }));
}

export function loadDaemonSessionSyncState(db: Database.Database): DaemonSessionSyncState {
  const empty = emptyDaemonSessionSyncState();
  try {
    ensureSessionSyncStateTable(db);
    const row = db.prepare("select value from maintenance_state where key = ?").get(
      DAEMON_SESSION_SYNC_STATE_KEY,
    ) as { value?: unknown } | undefined;
    if (!row || typeof row.value !== "string") return empty;
    const parsed = JSON.parse(row.value) as {
      schemaVersion?: unknown;
      caughtUp?: unknown;
      lastSuccessfulUntil?: unknown;
      pendingSessionIds?: unknown;
      blockedSessionIds?: unknown;
      pendingSessionReads?: unknown;
      clockSkewRefusalStreak?: unknown;
      clockSkewServerTime?: unknown;
      clockSkewRetryAt?: unknown;
    };
    const pendingSessionIds = sanitizeSessionIds(parsed.pendingSessionIds);
    const blockedSessionIds = parsed.blockedSessionIds === undefined
      ? []
      : sanitizeSessionIds(parsed.blockedSessionIds);
    if (
      parsed?.schemaVersion !== DAEMON_SESSION_SYNC_SCHEMA_VERSION ||
      typeof parsed.caughtUp !== "boolean" ||
      pendingSessionIds === null ||
      blockedSessionIds === null ||
      !(parsed.lastSuccessfulUntil === null || typeof parsed.lastSuccessfulUntil === "string")
    ) {
      return empty;
    }
    if (
      typeof parsed.lastSuccessfulUntil === "string" &&
      Number.isNaN(Date.parse(parsed.lastSuccessfulUntil))
    ) {
      return empty;
    }
    return {
      schemaVersion: DAEMON_SESSION_SYNC_SCHEMA_VERSION,
      caughtUp: parsed.caughtUp,
      lastSuccessfulUntil: parsed.lastSuccessfulUntil,
      pendingSessionIds,
      blockedSessionIds,
      pendingSessionReads: sanitizePendingSessionReads(parsed.pendingSessionReads, pendingSessionIds),
      clockSkewRefusalStreak: Number.isSafeInteger(parsed.clockSkewRefusalStreak) &&
        Number(parsed.clockSkewRefusalStreak) >= 0 ? Math.min(3, Number(parsed.clockSkewRefusalStreak)) : 0,
      clockSkewServerTime: typeof parsed.clockSkewServerTime === "string" &&
        parsed.clockSkewServerTime.length <= 40 && !Number.isNaN(Date.parse(parsed.clockSkewServerTime))
        ? new Date(parsed.clockSkewServerTime).toISOString() : null,
      clockSkewRetryAt: typeof parsed.clockSkewRetryAt === "string" &&
        !Number.isNaN(Date.parse(parsed.clockSkewRetryAt)) ? parsed.clockSkewRetryAt : null,
    };
  } catch {
    return empty;
  }
}

export function saveDaemonSessionSyncState(
  db: Database.Database,
  state: DaemonSessionSyncState,
): void {
  ensureSessionSyncStateTable(db);
  const pendingSessionIds = sanitizeSessionIds(state.pendingSessionIds);
  const blockedSessionIds = sanitizeSessionIds(state.blockedSessionIds ?? []);
  const record: DaemonSessionSyncState =
    pendingSessionIds === null || blockedSessionIds === null
      ? emptyDaemonSessionSyncState()
      : {
          schemaVersion: DAEMON_SESSION_SYNC_SCHEMA_VERSION,
          caughtUp: Boolean(state.caughtUp),
          lastSuccessfulUntil: state.lastSuccessfulUntil,
          pendingSessionIds,
          blockedSessionIds,
          pendingSessionReads: sanitizePendingSessionReads(state.pendingSessionReads, pendingSessionIds),
          clockSkewRefusalStreak: Math.max(0, Math.min(3, state.clockSkewRefusalStreak ?? 0)),
          clockSkewServerTime: state.clockSkewServerTime ?? null,
          clockSkewRetryAt: state.clockSkewRetryAt ?? null,
        };
  db.prepare(
    `insert into maintenance_state (key, value, updated_at) values (?, ?, ?)
     on conflict(key) do update set value = excluded.value, updated_at = excluded.updated_at`,
  ).run(DAEMON_SESSION_SYNC_STATE_KEY, JSON.stringify(record), new Date().toISOString());
}

/** A capped durable streak gives operators a reason after three refusals. */
export function recordSessionSyncSettlement(
  state: DaemonSessionSyncState,
  settlement: SessionSyncResult["settlements"][number],
  nowMs = Date.now(),
): DaemonSessionSyncState {
  if (settlement.status !== "clock_skew") {
    return { ...state, clockSkewRefusalStreak: 0, clockSkewServerTime: null,
      clockSkewRetryAt: null };
  }
  const streak = Math.min(3, (state.clockSkewRefusalStreak ?? 0) + 1);
  const retryMs = Math.min(300_000, 1_000 * 2 ** streak);
  return { ...state, clockSkewRefusalStreak: streak,
    clockSkewServerTime: settlement.serverTime ?? null,
    clockSkewRetryAt: new Date(nowMs + retryMs).toISOString() };
}

export function sessionSyncClockSkewStatus(state: DaemonSessionSyncState) {
  return state.clockSkewRefusalStreak && state.clockSkewRefusalStreak >= 3
    ? { reason: "clock_skew" as const, refusalStreak: state.clockSkewRefusalStreak,
        serverTime: state.clockSkewServerTime ?? null, retryAt: state.clockSkewRetryAt ?? null }
    : null;
}

/** Retry only the local durable carry write; never replay a network send. */
export async function saveDaemonSessionSyncStateWithRetry(
  db: Database.Database,
  state: DaemonSessionSyncState,
  retry: SyncStorageRetryController,
): Promise<void> {
  await retry.run(() => saveDaemonSessionSyncState(db, state));
}

/** Eligible ledger session ids, optionally only those with created_at after `since`. */
export function listLedgerSessionIds(
  ledger: Database.Database,
  options: { until: string; since?: string | null; extraIds?: string[]; excludedIds?: string[] },
): string[] {
  const query = ledgerSessionIdsQuery(ledger, options);
  query.sql += ` and ${BOUNDED_SQL_READ_PREDICATE} order by e.session_id asc limit @limit`;
  query.params.limit = SESSION_ID_PAGE_SIZE + 1;
  const rows = boundedSqlRows<{ sessionId: string }>(
    ledger, query.sql, query.params, SESSION_ID_PAGE_SIZE,
  );
  const excluded = new Set(options.excludedIds ?? []);
  return mergeSessionIds(rows.map(row => row.sessionId), options.extraIds ?? [])
    .filter((id) => !excluded.has(id));
}

function ledgerSessionIdsQuery(
  ledger: Database.Database,
  options: { until: string; since?: string | null },
): SessionReadQuery {
  const eventPrivacyEligible = terminalPrivacyEligibilitySql(ledger, "e");
  const filters: string[] = [
    "e.session_id is not null",
    eventPrivacyEligible,
    "e.created_at <= @until",
  ];
  const params: Record<string, unknown> = { until: options.until };
  if (options.since) {
    filters.push("e.created_at > @since");
    params.since = options.since;
  }
  return {
    sql: `select distinct e.session_id as sessionId
       from buffered_events e
       where ${filters.join(" and ")}`,
    params,
  };
}

/**
 * Decide which sessions this daemon cycle must push. `sessionIds: undefined`
 * means a full walk (the first catch-up). An empty incremental set skips.
 */
export function planDaemonSessionSync(input: {
  db: Database.Database;
  state: DaemonSessionSyncState;
  uploadedBatches: Array<AiWorkIngestBatch | null>;
  until: string;
  /** Precomputed off-thread for the daemon; omitted by synchronous callers. */
  ledgerSessionIds?: string[];
}): DaemonSessionSyncPlan {
  const until = input.until;
  const fromBatches = sessionIdsFromBatches(input.uploadedBatches);
  const blocked = mergeSessionIds(input.state.blockedSessionIds ?? []);
  const blockedSet = new Set(blocked);
  const fullWalk = (pending: string[]): DaemonSessionSyncPlan => ({
    skip: false, sessionIds: undefined, until, reason: "full_catchup",
    state: { ...input.state, caughtUp: false, pendingSessionIds: pending, blockedSessionIds: blocked },
  });
  let summaryPending: string[];
  try {
    summaryPending = listSessionSummaryPendingIds(input.db, until, MAX_PENDING_SESSION_IDS);
  } catch (error) {
    if (!(error instanceof BoundedSqlReadError)) throw error;
    return fullWalk(mergeSessionIds(input.state.pendingSessionIds, fromBatches)
      .filter((id) => !blockedSet.has(id)));
  }
  const pending = mergeSessionIds(input.state.pendingSessionIds, fromBatches, summaryPending)
    .filter((id) => !blockedSet.has(id));
  if (!input.state.caughtUp) {
    return {
      skip: false,
      // Keep the full snapshot walk off the intake thread. runSessionSync
      // filters blocked sessions from the worker result before any payload
      // is sent, so a blocked id never becomes acknowledged progress.
      sessionIds: undefined,
      until,
      reason: "full_catchup",
      state: { ...input.state, pendingSessionIds: pending, blockedSessionIds: blocked },
    };
  }
  let sessionIds: string[];
  try {
    sessionIds = input.ledgerSessionIds === undefined
      ? listLedgerSessionIds(input.db, {
        until,
        since: input.state.lastSuccessfulUntil,
        extraIds: pending,
        excludedIds: blocked,
      })
      : mergeSessionIds(input.ledgerSessionIds, pending).filter((id) => !blockedSet.has(id));
  } catch (error) {
    if (!(error instanceof BoundedSqlReadError)) throw error;
    return fullWalk(pending);
  }
  if (sessionIds.length === 0) {
    return {
      skip: true,
      sessionIds: [],
      until,
      reason: "skip",
      state: { ...input.state, pendingSessionIds: [], blockedSessionIds: blocked },
    };
  }
  if (sessionIds.length > MAX_PENDING_SESSION_IDS) {
    return {
      skip: false,
      sessionIds: undefined,
      until,
      reason: "full_catchup",
      state: { ...input.state, caughtUp: false, pendingSessionIds: pending, blockedSessionIds: blocked },
    };
  }
  return {
    skip: false,
    sessionIds,
    until,
    reason: "incremental",
    state: { ...input.state, pendingSessionIds: sessionIds, blockedSessionIds: blocked },
  };
}

/** Daemon planner's distinct-id scan, without blocking HTTP intake. */
export async function listLedgerSessionIdsOffThread(
  ledger: Database.Database,
  options: { until: string; since?: string | null; excludedIds?: string[]; maxIds?: number;
    allSessions?: boolean; afterId?: string | null; proofReadMaxMs?: number },
): Promise<string[]> {
  if (options.proofReadMaxMs !== undefined && !process.env.PLIMSOLL_PROOF_ROOT) {
    throw new Error("proof_session_id_read_requires_disposable_root");
  }
  if (options.proofReadMaxMs !== undefined &&
      (!Number.isSafeInteger(options.proofReadMaxMs) || options.proofReadMaxMs < 250)) {
    throw new Error("proof_session_id_read_deadline_invalid");
  }
  const readMaxMs = options.proofReadMaxMs ?? 250;
  const excluded = new Set(options.excludedIds ?? []);
  // The planner only needs an overflow signal; a full catch-up needs every
  // session. Reuse one worker across bounded pages rather than opening a new
  // SQLite connection per page on large ledgers.
  const maxIds = options.maxIds ?? MAX_PENDING_SESSION_IDS + 1;
  const ids: string[] = [];
  const seen = new Set<string>();
  let cursor: string | null = options.afterId ?? null;
  let createdCursor: string | null = options.since ?? null;
  let idCursor: string | null = null;
  const reader = createPersistentLedgerReader(ledger);
  try {
    for (;;) {
      const pageSize = options.allSessions
        ? Math.min(SESSION_ID_PAGE_SIZE, Math.max(1, maxIds - ids.length))
        : 512;
      // A full migration seeks distinct ids through idx_events_session. The
      // normal delta path instead seeks (created_at,id) through the existing
      // retention index. Its former DISTINCT/privacy query chose the privacy
      // index on Studio0, inspected millions of old rows, and hit 250 ms on
      // every cycle before summary setup could even begin. Summaries apply the
      // authoritative privacy predicate after these candidate ids are found.
      const query: SessionReadQuery = options.allSessions ? {
        sql: `with recursive session_ids(session_id) as (
          select min(session_id) from buffered_events indexed by idx_events_session
            where ${cursor === null ? "session_id is not null" : "session_id > @cursor"}
          union all
          select (select min(session_id) from buffered_events indexed by idx_events_session
            where session_id > session_ids.session_id)
          from session_ids where session_id is not null
        ) select session_id as sessionId from session_ids
          where session_id is not null limit @pageSize`,
        params: { cursor, pageSize }, maxMs: readMaxMs,
      } : {
        sql: `select e.created_at as createdAt, e.id, e.session_id as sessionId
          from buffered_events e indexed by idx_events_retention
          where e.created_at <= @until
            and (e.created_at > @createdCursor
              or (e.created_at = @createdCursor and e.id > @idCursor))
          order by e.created_at, e.id limit @pageSize`,
        params: { until: options.until, createdCursor: createdCursor ?? "", idCursor: idCursor ?? "", pageSize },
        maxMs: readMaxMs,
      };
      const rows = await reader.read<{ sessionId: string | null; createdAt?: string; id?: string }>([query]);
      for (const row of rows) {
        if (row.sessionId !== null && !excluded.has(row.sessionId) && !seen.has(row.sessionId)) {
          seen.add(row.sessionId);
          ids.push(row.sessionId);
          if (ids.length >= maxIds) return ids;
        }
      }
      if (rows.length < pageSize) return ids;
      const last = rows[rows.length - 1]!;
      if (options.allSessions) cursor = last.sessionId;
      else { createdCursor = last.createdAt!; idCursor = last.id!; }
      await new Promise<void>((resolve) => setImmediate(resolve));
    }
  } finally {
    await reader.close();
  }
}

export const LEGACY_SESSION_SUMMARY_REBUILD_KEY = "session_summary_legacy_rebuild_v1";
export type LegacySessionSummaryRebuildState = {
  schemaVersion: 1;
  phase: "scan" | "pending" | "done";
  startedAt: string;
  cursor: string | null;
  pendingCursor: string | null;
  scanned: number;
  passes: number;
  rawRowsAtStart: number;
  rowsRead: number;
};

function readLegacyRebuildState(db: Database.Database): LegacySessionSummaryRebuildState | null {
  const row = db.prepare("select value from maintenance_state where key = ?")
    .get(LEGACY_SESSION_SUMMARY_REBUILD_KEY) as { value: string } | undefined;
  if (!row) return null;
  const state = JSON.parse(row.value) as LegacySessionSummaryRebuildState;
  if (state.schemaVersion !== 1 || !["scan", "pending", "done"].includes(state.phase) ||
      !Number.isSafeInteger(state.scanned) || state.scanned < 0 ||
      !Number.isSafeInteger(state.passes) || state.passes < 0 ||
      !Number.isSafeInteger(state.rawRowsAtStart) || state.rawRowsAtStart < 0 ||
      !Number.isSafeInteger(state.rowsRead) || state.rowsRead < 0 ||
      (state.cursor !== null && typeof state.cursor !== "string") ||
      (state.pendingCursor !== null && typeof state.pendingCursor !== "string") ||
      Number.isNaN(Date.parse(state.startedAt))) {
    throw new Error("legacy_session_summary_rebuild_state_invalid");
  }
  return state;
}

function saveLegacyRebuildState(db: Database.Database, state: LegacySessionSummaryRebuildState): void {
  db.prepare(`insert into maintenance_state (key, value, updated_at) values (?, ?, ?)
    on conflict(key) do update set value = excluded.value, updated_at = excluded.updated_at`)
    .run(LEGACY_SESSION_SUMMARY_REBUILD_KEY, JSON.stringify(state), new Date().toISOString());
}

/** Record the need for a legacy scan before creating summary tables, so a
 * crash between those two steps cannot make the migration disappear. */
export function beginLegacySessionSummaryRebuild(db: Database.Database): LegacySessionSummaryRebuildState | null {
  ensureSessionSyncStateTable(db);
  const existing = readLegacyRebuildState(db);
  if (existing) return existing;
  const summaryPresent = Boolean(db.prepare(`select 1 from sqlite_master
    where type='table' and name='session_sync_summary_control' limit 1`).get());
  if (summaryPresent) return null;
  const state: LegacySessionSummaryRebuildState = {
    schemaVersion: 1, phase: "scan", startedAt: new Date().toISOString(),
    cursor: null, pendingCursor: null, scanned: 0, passes: 0,
    rawRowsAtStart: (db.prepare("select max(rowid) as n from buffered_events")
      .get() as { n: number | null }).n ?? 0, rowsRead: 0,
  };
  saveLegacyRebuildState(db, state);
  return state;
}

/** One bounded, durable migration step. It runs after the ordinary daemon
 * sync pass, so its historical work cannot starve current session uploads.
 * runSessionSync reads on a worker, commits one short transaction per summary
 * slice, and yields to intake between ids. The cursor advances only after the
 * summary writes and accepted network batches; incomplete ids stay in the
 * summary state table for the pending phase. */
export async function advanceLegacySessionSummaryRebuild(
  config: CollectorConfig,
  db: Database.Database,
  options: Pick<SessionSyncOptions, "fetchImpl" | "sleep" | "summaryMaxRows" | "summaryMaxMs"> &
    { maxSessionIds?: number; writeRetry?: SyncStorageRetryController } = {},
): Promise<{ state: LegacySessionSummaryRebuildState | null; result: SessionSyncResult | null; ids: string[] }> {
  const writeRetry = options.writeRetry ?? new SyncStorageRetryController({
    budgetMs: 1_000,
    ...(options.sleep === undefined ? {} : { sleep: options.sleep }),
  });
  const state = await writeRetry.run(() => beginLegacySessionSummaryRebuild(db));
  if (!state || state.phase === "done") return { state, result: null, ids: [] };
  await writeRetry.run(() => ensureSessionSummarySchema(db));
  // A summary can be complete when an append makes its upload fence stale.
  // Keep every unsent legacy id here, independent of the summary's local
  // complete flag, until an accepted pass settles it.
  await writeRetry.run(() => db.exec(`create table if not exists session_sync_legacy_rebuild_pending (
    session_id text primary key
  )`));
  const maxSessionIds = Math.max(1, Math.min(Math.trunc(options.maxSessionIds ?? 32), 32));
  let ids: string[];
  if (state.phase === "scan") {
    ids = await listLedgerSessionIdsOffThread(db, {
      until: new Date().toISOString(), allSessions: true,
      afterId: state.cursor, maxIds: maxSessionIds,
    });
    if (ids.length === 0) {
      const nextState: LegacySessionSummaryRebuildState = {
        ...state,
        phase: "pending",
        pendingCursor: null,
      };
      await writeRetry.run(() => saveLegacyRebuildState(db, nextState));
      return { state: nextState, result: null, ids };
    }
  } else {
    const pending = (after: string | null) => db.prepare(`select session_id as sessionId
      from session_sync_legacy_rebuild_pending where session_id > ?
      order by session_id limit ?`).all(after ?? "", maxSessionIds) as Array<{ sessionId: string }>;
    let rows = pending(state.pendingCursor);
    if (rows.length === 0) rows = pending(null);
    ids = rows.map((row) => row.sessionId);
    if (ids.length === 0) {
      const nextState: LegacySessionSummaryRebuildState = { ...state, phase: "done" };
      await writeRetry.run(() => saveLegacyRebuildState(db, nextState));
      return { state: nextState, result: null, ids };
    }
  }
  const result = await runSessionSync(config, {
    ledgerDb: db, incremental: true, sessionIds: ids,
    until: new Date().toISOString(), summaryMaxRows: options.summaryMaxRows ?? 5_000,
    ...(options.summaryMaxMs === undefined ? {} : { summaryMaxMs: options.summaryMaxMs }),
    ...(options.fetchImpl === undefined ? {} : { fetchImpl: options.fetchImpl }),
    ...(options.sleep === undefined ? {} : { sleep: options.sleep }),
    log: () => undefined,
  });
  if (!result.ok) return { state, result, ids };
  // Cursor and pending queue commit together. A crash before this transaction
  // replays the same idempotent batch; afterward every unfinished id is durable.
  const nextState: LegacySessionSummaryRebuildState = {
    ...state,
    ...(state.phase === "scan"
      ? { cursor: ids[ids.length - 1]!, scanned: state.scanned + ids.length }
      : { pendingCursor: ids[ids.length - 1]! }),
    passes: state.passes + 1,
    rowsRead: state.rowsRead + result.summaryStats.rowsRead,
  };
  await writeRetry.run(() => db.transaction(() => {
    const unfinished = new Set(result.pendingSummarySessionIds);
    const addPending = db.prepare("insert or ignore into session_sync_legacy_rebuild_pending (session_id) values (?)");
    const removePending = db.prepare("delete from session_sync_legacy_rebuild_pending where session_id = ?");
    for (const id of ids) {
      if (unfinished.has(id)) addPending.run(id);
      else removePending.run(id);
    }
    saveLegacyRebuildState(db, nextState);
  }).immediate());
  return { state: nextState, result, ids };
}

export function commitDaemonSessionSyncSuccess(
  state: DaemonSessionSyncState,
  until: string,
  newlyBlockedSessionIds: string[] = [],
): DaemonSessionSyncState {
  const blockedSessionIds = mergeSessionIds(
    state.blockedSessionIds ?? [],
    newlyBlockedSessionIds,
  );
  return {
    schemaVersion: DAEMON_SESSION_SYNC_SCHEMA_VERSION,
    caughtUp: true,
    lastSuccessfulUntil: until,
    pendingSessionIds: [],
    blockedSessionIds,
    clockSkewRefusalStreak: state.clockSkewRefusalStreak ?? 0,
    clockSkewServerTime: state.clockSkewServerTime ?? null,
    clockSkewRetryAt: state.clockSkewRetryAt ?? null,
  };
}

export function commitDaemonSessionSyncFailure(
  state: DaemonSessionSyncState,
  attemptedIds: string[] | undefined,
): DaemonSessionSyncState {
  const blocked = new Set(state.blockedSessionIds ?? []);
  if (!state.caughtUp || attemptedIds === undefined) {
    return {
      ...state,
      caughtUp: false,
      pendingSessionIds: mergeSessionIds(state.pendingSessionIds, attemptedIds ?? [])
        .filter((id) => !blocked.has(id)),
      blockedSessionIds: [...blocked],
    };
  }
  const pendingSessionIds = mergeSessionIds(attemptedIds).filter((id) => !blocked.has(id));
  if (pendingSessionIds.length > MAX_PENDING_SESSION_IDS) {
    return { ...state, caughtUp: false, pendingSessionIds: [], blockedSessionIds: [...blocked] };
  }
  return { ...state, pendingSessionIds, blockedSessionIds: [...blocked] };
}

/** A successful walk may advance with durable per-session carry. No partial
 * accumulator is uploaded; network failures still retain the old horizon. */
export function commitDaemonSessionSyncResult(
  state: DaemonSessionSyncState,
  attemptedIds: string[] | undefined,
  result: SessionSyncResult,
  advanceHorizon = true,
): DaemonSessionSyncState {
  const blocked = mergeSessionIds(state.blockedSessionIds ?? [], result.rejectedSessionIds);
  const blockedSet = new Set(blocked);
  const attempted = attemptedIds === undefined ? null : new Set(attemptedIds);
  const pending = mergeSessionIds(
    state.pendingSessionIds.filter((id) => !result.ok || (attempted !== null && !attempted.has(id))),
    result.ok ? [] : attemptedIds ?? [],
    result.pendingSummarySessionIds,
  ).filter((id) => !blockedSet.has(id));
  const previousReads = new Map((state.pendingSessionReads ?? []).map((entry) => [entry.sessionId, entry]));
  const reasons = result.pendingSummarySessionReasons;
  const pendingSessionReads = pending.flatMap((sessionId) => {
    const prior = previousReads.get(sessionId);
    const reason = reasons[sessionId];
    return reason ? [{ sessionId, reason, cycles: Math.min(65_535, (prior?.cycles ?? 0) + 1) }]
      : prior ? [prior] : [];
  }).slice(0, MAX_PENDING_SESSION_IDS);
  const next = { ...state, blockedSessionIds: blocked, pendingSessionIds: pending, pendingSessionReads };
  if (pending.length > MAX_PENDING_SESSION_IDS) {
    return { ...next, caughtUp: false, pendingSessionIds: [], pendingSessionReads: [] };
  }
  return result.ok && advanceHorizon
    ? { ...next, caughtUp: true, lastSuccessfulUntil: result.until }
    : next;
}

export type SessionAuditCell = {
  sessions: number;
  events: number;
  inputTokens: number;
  outputTokens: number;
  pricedEvents: number;
  costUsd: number;
  sentSessions: number;
  acceptedSessions: number;
};

export type SessionAudit = {
  cells: Record<string, SessionAuditCell>;
  skipped: Record<string, number>;
  derivedIds: number;
};

export function createSessionAudit(): SessionAudit {
  return { cells: {}, skipped: {}, derivedIds: 0 };
}

function sessionAuditCell(audit: SessionAudit, key: string): SessionAuditCell {
  audit.cells[key] = audit.cells[key] ?? {
    sessions: 0,
    events: 0,
    inputTokens: 0,
    outputTokens: 0,
    pricedEvents: 0,
    costUsd: 0,
    sentSessions: 0,
    acceptedSessions: 0,
  };
  return audit.cells[key];
}

/** Audit cells key by source × UTC month of startedAt ("codex|2026-05") —
 * the upload-history reconciliation shape, at session grain. */
export function sessionAuditKey(row: AiWorkSessionSyncRow): string {
  return `${row.session.source}|${row.session.startedAt.slice(0, 7)}`;
}

export function recordSessionEligible(audit: SessionAudit, row: AiWorkSessionSyncRow): void {
  const cell = sessionAuditCell(audit, sessionAuditKey(row));
  cell.sessions += 1;
  cell.events += row.totals.events;
  cell.inputTokens += row.totals.inputTokens;
  cell.outputTokens += row.totals.outputTokens;
  cell.pricedEvents += row.totals.pricedEvents;
  cell.costUsd += row.totals.costUsd;
}

export function recordSessionOutcome(
  audit: SessionAudit,
  rows: AiWorkSessionSyncRow[],
  accepted: boolean,
  acceptedRows: AiWorkSessionSyncRow[] = accepted ? rows : [],
): void {
  for (const row of rows) {
    const cell = sessionAuditCell(audit, sessionAuditKey(row));
    cell.sentSessions += 1;
  }
  for (const row of acceptedRows) {
    const cell = sessionAuditCell(audit, sessionAuditKey(row));
    cell.acceptedSessions += 1;
  }
}

export function renderSessionAudit(audit: SessionAudit): string {
  const header = [
    "source",
    "month",
    "sessions",
    "events",
    "input tok",
    "output tok",
    "cost (priced rows)",
    "sent",
    "accepted",
  ];
  const renderCost = (cell: SessionAuditCell) =>
    cell.pricedEvents === 0
      ? "unpriced"
      : `$${cell.costUsd.toFixed(2)} (${cell.pricedEvents}/${cell.events} priced)`;
  const keys = Object.keys(audit.cells).sort((a, b) => {
    const [sourceA, monthA] = a.split("|");
    const [sourceB, monthB] = b.split("|");
    return monthA === monthB ? sourceA.localeCompare(sourceB) : monthA.localeCompare(monthB);
  });
  const totals = {
    sessions: 0,
    events: 0,
    inputTokens: 0,
    outputTokens: 0,
    pricedEvents: 0,
    costUsd: 0,
    sentSessions: 0,
    acceptedSessions: 0,
  };
  const rows: string[][] = keys.map((key) => {
    const [source, month] = key.split("|");
    const cell = audit.cells[key];
    totals.sessions += cell.sessions;
    totals.events += cell.events;
    totals.inputTokens += cell.inputTokens;
    totals.outputTokens += cell.outputTokens;
    totals.pricedEvents += cell.pricedEvents;
    totals.costUsd += cell.costUsd;
    totals.sentSessions += cell.sentSessions;
    totals.acceptedSessions += cell.acceptedSessions;
    return [
      source,
      month,
      String(cell.sessions),
      String(cell.events),
      String(cell.inputTokens),
      String(cell.outputTokens),
      renderCost(cell),
      String(cell.sentSessions),
      String(cell.acceptedSessions),
    ];
  });
  rows.push([
    "TOTAL",
    "",
    String(totals.sessions),
    String(totals.events),
    String(totals.inputTokens),
    String(totals.outputTokens),
    renderCost(totals),
    String(totals.sentSessions),
    String(totals.acceptedSessions),
  ]);

  const widths = header.map((_, column) =>
    Math.max(header[column].length, ...rows.map((row) => row[column].length)),
  );
  const renderRow = (row: string[]) =>
    row.map((value, column) => value.padEnd(widths[column])).join("  ").trimEnd();
  const lines = [renderRow(header), widths.map((width) => "-".repeat(width)).join("  ")];
  for (const row of rows) lines.push(renderRow(row));

  const skippedTotal = Object.values(audit.skipped).reduce((sum, count) => sum + count, 0);
  lines.push("");
  lines.push(`sessions skipped (NOT uploaded): ${skippedTotal}`);
  for (const [reason, count] of Object.entries(audit.skipped).sort((a, b) =>
    a[0].localeCompare(b[0]),
  )) {
    lines.push(`  - ${reason}: ${count}`);
  }
  if (audit.derivedIds > 0) {
    lines.push(`session ids deterministically re-derived to UUID: ${audit.derivedIds}`);
  }
  return lines.join("\n");
}

export type SessionSyncOptions = {
  /** Only ledger rows with created_at <= until count toward snapshots.
   * Default: now at start. Re-use run 1's value to prove idempotency over an
   * identical snapshot set. */
  until?: string;
  /** Restrict to these ledger session ids (the daemon's touched-set path).
   * Omit for the full walk (the backfill path). */
  sessionIds?: string[];
  /** Exclude known cloud-rejected sessions from the worker snapshot result. */
  excludedSessionIds?: string[];
  batchSize?: number;
  concurrency?: number;
  delayMs?: number;
  /** Audit only: walk + normalize + reconcile, zero network. */
  dryRun?: boolean;
  url?: string;
  developmentLoopbackUrl?: boolean;
  appVersion?: string;
  ledgerPath?: string;
  /** Borrow an already-open handle (the daemon's live buffer) instead of
   * opening the ledger file read-only. Never closed here. */
  ledgerDb?: Database.Database;
  /** Use the durable per-session summary index. Callers must provide a
   * writable ledgerDb; read-only upload/dry-run paths retain the legacy full
   * recompute behavior. */
  incremental?: boolean;
  /** Test/diagnostic bounds; production keeps the conservative defaults. */
  summaryMaxRows?: number;
  summaryMaxMs?: number;
  /** Disposable proof only: inject read latency and capture each bounded update. */
  proofSummaryHooks?: {
    read?: SessionSummaryRead;
    now?: () => Date;
    onUpdate?: (sessionId: string, update: SessionSummaryUpdateResult) => void;
  };
  fetchImpl?: typeof fetch;
  sleep?: (ms: number) => Promise<void>;
  log?: (line: string) => void;
  maxAttemptsPerBatch?: number;
};

export type SessionSyncResult = {
  ok: boolean;
  reason: string | null;
  /** Completion order of explicitly settled batch outcomes. */
  settlements: Array<{ status: "accepted" | "expired" | "clock_skew"; serverTime?: string }>;
  until: string;
  ledgerSessions: number;
  eligibleSessions: number;
  skippedSessions: number;
  sentSessions: number;
  acceptedSessions: number;
  /** Session ids explicitly rejected by the authenticated cloud response.
   * They remain in the local ledger and are recorded as blocked state; they
   * are never counted as acknowledged progress. */
  rejectedSessionIds: string[];
  /** Server-reported genuinely-new rows (null when the server never reported the field). */
  insertedSessions: number | null;
  /** Server-reported in-place snapshot updates (null when unreported). */
  updatedSessions: number | null;
  /** Server-reported rows that were neither inserted nor updated. */
  skippedStaleSessions: number | null;
  batches: number;
  derivedIds: number;
  durationMs: number;
  dryRun: boolean;
  audit: SessionAudit;
  auditTable: string;
  /** False when one or more summaries were persisted but not yet complete. */
  summaryComplete: boolean;
  pendingSummarySessionIds: string[];
  /** Counts of why summaries remain pending in this pass. */
  pendingSummaryReasons: Record<string, number>;
  pendingSummarySessionReasons: Record<string, string>;
  summaryStats: {
    rowsRead: number;
    rowsApplied: number;
    incrementalSessions: number;
    cachedSessions: number;
    fullRecomputes: number;
    durationMs: number;
  };
};

function defaultSleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

/**
 * The session push. Walks the ledger's stitched sessions (full walk, or just
 * the daemon's touched set), normalizes snapshots to wire rows, ships
 * ≤500-session signed batches with bounded concurrency over the SAME
 * transport as upload-history, and prints a source × month reconciliation
 * audit. The legacy path remains read-only; the daemon path persists only
 * summary state and is idempotent — re-running over the same --until sends
 * identical snapshots the cloud upserts in place.
 */
export async function runSessionSync(
  config: CollectorConfig,
  options: SessionSyncOptions = {},
): Promise<SessionSyncResult> {
  if (options.proofSummaryHooks && !process.env.PLIMSOLL_PROOF_ROOT) {
    throw new Error("proof_summary_hooks_require_disposable_proof_root");
  }
  assertCollectorPrivacyMode(config, "session sync", {
    willEnableUpload: Boolean(options.url),
  });
  const log = options.log ?? ((line: string) => console.log(line));
  const sleep = options.sleep ?? defaultSleep;
  const fetchImpl = options.fetchImpl ?? fetch;

  const url = pinnedUploadUrl(config.uploadUrl, options.url, { developmentLoopback: options.developmentLoopbackUrl, log });
  if (!url) {
    throw new Error(
      "This machine has not joined a workspace (no uploadUrl in collector.config.json). " +
        'Run: plimsoll join --token-prompt --url <cloud-base-url> — then retry upload-history --sessions.',
    );
  }
  if ((!config.installKey || config.installKey === "local-dev") && !config.ingestKey) {
    throw new Error(
      "No workspace install credentials found (installKey is missing/local-dev and there is no ingestKey). " +
        'Run: plimsoll join --token-prompt --url <cloud-base-url> — then retry upload-history --sessions.',
    );
  }

  let ledger = options.ledgerDb ?? null;
  let ownsLedger = false;
  if (!ledger) {
    const ledgerPath = options.ledgerPath ?? collectorBufferPath();
    try {
      ledger = openLedgerDatabase(ledgerPath, { readonly: true, fileMustExist: true });
      ownsLedger = true;
    } catch (error) {
      throw new Error(
        `No readable local ledger at ${ledgerPath} (${error instanceof Error ? error.message : String(error)}) — nothing to sync.`,
      );
    }
  }

  const startedAt = Date.now();
  const until = options.until ?? new Date().toISOString();
  if (Number.isNaN(Date.parse(until))) {
    if (ownsLedger) ledger.close();
    throw new Error(`--until must be an ISO timestamp, got: ${until}`);
  }
  const batchSize = Math.max(1, Math.min(options.batchSize ?? 500, 500));
  const concurrency = Math.max(1, Math.min(options.concurrency ?? 2, 8));
  const delayMs = Math.max(0, options.delayMs ?? 100);
  const maxAttempts = Math.max(1, Math.min(options.maxAttemptsPerBatch ?? 5, 10));
  const appVersion = options.appVersion ?? "0.1.0";

  const audit = createSessionAudit();
  let snapshots: SessionSnapshot[] = [];
  const snapshotVersions = new Map<string, {
    rawSessionId: string; mutationRevision: number; highWater: number;
  }>();
  let ledgerSessions = 0;
  const pendingSummarySessionIds: string[] = [];
  const pendingSummaryReasons: Record<string, number> = {};
  const pendingSummarySessionReasons: Record<string, string> = Object.create(null);
  const summaryStats = {
    rowsRead: 0,
    rowsApplied: 0,
    incrementalSessions: 0,
    cachedSessions: 0,
    fullRecomputes: 0,
    durationMs: 0,
  };
  let summaryComplete = true;
  let summaryReader: ReturnType<typeof createPersistentLedgerReader> | null = null;
  try {
    const excluded = new Set(options.excludedSessionIds ?? []);
    if (options.incremental) {
      if (!options.ledgerDb) {
        throw new Error("incremental_session_sync_requires_writable_ledger");
      }
      const summaryWriteRetry = new SyncStorageRetryController({ budgetMs: 1_000, sleep });
      await summaryWriteRetry.run(() => ensureSessionSummarySchema(ledger));
      summaryReader = createPersistentLedgerReader(ledger);
      const ids = options.sessionIds !== undefined
        ? options.sessionIds
        : await listLedgerSessionIdsOffThread(ledger, {
            until,
            excludedIds: options.excludedSessionIds,
            maxIds: Number.POSITIVE_INFINITY,
            allSessions: true,
          });
      const sessionIds = [...new Set(ids)].filter((id) => !excluded.has(id));
      ledgerSessions = sessionIds.length;
      for (const sessionId of sessionIds) {
        let update: SessionSummaryUpdateResult;
        try {
          update = await updateSessionSummary(ledger, sessionId, until, {
            read: options.proofSummaryHooks?.read ?? summaryReader.read,
            now: options.proofSummaryHooks?.now,
            maxRows: options.summaryMaxRows,
            maxMs: options.summaryMaxMs,
            writeRetry: summaryWriteRetry,
          });
        } catch (error) {
          if (!(error instanceof SyncStorageBusyError) && !(error instanceof Error &&
              ["session_summary_read_interrupted", "sync_storage_busy"].includes(error.message))) throw error;
          // The next id can still succeed after this session exhausts its
          // storage budget. Its last committed accumulator remains resumable.
          summaryComplete = false;
          pendingSummarySessionIds.push(sessionId);
          const reason = (error as Error).message;
          pendingSummarySessionReasons[sessionId] = reason;
          pendingSummaryReasons[reason] = (pendingSummaryReasons[reason] ?? 0) + 1;
          continue;
        }
        options.proofSummaryHooks?.onUpdate?.(sessionId, update);
        summaryStats.rowsRead += update.rowsRead;
        summaryStats.rowsApplied += update.rowsApplied;
        summaryStats.durationMs += update.durationMs;
        if (update.fullRecompute) summaryStats.fullRecomputes += 1;
        if (update.mode === "cached") summaryStats.cachedSessions += 1;
        else if (update.complete) summaryStats.incrementalSessions += 1;
        if (!update.complete) {
          summaryComplete = false;
          pendingSummarySessionIds.push(sessionId);
          const pendingReason = update.fallbackReason ?? `${update.mode}_in_progress`;
          pendingSummarySessionReasons[sessionId] = pendingReason;
          pendingSummaryReasons[pendingReason] = (pendingSummaryReasons[pendingReason] ?? 0) + 1;
        } else if (update.snapshot) {
          snapshots.push(update.snapshot);
          snapshotVersions.set(ensureUuidSessionId(sessionId).id, {
            rawSessionId: sessionId,
            mutationRevision: update.mutationRevision,
            highWater: update.highWater,
          });
        }
        // Session summaries are maintenance work. Give intake and upload
        // callbacks an event-loop turn between sessions even when a slice was
        // cached and required no SQLite row reads.
        await new Promise<void>((resolve) => setImmediate(resolve));
      }
    } else {
      snapshots = (await collectSessionSnapshotsOffThread(ledger, {
        until,
        sessionIds: options.sessionIds,
      })).filter((snapshot) => !excluded.has(snapshot.sessionId));
      ledgerSessions = snapshots.length;
    }
  } finally {
    if (summaryReader) await summaryReader.close();
    if (ownsLedger) ledger.close();
  }

  log(
    JSON.stringify({
      status: "session_sync_start",
      until,
      ledgerSessions,
      scopedToTouched: Boolean(options.sessionIds),
      incremental: Boolean(options.incremental),
      batchSize,
      concurrency,
      dryRun: Boolean(options.dryRun),
    }),
  );

  const eligible: Array<{ row: AiWorkSessionSyncRow; bytes: number }> = [];
  let derivedIds = 0;
  // A catch-up walk builds a row for every ledger session (22.8k on the
  // Studio0 ledger, ~0.3-0.5 s); the daemon's intake shares this event loop.
  let sliceStartedAt = performance.now();
  for (const snapshot of snapshots) {
    if (performance.now() - sliceStartedAt >= 50) {
      await new Promise<void>((resolve) => setImmediate(resolve));
      sliceStartedAt = performance.now();
    }
    const normalized = buildSessionSyncRow(snapshot);
    if (!normalized.ok) {
      audit.skipped[normalized.reason] = (audit.skipped[normalized.reason] ?? 0) + 1;
      continue;
    }
    if (normalized.idDerived) derivedIds += 1;
    recordSessionEligible(audit, normalized.row);
    eligible.push({ row: normalized.row, bytes: normalized.bytes });
  }
  audit.derivedIds = derivedIds;

  const chunks = chunkHistoryEnvelopes(eligible, { maxEvents: batchSize });

  let sentSessions = 0;
  let acceptedSessions = 0;
  const rejectedSessionIds = new Set<string>();
  let insertedSessions: number | null = null;
  let updatedSessions: number | null = null;
  let skippedStaleSessions: number | null = null;
  let batches = 0;
  let abortReason: string | null = null;
  const settlements: SessionSyncResult["settlements"] = [];
  let staleReason: string | null = null;

  const snapshotFresh = (sessionId: string): boolean => {
    if (!options.incremental) return true;
    const version = snapshotVersions.get(sessionId);
    return version !== undefined && sessionSummaryCurrent(
      ledger, version.rawSessionId, until, version.mutationRevision, version.highWater,
    );
  };
  const markStale = (sessionId: string) => {
    summaryComplete = false;
    const rawSessionId = snapshotVersions.get(sessionId)?.rawSessionId ?? sessionId;
    if (!pendingSummarySessionIds.includes(rawSessionId)) {
      pendingSummarySessionIds.push(rawSessionId);
      pendingSummarySessionReasons[rawSessionId] = "snapshot_changed_before_send";
      pendingSummaryReasons.snapshot_changed_before_send =
        (pendingSummaryReasons.snapshot_changed_before_send ?? 0) + 1;
    }
  };

  const inFlight = new Set<Promise<void>>();
  const dispatch = async (chunk: Array<{ row: AiWorkSessionSyncRow }>) => {
    // Rows can change while other sessions are normalized. Drop any stale
    // snapshot before the batch is built, then fence the serialized body at
    // the transport boundary on every retry.
    chunk = chunk.filter((item) => {
      if (snapshotFresh(item.row.session.id)) return true;
      markStale(item.row.session.id);
      return false;
    });
    if (chunk.length === 0) return;
    // Batch-level reseal prevents a future alternate caller from bypassing
    // buildSessionSyncRow and placing raw identifiers into a signed request.
    const sealedRows = chunk.map((item) => sealOutboundSessionRow(item.row));
    if (sealedRows.some((item) => !item.ok)) {
      abortReason = abortReason ?? "Session batch failed the shared outbound sealer.";
      return;
    }
    const rows = sealedRows.flatMap((item) => item.ok ? [item.row] : []);
    const requestTimeoutMs = Math.min(120_000, config.delivery.requestTimeoutSeconds * 1_000);
    const task = (async () => {
      let sourceChanged = false;
      const stale = () => {
        sourceChanged = true;
        rows.forEach((row) => markStale(row.session.id));
        return new TransportError("source_changed");
      };
      const leaseToken = options.incremental ? crypto.randomUUID() : null;
      let leaseHeld = false;
      let fetchAttempts = 0;
      let refusal: { status: "expired" | "clock_skew"; serverTime: string } | null = null;
      const leaseRetry = new SyncStorageRetryController({
        budgetMs: SESSION_SYNC_LEASE_ACQUISITION_BUDGET_MS, sleep,
      });
      const clearLease = async () => {
        if (!leaseHeld || !leaseToken) return true;
        const retry = new SyncStorageRetryController({
          budgetMs: SESSION_SYNC_LEASE_ACQUISITION_BUDGET_MS, sleep,
        });
        const fresh = await retry.run(() => ledger.transaction(() => {
          const current = rows.every((row) => snapshotFresh(row.session.id));
          ledger.prepare("delete from session_sync_upload_leases where lease_token = ?").run(leaseToken);
          return current;
        }).immediate());
        leaseHeld = false;
        return fresh;
      };
      try {
        // Acquire the durable lease before constructing the signed body or
        // starting postJson's timer. BEGIN IMMEDIATE may itself wait for the
        // CLI buffer's five-second SQLite busy timeout.
        const wireTime = options.incremental ? await leaseRetry.run(() => ledger.transaction(() => {
          ledger.prepare(`delete from session_sync_upload_leases
            where lease_expires_at <= strftime('%Y-%m-%dT%H:%M:%fZ','now')`).run();
          if (!rows.every((row) => snapshotFresh(row.session.id))) throw stale();
          const occupied = ledger.prepare(
            "select 1 from session_sync_upload_leases where session_id = ?",
          );
          if (rows.some((row) => occupied.get(snapshotVersions.get(row.session.id)!.rawSessionId))) {
            throw new TransportError("network_error");
          }
          const insert = ledger.prepare(`insert into session_sync_upload_leases
            (session_id, lease_token, lease_expires_at, mutation_revision, high_water)
            values (?, ?, ?, ?, ?)`);
          // This provisional value is never committed. Stamp the wire clock
          // only after all lease rows are held, then set their exact bound in
          // the same transaction.
          const provisionalUntil = new Date(Date.now() + requestTimeoutMs + 10_000 +
            SESSION_SYNC_MAX_CLOCK_SKEW_MS + SESSION_SYNC_LEASE_SLACK_MS).toISOString();
          for (const row of rows) {
            const version = snapshotVersions.get(row.session.id)!;
            insert.run(version.rawSessionId, leaseToken, provisionalUntil,
              version.mutationRevision, version.highWater);
          }
          const sentAt = new Date().toISOString();
          const expiresAt = new Date(Date.parse(sentAt) + requestTimeoutMs + 10_000).toISOString();
          const leaseUntil = new Date(Date.parse(expiresAt) +
            SESSION_SYNC_MAX_CLOCK_SKEW_MS + SESSION_SYNC_LEASE_SLACK_MS).toISOString();
          ledger.prepare(`update session_sync_upload_leases set lease_expires_at = ?
            where lease_token = ?`).run(leaseUntil, leaseToken);
          return { sentAt, expiresAt };
        }).immediate()) : (() => {
          const sentAt = new Date().toISOString();
          return { sentAt, expiresAt: new Date(Date.parse(sentAt) + requestTimeoutMs + 10_000).toISOString() };
        })();
        leaseHeld = Boolean(leaseToken);
        const { sentAt, expiresAt } = wireTime;
        const sendBeforeMs = Date.parse(expiresAt) - 10_000;
        const body = JSON.stringify(aiWorkSessionSyncBatchSchema.parse({
          kind: "session_sync", tenantId: config.tenantId, installKey: config.installKey,
          appVersion, sentAt, expiresAt, sessions: rows,
        }));
        const ownedLease = options.incremental ? ledger.prepare(`select lease_token as token
          from session_sync_upload_leases where session_id = ?`) : null;
        const fencedFetch: typeof fetch = options.incremental ? async (request, init) => {
          // No transport retry may replace this batch's token. A missing or
          // elapsed lease makes its original body ineligible for another send.
          if (!leaseHeld || Date.now() >= sendBeforeMs ||
              rows.some((row) => (ownedLease!.get(
                snapshotVersions.get(row.session.id)!.rawSessionId) as { token: string } | undefined)?.token !== leaseToken)) {
            throw new TransportError("deadline_exceeded");
          }
          if (init?.signal?.aborted) throw new TransportError("deadline_exceeded");
          refusal = null;
          fetchAttempts += 1;
          return fetchImpl(request, init);
        } : fetchImpl;
        const result = await postHistoryBatch({
          url,
          body,
          installKey: config.installKey,
          ingestKey: config.ingestKey,
          signingSecret: config.uploadSigningSecret,
          fetchImpl: fencedFetch,
          sleep,
          maxAttempts,
          timeoutMs: requestTimeoutMs,
          retryDeadlineMs: sendBeforeMs,
          allowPartial: true,
          onResponse: ({ status, body: reply }) => {
            if (status !== 409 || !reply || typeof reply !== "object" || Array.isArray(reply)) return;
            const body = reply as { error?: unknown; serverTime?: unknown };
            if (typeof body.serverTime === "string" && body.serverTime.length <= 40 &&
                !Number.isNaN(Date.parse(body.serverTime)) &&
                (body.error === "session_sync_expired" || body.error === "session_sync_clock_skew")) {
              refusal = { status: body.error === "session_sync_expired" ? "expired" : "clock_skew",
                serverTime: new Date(body.serverTime).toISOString() };
            }
          },
          beforeSend: () => {
            const fresh = rows.every((row) => snapshotFresh(row.session.id));
            if (!fresh) stale();
            return fresh;
          },
          log,
        });
        // A single fully parsed acknowledgement proves that the only send
        // settled. After any earlier attempt, a lost or gateway-generated
        // response could still conceal an in-flight write, so keep the lease
        // until the wire deadline plus clock-skew allowance.
        if (options.incremental) {
          const fresh = fetchAttempts === 1 ? await clearLease() :
            rows.every((row) => snapshotFresh(row.session.id));
          settlements.push({ status: "accepted" });
          if (!fresh) throw stale();
        }
        batches += 1;
        sentSessions += rows.length;
        acceptedSessions += result.accepted;
        const idsByDeliveryId = new Map(
          rows.map((row) => [deliveryItemId("session", row.session.id), row.session.id]),
        );
        for (const itemId of result.rejectedItemIds) {
          const sessionId = idsByDeliveryId.get(itemId);
          if (sessionId) rejectedSessionIds.add(sessionId);
        }
        if (result.inserted !== null) insertedSessions = (insertedSessions ?? 0) + result.inserted;
        if (result.updated !== null) updatedSessions = (updatedSessions ?? 0) + result.updated;
        if (result.skippedStale !== null) skippedStaleSessions = (skippedStaleSessions ?? 0) + result.skippedStale;
        const acceptedItemIds = new Set(result.acceptedItemIds);
        const acceptedRows = rows.filter((row) =>
          acceptedItemIds.has(deliveryItemId("session", row.session.id)),
        );
        recordSessionOutcome(audit, rows, false, acceptedRows);
        log(
          JSON.stringify({
            status: "session_sync_progress",
            batches,
            sentSessions,
            acceptedSessions,
            rejectedSessions: rejectedSessionIds.size,
            insertedSessions,
            updatedSessions,
            skippedStaleSessions,
          }),
        );
      } catch (error) {
        const settledRefusal = refusal as { status: "expired" | "clock_skew"; serverTime: string } | null;
        // A failure before fetch is confirmed unsent. An explicit cloud 409
        // proves no write for a single attempt. Both release promptly.
        if (leaseHeld && (fetchAttempts === 0 || (settledRefusal && fetchAttempts === 1))) {
          try {
            await clearLease();
          } catch { /* A failed local cleanup retains the finite lease. */ }
        }
        if (settledRefusal) settlements.push(settledRefusal);
        // A source change invalidates this body and leaves the summary dirty;
        // the next catch-up pass will rebuild and retry it. It is not a fatal
        // transport failure and must not abort later batches in this run.
        if (sourceChanged) {
          staleReason = error instanceof Error ? error.message : String(error);
          return;
        }
        abortReason = abortReason ?? (settledRefusal?.status === "clock_skew"
          ? `session_sync_clock_skew: serverTime=${settledRefusal.serverTime}`
          : settledRefusal?.status === "expired" ? "session_sync_expired"
          : error instanceof Error ? error.message : String(error));
      }
    })();
    const tracked: Promise<void> = task.finally(() => {
      inFlight.delete(tracked);
    });
    inFlight.add(tracked);
    if (inFlight.size >= concurrency) {
      await Promise.race([...inFlight]);
    }
    if (delayMs > 0) await sleep(delayMs);
  };

  for (const chunk of chunks) {
    if (abortReason !== null) break;
    if (options.dryRun) {
      batches += 1;
      sentSessions += chunk.length;
      continue;
    }
    await dispatch(chunk);
  }

  await Promise.allSettled([...inFlight]);
  abortReason ??= staleReason;

  const durationMs = Date.now() - startedAt;
  const skippedSessions = Object.values(audit.skipped).reduce((sum, count) => sum + count, 0);
  const result: SessionSyncResult = {
    ok: abortReason === null,
    reason: abortReason,
    settlements,
    until,
    ledgerSessions,
    eligibleSessions: eligible.length,
    skippedSessions,
    sentSessions,
    acceptedSessions,
    rejectedSessionIds: [...rejectedSessionIds],
    insertedSessions,
    updatedSessions,
    skippedStaleSessions,
    batches,
    derivedIds,
    durationMs,
    dryRun: Boolean(options.dryRun),
    audit,
    auditTable: renderSessionAudit(audit),
    summaryComplete,
    pendingSummarySessionIds,
    pendingSummaryReasons,
    pendingSummarySessionReasons,
    summaryStats,
  };

  log(
    JSON.stringify({
      status: abortReason ? "session_sync_failed" : "session_sync_done",
      reason: abortReason,
      until,
      ledgerSessions: result.ledgerSessions,
      eligibleSessions: result.eligibleSessions,
      skippedSessions,
      sentSessions,
      acceptedSessions,
      rejectedSessions: rejectedSessionIds.size,
      insertedSessions,
      updatedSessions,
      skippedStaleSessions,
      batches,
      durationMs,
      dryRun: result.dryRun,
      incremental: Boolean(options.incremental),
      summaryComplete,
      pendingSummarySessions: pendingSummarySessionIds.length,
      pendingSummaryReasons,
      summaryRowsRead: summaryStats.rowsRead,
      summaryRowsApplied: summaryStats.rowsApplied,
      summaryFullRecomputes: summaryStats.fullRecomputes,
      summaryDurationMs: summaryStats.durationMs,
    }),
  );
  log("");
  log(result.auditTable);

  return result;
}

/** Event-level, metadata-only read model for one exact period. No session winner.
 * Uses the Finance projection's normalized epoch milliseconds and immutable
 * raw-generation binding. It never labels an unscoped or stale row as this tenant.
 */
export function collectSessionProjectAllocations(ledger: Database.Database, input: {
  tenantId: string; period: Period; now: string; limit?: number;
}) {
  if (input.limit !== undefined && (!Number.isSafeInteger(input.limit) || input.limit < 1)) {
    throw new Error("allocation_limit_invalid");
  }
  const limit = Math.min(10000, input.limit ?? 10000);
  const columns = new Set((ledger.prepare("pragma table_info(dashboard_event_facts)").all() as Array<{name:string}>).map(row => row.name));
  if (!["workspace_id", "raw_rowid", "raw_generation", "observed_at_ms", "project_key", "cost_kind", "event_type", "live_usage_json"].every(name => columns.has(name))) {
    const unavailable = buildWorkspaceEconomics({ ...input, events: [], complete: false, observedThrough: null });
    unavailable.evidenceGaps.push("usage_projection_unavailable");
    return unavailable;
  }
  const eligibility = terminalPrivacyEligibilitySql(ledger, "e");
  const rows = ledger.prepare(`select e.id, e.source, f.event_type as eventType, e.session_id as sessionId,
    f.observed_at_ms as observedAtMs, e.created_at as receivedAt, e.model,
    coalesce(f.project_key,f.repo_hash) as projectKey, e.account_hash as accountId,
    f.input_tokens as inputTokens, f.output_tokens as outputTokens,
    f.cache_read_tokens as cacheReadTokens, f.cache_creation_tokens as cacheCreationTokens,
    f.cost_nanos / 1000000000.0 as costUsd, f.cost_kind as costKind, e.payload_json as payload
    from dashboard_event_facts f join buffered_events e
      on e.rowid = f.raw_rowid and e.privacy_generation = f.raw_generation
    where f.workspace_id = ? and e.workspace_id = ? and ${eligibility}
      and f.observed_at_ms >= ? and (f.observed_at_ms < ? or
        (f.event_type = 'usage_live' and case when json_valid(f.live_usage_json)
          then json_extract(f.live_usage_json,'$.intervalStart') < ? else 0 end))
    order by f.observed_at_ms, f.projection_id limit ?`)
    .all(input.tenantId, input.tenantId, Date.parse(input.period.start), Date.parse(input.period.end), input.period.end, limit + 1) as Array<{
      id: string; source: string; eventType: string; sessionId: string | null; observedAtMs: number; receivedAt: string;
      model: string | null; projectKey: string | null; accountId: string | null;
      inputTokens: number | null; outputTokens: number | null; cacheReadTokens: number | null;
      cacheCreationTokens: number | null; costUsd: number | null; costKind: string | null; payload: string;
    }>;
  const events = rows.slice(0, limit).map(row => {
    let payload: Record<string, unknown> = {};
    try { payload = JSON.parse(row.payload); } catch { /* legacy metadata remains unknown */ }
    const metadata = payload.metadata && typeof payload.metadata === "object" && !Array.isArray(payload.metadata)
      ? payload.metadata as Record<string, unknown> : {};
    return usageFactFromEvent({ ...row, tenantId: input.tenantId,
      observedAt: new Date(row.observedAtMs).toISOString(), receivedAt: new Date(row.receivedAt).toISOString(),
      metadata: { ...metadata, ...(row.costKind ? { costKind: row.costKind } : {}) } });
  });
  let retainedTruncated=false;
  if(ledger.prepare(`select 1 from sqlite_master where type='table' and name='dashboard_live_usage_retained'`).get()) {
    const retained=ledger.prepare(`select usage_fact_json as fact from dashboard_live_usage_retained
      where workspace_id=? and observed_at_ms>=? and (observed_at_ms<? or interval_start<?)
      order by observed_at_ms,event_id limit ?`).all(input.tenantId,Date.parse(input.period.start),
      Date.parse(input.period.end),input.period.end,limit-events.length+1) as Array<{fact:string}>;
    retainedTruncated=retained.length>limit-events.length;
    for(const row of retained.slice(0,limit-events.length)) events.push(JSON.parse(row.fact) as UsageFact);
  }
  // A bounded retained-raw view cannot prove the configured-root denominator.
  return buildWorkspaceEconomics({ ...input, events, complete: false, observedThrough: null, truncated: rows.length > limit||retainedTruncated });
}
