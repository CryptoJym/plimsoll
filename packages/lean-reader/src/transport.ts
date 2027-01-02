import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import crypto from 'node:crypto';
import type { Config, State, Hour, Session, Seat, UploadReceipt, Velocity } from './types.js';
import { expand } from './reader.js';
import { branchName, topRepositories } from './evidence.js';
import { sdkHours, sdkSession } from './sdk.js';
import { sdkRows, sdkGet, sdkPut } from './sdk-store.js';

const ROUTE = '/api/work-intelligence/lean/usage';
const MAX_BODY = 1024 * 1024;
// The collector's own config carries its capture roots too: 18.8 MB on one Mac.
const MAX_CREDENTIALS = 64 * 1024 * 1024;
type Body = { schema: string; tenantId: string; reader: { version: string; machineName: string }; sentAt: string; hours: Hour[]; sessions: Session[]; seats: Seat[]; velocity?: Velocity[] };
type Batch = { body: Body; keys: string[]; velocityKeys: string[]; sdkKeys: [string, string][]; clearsMetadata?: boolean };
export type Upload = { url: URL; installKey: string; secret: string; tenantId: string };
export const readerInfo = () => ({ version: '0.1.0', machineName: os.hostname().split('.')[0] });
const wireFields = {
  hours: ['hour', 'tool', 'accountKey', 'model', 'sessionKey', 'projectHint', 'projectSource', 'requests', 'freshInput', 'cacheRead', 'cacheWrite', 'output'],
  sessions: ['tool', 'sessionKey', 'title', 'folderLabel', 'projectHint', 'firstSeen', 'lastSeen'],
  seats: ['tool', 'accountKey', 'plan', 'usedPercent', 'windowMinutes', 'resetsAt', 'creditsBalance', 'observedAt'],
  velocity: ['hour', 'tool', 'accountKey', 'model', 'sessionKey', 'tier', 'effort', 'replies', 'freshInput', 'cacheRead', 'cacheWrite', 'output', 'reasoning', 'timed', 'sOut', 'sDur', 'sOutDur', 'sOut2', 'sDur2', 'hist', 'turns', 'turnMs', 'ttftMs', 'ttftN'],
};

// An acknowledgement is for exactly one destination and the exact rows sent.
// Persist only one digest, never a second copy of the sessions or credentials.
// Callers without a clean prior checkpoint (including retries) send every row.
type SessionSnapshot = { digest: string; rows: Set<string> };
const sessionHash = (session: Session) => crypto.createHash('sha256').update(JSON.stringify(session)).digest('base64');
function sessionSnapshot(state: State, index: boolean): SessionSnapshot {
  const hash = crypto.createHash('sha256'), rows = new Set<string>();
  for (const session of Object.values(state.sessions)) {
    const key = sessionHash(session);
    if (index) rows.add(key);
    hash.update(key);
  }
  return { digest: hash.digest('base64'), rows };
}
export function previousSessions(state: State): SessionSnapshot | undefined {
  if (state.metadataPending || !state.sessionAck) return;
  return sessionSnapshot(state, true);
}
function receipt(upload: Upload, config: Config, snapshot: SessionSnapshot): string {
  return crypto.createHash('sha256').update(JSON.stringify([
    'sessions-v1', upload.url.href, upload.tenantId, upload.installKey, readerInfo(),
    config.sendEvidence === true, !!config.sendSessionTitles, config.sendFolderLabels !== false,
    snapshot.digest,
  ])).digest('base64');
}

export function makeBatches(state: State, tenantId: string, now: number, config: Config = {}, velocityOnly = false, acknowledged?: Set<string>): Batch[] {
  const result: Batch[] = [];
  const includeVelocity = velocityOnly || config.sendVelocity === true;
  const empty = (sentAtMs = now): Batch => ({ body: { schema: 'plimsoll.lean.usage.v1', tenantId, reader: readerInfo(), sentAt: new Date(sentAtMs).toISOString(), hours: [], sessions: [], seats: [] }, keys: [], velocityKeys: [], sdkKeys: [] });
  let batch = empty(), bytes = Buffer.byteLength(JSON.stringify(batch.body)), batchObservedAt: number | undefined;
  const flush = (nextObservedAt = now) => {
    if (batch.body.hours.length || batch.body.sessions.length || batch.body.seats.length || batch.body.velocity?.length) {
      result.push(batch);
      batch = empty(nextObservedAt);
      bytes = Buffer.byteLength(JSON.stringify(batch.body));
      batchObservedAt = undefined;
    } else if (nextObservedAt !== now) {
      batch.body.sentAt = new Date(nextObservedAt).toISOString();
      bytes = Buffer.byteLength(JSON.stringify(batch.body));
    }
  };
  const append = (kind: 'hours' | 'sessions' | 'seats' | 'velocity', value: any, key?: string, observedAt?: number) => {
    const original = value;
    value = Object.fromEntries(wireFields[kind].map(field => [field, original[field]]));
    if (kind === 'sessions' && config.sendEvidence === true) {
      value.gitBranch = branchName(original.gitBranch);
      value.reposTouched = topRepositories(Array.isArray(original.reposTouched) ? original.reposTouched : []);
    }
    if (kind === 'sessions') for (const field of ['parentSessionKey', 'entrypoint', 'actions'] as const) if (Object.hasOwn(original, field)) value[field] = original[field];
    if (kind === 'velocity' && !batch.body.velocity) batch.body.velocity = [];
    const n = Buffer.byteLength(JSON.stringify(value)) + 1, limit = kind === 'hours' ? 2000 : kind === 'sessions' ? 500 : kind === 'velocity' ? 200 : 50;
    const current = kind === 'velocity' ? (batch.body.velocity ?? []) : batch.body[kind];
    if (current.length >= limit || bytes + n > MAX_BODY) {
      const stamp = observedAt ?? batchObservedAt ?? now;
      result.push(batch);
      batch = empty(stamp);
      bytes = Buffer.byteLength(JSON.stringify(batch.body));
      batchObservedAt = observedAt ?? batchObservedAt;
      if (kind === 'velocity') batch.body.velocity = [];
    }
    if (bytes + n > MAX_BODY) throw new Error('row_too_large');
    batch.body[kind]!.push(value); if (key && kind === 'velocity') batch.velocityKeys.push(key); else if (key) batch.keys.push(key); bytes += n;
  };
  const rowObservedAt = (kind: 'hours' | 'velocity', key: string) => {
    if (kind === 'velocity') {
      const a = state.velocityPendingAt?.[key];
      const b = state.velocityReplays?.['__velocity_rebuilt__']?.pendingAt?.[key];
      const vals = [a, b].filter((v): v is number => typeof v === 'number' && Number.isFinite(v));
      return vals.length ? Math.max(...vals) : 0;
    }
    const v = state.pendingAt?.[key];
    return typeof v === 'number' && Number.isFinite(v) ? v : 0;
  };
  const appendGrouped = (kind: 'hours' | 'velocity', entries: { key: string; value: any }[]) => {
    const groups = new Map<string, { key: string; value: any }[]>();
    for (const entry of entries) {
      const groupKey = JSON.stringify([entry.value.tool, entry.value.accountKey, entry.value.sessionKey, entry.value.hour]);
      let group = groups.get(groupKey);
      if (!group) groups.set(groupKey, group = []);
      group.push(entry);
    }
    const limit = kind === 'hours' ? 2000 : 200;
    for (const group of groups.values()) {
      const groupObservedAt = group.reduce((max, { key }) => Math.max(max, rowObservedAt(kind, key)), -Infinity);
      const stamp = Number.isFinite(groupObservedAt) ? groupObservedAt : now;
      const sizes = group.map(({ value }) =>
        Buffer.byteLength(JSON.stringify(Object.fromEntries(wireFields[kind].map(field => [field, value[field]])))) + 1);
      const groupBytes = sizes.reduce((sum, n) => sum + n, 0);
      const current = kind === 'velocity' ? (batch.body.velocity ?? []) : batch.body[kind];
      // Keep rows sharing the same (tool, accountKey, sessionKey, hour) inside
      // one HTTP batch so model reconciliations and retractions ([unknown, A=0, B])
      // are never split across batch boundaries, while preserving distinct scan
      // observation timestamps so regenerated retries never forge newer sentAt.
      if (current.length > 0 && ((batchObservedAt !== undefined && batchObservedAt !== stamp) || (group.length <= limit && (current.length + group.length > limit || bytes + groupBytes > MAX_BODY)))) {
        flush(stamp);
      } else if (current.length === 0 && batchObservedAt === undefined) {
        batch.body.sentAt = new Date(stamp).toISOString();
        bytes = Buffer.byteLength(JSON.stringify(batch.body));
      }
      batchObservedAt = stamp;
      for (const { key, value } of group) append(kind, value, key, stamp);
    }
  };
  if (!velocityOnly) {
    const pendingHours: { key: string; value: any }[] = [];
    for (const key of Object.keys(state.pending)) if (state.hours[key]) pendingHours.push({ key, value: state.hours[key] });
    appendGrouped('hours', pendingHours);
  }
  if (!velocityOnly && state.metadataPending) {
    for (const session of Object.values(state.sessions)) {
      if (!acknowledged || !acknowledged.has(sessionHash(session))) append('sessions', session);
    }
    for (const seat of Object.values(state.seats)) append('seats', seat);
  }
  if (!velocityOnly) for (const [day, id, row] of sdkRows(state, true)) {
    for (const hour of sdkHours(day, row)) append('hours', hour);
    append('sessions', sdkSession(row, state, id));
    // Clear only after every hour AND its metadata have been acknowledged.
    batch.sdkKeys.push([day, id]);
  }
  // Keep hours/sessions/seats/SDK batches independent of velocity uploads so a
  // velocity timeout can never roll back metadata or hold metadataPending true.
  const hasVelocity = includeVelocity && Object.keys(state.velocityPending ?? {}).some(key => Boolean(state.velocity[key]));
  if (!velocityOnly && state.metadataPending) {
    if (batch.body.hours.length || batch.body.sessions.length || batch.body.seats.length) {
      batch.clearsMetadata = true;
      if (hasVelocity) flush();
    } else if (result.length > 0) {
      result[result.length - 1].clearsMetadata = true;
    }
  } else if (hasVelocity) {
    flush();
  }
  if (includeVelocity) {
    const pendingVelocity: { key: string; value: any }[] = [];
    for (const key of Object.keys(state.velocityPending ?? {})) if (state.velocity[key]) pendingVelocity.push({ key, value: state.velocity[key] });
    appendGrouped('velocity', pendingVelocity);
  }
  flush();
  return result;
}

function endpoint(uploadUrl: string, configured?: string): URL {
  let original: URL, target: URL;
  try { original = new URL(uploadUrl); target = configured ? new URL(configured) : new URL(ROUTE, original.origin); } catch { throw new Error('invalid_endpoint'); }
  if (target.username || target.password || target.search || target.hash || original.username || original.password || target.origin !== original.origin) throw new Error('endpoint_origin_mismatch');
  if (target.protocol !== 'https:' && !(target.protocol === 'http:' && ['127.0.0.1', 'localhost', '[::1]'].includes(target.hostname))) throw new Error('insecure_endpoint');
  // An origin override is accepted; the v1 route is always fixed.
  target.pathname = ROUTE; return target;
}

export function post(url: URL, body: string, key: string, secret: string, deadline: number): Promise<void> {
  const timestamp = new Date().toISOString();
  const transport = process.getBuiltinModule(url.protocol === 'https:' ? 'node:https' : 'node:http') as typeof import('node:http');
  return new Promise((resolve, reject) => {
    const request = transport.request(url, { method: 'POST', agent: false, headers: {
      'content-type': 'application/json', 'content-length': Buffer.byteLength(body),
      'x-plimsoll-install-key': key, 'x-plimsoll-upload-timestamp': timestamp,
      'x-plimsoll-upload-signature': 'sha256=' + crypto.createHmac('sha256', secret).update(`${timestamp}.${body}`).digest('hex'),
    } }, response => {
      // node:http never follows redirects. Bound response buffering as well.
      const chunks: Buffer[] = []; let size = 0;
      response.on('data', (chunk: Buffer) => { size += chunk.length; if (size > 64 * 1024) { response.destroy(); request.destroy(new Error('response_too_large')); } else chunks.push(chunk); });
      response.on('error', () => reject(new Error('upload_network_error')));
      response.on('end', () => {
        if (response.statusCode !== 200) { reject(new Error(`upload_http_${response.statusCode ?? 0}`)); return; }
        try { if (JSON.parse(Buffer.concat(chunks).toString()).ok !== true) throw new Error(); resolve(); } catch { reject(new Error('invalid_upload_response')); }
      });
    });
    const timer = setTimeout(() => request.destroy(new Error('upload_deadline')), Math.max(1, deadline - Date.now()));
    request.once('close', () => clearTimeout(timer));
    request.once('error', () => reject(new Error('upload_network_error')));
    request.end(body);
  });
}

/** The collector's upload credentials. Read only inside a send path: dry runs,
 * print-config, status and parser measurements never open this file. */
export function openUpload(config: Config, home: string): Upload {
  const file = expand(config.credentialsFrom ?? path.join(home, 'Library/Application Support/Plimsoll/collector.config.json'), home);
  if (fs.statSync(file).size > MAX_CREDENTIALS) throw new Error('invalid_credentials');
  const credentials = JSON.parse(fs.readFileSync(file, 'utf8'));
  if (!['uploadUrl', 'installKey', 'uploadSigningSecret', 'tenantId'].every(k => typeof credentials[k] === 'string' && credentials[k])) throw new Error('invalid_credentials');
  return { url: endpoint(credentials.uploadUrl, config.endpoint), installKey: credentials.installKey, secret: credentials.uploadSigningSecret, tenantId: credentials.tenantId };
}

/** A send failure as one of a fixed set of codes. Never log filesystem paths,
 * provider data, credentials or response text. */
export function uploadError(error: unknown): string {
  const code = error instanceof Error ? error.message : '';
  return /^(upload_http_\d+|upload_network_error|upload_deadline|invalid_upload_response|invalid_endpoint|endpoint_origin_mismatch|insecure_endpoint|row_too_large|invalid_credentials)$/.test(code) ? code : 'credentials_unavailable';
}

export async function sendPending(state: State, config: Config, options: { home: string; now: number; velocityOnly?: boolean; previous?: SessionSnapshot; receipts?: UploadReceipt[] }): Promise<number> {
  const includeVelocity = options.velocityOnly === true || config.sendVelocity === true;
  const hasPending = options.velocityOnly ? Object.keys(state.velocityPending ?? {}).length > 0 : Object.keys(state.pending).length > 0 || state.metadataPending || (includeVelocity && Object.keys(state.velocityPending ?? {}).length > 0)
    || !sdkRows(state, true).next().done;
  if (!hasPending || options.now < state.nextSend) return 0;
  let sent = 0;
  try {
    const upload = openUpload(config, options.home), runDeadline = Date.now() + 120_000;
    const metadata = !options.velocityOnly && state.metadataPending;
    const previous = metadata ? options.previous : undefined;
    const acknowledged = previous && state.sessionAck === receipt(upload, config, previous) ? previous.rows : undefined;
    const batches = makeBatches(state, upload.tenantId, options.now, config, options.velocityOnly === true, acknowledged);
    const acceptMetadata = () => {
      state.metadataPending = false;
      if (metadata) state.sessionAck = receipt(upload, config, sessionSnapshot(state, false));
    };
    if (!options.velocityOnly && state.metadataPending && !batches.some(b => b.clearsMetadata)) {
      acceptMetadata();
    }
    for (const batch of batches) {
      const nowMs = Date.now();
      if (nowMs >= runDeadline) throw new Error('upload_deadline');
      const batchDeadline = Math.min(runDeadline, nowMs + 30_000);
      const wire = JSON.stringify(batch.body);
      const startedAt = Date.now();
      let outcome: 'ack' | 'failed' = 'failed';
      try {
        await post(upload.url, wire, upload.installKey, upload.secret, batchDeadline);
        outcome = 'ack';
      } finally {
        // Preserve the attempted bytes and compare retries without the envelope clock.
        // Observation is private to the local log and cannot change a POST's result.
        try {
          if (options.receipts) {
            const { sentAt: _sentAt, ...content } = batch.body as Record<string, any>;
            const sha = (text: string) => crypto.createHash('sha256').update(text).digest('hex');
            options.receipts.push({
              startedAt, endedAt: Date.now(), outcome,
              wire: sha(wire), content: sha(JSON.stringify(content)),
              hours: content.hours?.length ?? 0, velocity: content.velocity?.length ?? 0,
              sessions: content.sessions?.length ?? 0, seats: content.seats?.length ?? 0,
            });
          }
        } catch { /* Observation never affects delivery. */ }
      }
      for (const key of batch.keys) { delete state.pending[key]; if (state.pendingAt) delete state.pendingAt[key]; }
      const replayPendingAt = state.velocityReplays?.['__velocity_rebuilt__']?.pendingAt;
      for (const key of batch.velocityKeys) {
        delete state.velocityPending[key];
        if (state.velocityPendingAt) delete state.velocityPendingAt[key];
        if (replayPendingAt) delete replayPendingAt[key];
      }
      if (state.pendingAt && !Object.keys(state.pendingAt).length) delete state.pendingAt;
      if (state.velocityPendingAt && !Object.keys(state.velocityPendingAt).length) delete state.velocityPendingAt;
      if (replayPendingAt && !Object.keys(replayPendingAt).length) delete state.velocityReplays!['__velocity_rebuilt__']!.pendingAt;
      for (const [day, id] of batch.sdkKeys) {
        const row = sdkGet(state, day, id)!; row[6] = false; sdkPut(state, day, id, row);
      }
      if (batch.clearsMetadata) acceptMetadata();
      sent += batch.body.hours.length + (batch.body.velocity?.length ?? 0);
      state.lastSend = new Date(options.now).toISOString();
    }
    if (!options.velocityOnly) state.metadataPending = false;
    state.lastError = null; state.failures = 0; state.nextSend = 0;
  } catch (error) {
    state.lastError = uploadError(error);
    state.failures = Math.min(state.failures + 1, 10);
    state.nextSend = options.now + Math.min(3_600_000, 60_000 * 2 ** (state.failures - 1));
  }
  return sent;
}
