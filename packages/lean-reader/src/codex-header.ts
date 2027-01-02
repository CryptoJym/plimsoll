// A spawned Codex rollout opens with the leaf's session_meta, then sometimes
// replays session_meta from its parent or earlier ancestors. That history
// belongs to the same rollout and cannot change the leaf's owner, creator or
// repository, even if an ancestor header is repeated.
type Identity = {
  session: string;
  parentSessionKey?: string | null;
  ancestorHeader?: string;
  ancestorHeaders?: string[];
};

const SENTINELS = new Set(['unknown', '(unknown)', 'none', 'null', 'n/a']);
const isSentinelId = (s: string): boolean => {
  const lowered = s.replace(/^[\s\u00A0\u1680\u2000-\u200B\u2028\u2029\u202F\u205F\u3000\uFEFF]+|[\s\u00A0\u1680\u2000-\u200B\u2028\u2029\u202F\u205F\u3000\uFEFF]+$/g, '').toLowerCase();
  return !lowered || SENTINELS.has(lowered);
};

export function codexHeader(ctx: Identity, p: Record<string, unknown>): boolean {
  const rawId = typeof p.id === 'string' ? p.id.slice(0, 512) : '';
  const rawSess = typeof p.session_id === 'string' ? p.session_id.slice(0, 512) : '';
  const id = !isSentinelId(rawId) ? rawId : !isSentinelId(rawSess) ? rawSess : (rawId || rawSess);
  const from = p.parentSessionKey ?? p.parent_session_id ?? p.parent_thread_id;
  const parent = typeof from === 'string' && from ? from.slice(0, 200) : null;
  const isKnownAncestor = Boolean(
    id && id !== ctx.session && ctx.session
    && (id === ctx.parentSessionKey || id === ctx.ancestorHeader || ctx.ancestorHeaders?.includes(id)),
  );
  if (isKnownAncestor) {
    const chain = ctx.ancestorHeaders ??= [];
    if (!chain.includes(id) && chain.length < 32) chain.push(id);
    if (parent && parent !== ctx.session && parent !== id) {
      ctx.ancestorHeader = parent;
      if (!chain.includes(parent) && chain.length < 32) chain.push(parent);
    }
    return false;
  }
  if (id && id !== ctx.session) {
    ctx.session = id;
    delete ctx.parentSessionKey;
    delete ctx.ancestorHeader;
    delete ctx.ancestorHeaders;
  }
  if (from !== undefined) ctx.parentSessionKey = parent === ctx.session ? null : parent;
  return true;
}
