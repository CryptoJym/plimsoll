// A spawned Codex rollout opens with the leaf's session_meta, then sometimes
// replays session_meta from its parent. That history belongs to the same
// rollout but cannot change the leaf's owner, creator or repository.
type Identity = {
  session: string;
  parentSessionKey?: string | null;
  ancestorHeader?: string;
};

export function codexHeader(ctx: Identity, p: Record<string, unknown>): boolean {
  const raw = p.id || p.session_id;
  const id = typeof raw === 'string' ? raw.slice(0, 512) : '';
  const from = p.parentSessionKey ?? p.parent_session_id ?? p.parent_thread_id;
  const parent = typeof from === 'string' && from ? from.slice(0, 200) : null;
  if (id && id !== ctx.session && ctx.session && (id === ctx.parentSessionKey || id === ctx.ancestorHeader)) {
    if (parent && parent !== ctx.session && parent !== id) ctx.ancestorHeader = parent;
    else delete ctx.ancestorHeader;
    return false;
  }
  if (id && id !== ctx.session) {
    ctx.session = id;
    delete ctx.parentSessionKey;
    delete ctx.ancestorHeader;
  }
  if (from !== undefined) ctx.parentSessionKey = parent === ctx.session ? null : parent;
  return true;
}
