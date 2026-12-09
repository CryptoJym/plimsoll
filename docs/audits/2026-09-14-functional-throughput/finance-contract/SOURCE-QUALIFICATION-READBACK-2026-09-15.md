# Finance source qualification readback — 2026-09-15

## Result

**Not qualified.** The latest native Plimsoll suite bridge readback reports Finance `unavailable` with `reason=qualified_export_failed` at `stage=summary_verify`. No monetary snapshot, source artifact digest, statement, attestation, company binding, or recognized amount was published.

## Native evidence

- Readback: `/Users/utlyze/Library/Memory/ops/plimsoll-suite-bridge/latest.json`
- Publisher source commit: `d215601c38e970b5ee08539d38ec6bc3c90f0652`
- Finance result: `accepted=true`, `state=unavailable`, `observedAt=null`
- Failure record: `financeSource.state=unavailable`, `financeSource.reason=qualified_export_failed`, `financeSource.stage=summary_verify`, `financeSource.errorType=RuntimeError`
- Bridge receipt timestamp: `2026-09-15T18:10:26.426521+00:00`
- `secretPrinted=false`

The bridge's `accepted=true` means the health result was accepted as a publication outcome; it does not mean the monetary source was accepted. The source remains unavailable until the owner supplies an immutable artifact and native qualification packet.

## Consequence for the delivery graph

`eco-6hoxj.124.2` remains in progress. `eco-6hoxj.124.3` must remain blocked from production reader wiring until the source-owner packet satisfies the contract. The current Finance health feed cannot be relabeled as recognized expense, cash movement, revenue, or a zero-value snapshot.

The next valid input is the source-owner response for `nrf-j86.17.4.3`: immutable artifact/version and digest, authorized company/workspace scope, exact requested period and watermark, statement/attestation/evidence references, identity and replay rules, allocation/reversal rules, and explicit refusal cases. Monetary values are not required in the shared packet.

## Check performed

Read-only JSON readback and contract comparison completed from the existing publisher path. No publisher, source ledger, credentials, schedule, database, cloud application, or deployment was changed.

## Bounded failure analysis

A read-only inspection of the immutable edition and the publisher validator identifies the current deterministic blocker: the oldest successful source timestamp is `2026-09-08T02:24:27.698Z`, while the edition ends at `2026-09-08T00:00:00.000Z`. The validator permits the period watermark but rejects a source older than its 24-hour freshness limit; on the September 15 bridge run this produces an unavailable result (the bridge intentionally records only the safe `qualified_export_failed` category).

The edition's structural checks are otherwise observable as complete: the manifest and export agree on the period, immutable identities, four-account scope, sixteen exported/observed rows, one removed row, zero unknown accounts/rows and zero scope violations; the Plaid reconciliation receipt has two successful items and zero scope violations. These checks establish source-shape integrity only. The files are explicitly classified `UNKNOWN`, the company scope is `import_workspace_not_legal_entity`, and no recognized-expense or project-allocation publication exists. They cannot qualify the FinanceSnapshot contract or feed `.124.3`.

## September 15 18:21 MDT source-owner reconciliation

The existing backend lead delivered a direct read-only source investigation and offline succession packet. The earlier instruction to wait for a source-owner response is superseded: the original Finance owner has been dormant since September 8. The source app is `company-expense-tracker`; PostgreSQL remains reachable, while application/worker activation and runtime-role separation are unfinished. Root has not started those services or repointed the bridge.

The bounded packet under `docs/build/2026-09-07/finance-succession/` reproduces the pinned config by self-proof and remains unaccepted for live use pending integration review. It does not refresh Plaid, establish recognition, or fill the empty bill/allocation/report approval tables. The draft mapping needs correction before implementation: approval time is not an observation watermark, future timestamps must be refused rather than clamped, and absent attestation must remain absent. Root sent those findings to the existing backend lead (Inbox `0a74c9f3-01f6-4394-8469-2ac93332c3a9`).

Current real dependencies are source runtime/access qualification, a fresh immutable edition with genuine coverage, and authoritative recognized lines with legal-company and allocation facts. An old `human` tracker label alone does not supersede James's current delegated authority or require a new approval. Any actual explicit hold must be identified from its source and preserved. Never fabricate recognition or ownership to remove a missing-data state. Adapter engineering can proceed against a frozen truthful interface and fixtures while real source acceptance remains open.

## Fresh source adoption — September 15, 18:57 MDT

Backend daily collection was explicitly enabled by James and its first company-scoped canary completed. Root independently validated immutable manifest `8ebcdbc32148196361f3cd92cd4f92d69b446186ad5f7ab10ddb2621ad37ff4a` through pinned exporter `083b7d103d78`, with config SHA `83f0f070d05530822356b02880ec126b4158cba4f0bee38a7126038cda4b2b43`. Root changed only the two Finance config constants under the existing bridge lock; the native publish accepted the fresh partial source at 00:49:55Z. The signed-in Connections page displays source partial, observed 00:41:36UTC, received 00:49:55UTC, 12 unresolved entries and unavailable project mappings/reconciled periods. Receipt and exact rollback preimage: `fresh-source-20260915/BRIDGE-ADOPTION.json`.

This resolves the stale September 8 source-health edition. It does not provide recognized expenses, approved allocations, legal-entity binding or project revenue. The natural daily collection recurrence is not yet observed. Daily edition export and bridge adoption are a separate downstream dependency: root asked the backend owner for the bounded succession mechanism in Inbox `87695f33-80fc-4782-9287-a7aebfac9aec`; no automatic adoption claim is made.
