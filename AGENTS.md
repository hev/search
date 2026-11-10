# hev search — agent & engineering guide

This is **hev search**, the proprietary vector / FTS / hybrid search engine that
runs **behind hev layer** (origin `github.com/hev/search`). It began as a fork of
[firnflow](https://github.com/gordonmurray/firnflow) by Gordon Murray, but it is
now a **hard fork** — developed as ours, no longer feeding upstream. The
`README.md` carries the public product framing; *this* file is the internal frame
for the engine's purpose, plus the engineering rules for the hev search engine.
The Layer-side strategy lives in
`../layer/docs/rfcs/0086-hev-search-vectorstore-backend.md` (RFC 0086) — read it
before reasoning about direction.

## The one frame: search is the engine, Layer is the edge

hev layer (the gateway in `../layer`) fronts this engine. The division of labor
is the most important thing to internalize, because it decides what belongs here
and what does not:

- **search owns the engine** — vector / FTS / hybrid search, LanceDB storage on
  object storage, the IVF_PQ / BM25 / scalar index lifecycle, and the foyer
  (L1 RAM / L2 NVMe) + object and exact-result caches. This is the moat. Keep
  it and deepen it.
- **Layer owns the edge** — auth, per-tenant authorization, rate limiting, the
  inbound (Turbopuffer-shaped) wire, query history, embedding, and cost. The
  engine runs behind a `NetworkPolicy` reachable only by the Layer gateway (data
  path) and operator (admin path).

The rule that falls out: **don't build into the engine what Layer owns, and don't
make Layer reimplement what the engine owns.** A new auth / rate-limit / tenancy
feature here is a smell; so is gateway-side filtering / fusion / facet math in
Layer.

## Engine (keep) vs edge (shed)

Because Layer is the edge, the fork **sheds the edge features** stock firnflow
carries for being internet-facing:

- **Shed:** auth (`HEVSEARCH_API_KEY` / `HEVSEARCH_ADMIN_API_KEY` /
  `HEVSEARCH_METRICS_TOKEN`), rate limiting (`HEVSEARCH_RATE_LIMIT_RPS` /
  `_BURST`), `HEVSEARCH_TRUST_PROXY_HEADERS`, the preauth IP limiter. Layer is the
  auth boundary; the engine is a trusted internal service. **Auth is the flagship
  removal** — tracked as engine RFC 0002 (`docs/rfcs/0002-remove-auth.md`).
- **Keep:** everything in the engine list above — including the internal caches,
  even though Layer also runs a document cache. They are not duplicates:
  the engine's caches live *at the data* (query results, S3 byte-ranges); Layer's
  document cache adds **point-fetch-by-id**, which the engine lacks. Complementary,
  not redundant.

## This is a hard fork

- `origin` = `github.com/hev/search`. It began as a fork of
  `github.com/gordonmurray/firnflow` but **no longer tracks it**.
- **We send nothing upstream** and **don't rebase on upstream releases** as a
  discipline. Cherry-pick a specific upstream fix by hand if it's worth having;
  otherwise treat the engine as ours and diverge.
- The original copyright + Apache-2.0 license are retained in `LICENSE`; the engine
  source stays public. Hard fork is a development posture, not a relicensing.

The fork has stopped tracking upstream. That changes how every delta is handled:

- **It's ours now.** Additive engine capability (filter, arbitrary metadata
  columns, facets) and subtractive edge removals (auth, rate limiting) are **both
  local and permanent**. There is no "additive work goes upstream" path anymore —
  **we send nothing back to `gordonmurray/firnflow`.**
- **We no longer rebase on pinned upstream releases.** The tracked-fork discipline
  is dropped. If a specific upstream fix is worth having, cherry-pick it by hand;
  don't reintroduce the whole upstream surface, and never let a pull silently
  re-add a deliberately-removed edge feature (auth, rate limiting).
- **The original copyright + license are retained** in `LICENSE` (the engine
  source stays public, Apache-2.0). The hard fork is a development posture, not a
  relicensing.

This is intentional divergence, not debt. The engine is a first-party product with
its **own** issues and RFCs (`search/docs/rfcs/`) — it no longer borrows Layer's
paper trail for engine work.

## The engine/edge test (apply before adding anything)

Before adding a feature, ask: **is this engine or edge?** (§ "The one frame"
above defines the split.)

- **Engine** (search, storage, indexing, caching, metadata, filter, facets) →
  build it here.
- **Edge** (auth, rate limiting, proxy-header trust, anything tenant / authz) →
  **it belongs in Layer, not here. Don't add it.** Layer is the edge; this engine
  runs behind a `NetworkPolicy`.

## Change protocol — additive vs subtractive

Both kinds of change are **local and permanent** — there is no upstream fate to
weigh anymore:

- **Additive engine capability:** land it in the fork. (Filter, metadata columns,
  facets are ours; they are not contributed back.)
- **Subtractive edge removal:** land it in the fork. Record it so a manual upstream
  cherry-pick doesn't silently re-introduce it. Auth is the canonical removal.
- **Never silently re-add a deliberately-removed edge feature** when pulling any
  upstream fix. If a cherry-pick drags auth / rate-limiting back in, that's a
  regression to re-remove, not an update to accept.

## Don't reimplement what Layer owns

Auth, per-tenant authorization, query history, embedding, and the inbound wire
live in `../layer`. If you catch yourself adding one of them here, stop — it's a
boundary error (§ "What the engine is NOT" below).

## What the engine is NOT (Layer owns it)

Don't add these here; they live in `../layer`:

- **Auth / tenancy / authorization** — Layer's scoped keys bind a caller to its
  namespace(s). The engine keeps only its physical namespace = object-storage-prefix
  isolation; the *authorization* is Layer's.
- **Query history / clickstream** — Layer logs queries to S3; the engine has
  caches, not a query log. (The engine stores no history of its own.)
- **Embedding** — the engine is bring-your-own-vector. Layer's pipeline embeds and
  POSTs vectors; the engine stores and searches them.
- **The inbound wire** — clients speak Layer's Turbopuffer-shaped API; the engine's
  REST surface is internal.

## Build & test

The toolchain is containerized; no local Rust needed (see `README.md`):

- Run the suite (needs MinIO): `docker compose up -d minio minio-init` then
  `./scripts/cargo test --workspace -- --ignored`.
- CI runs `cargo test --workspace -- --ignored --skip _aws --skip _100_runs_`.
- Integration tests are `#[tokio::test] #[ignore]` (MinIO-gated), driven through
  the axum router with tower `oneshot`; pure validators are unit-tested inline.
  Match that shape.
- **Images go to the mesh-account ECR via `depot`, never GitHub Container
  Registry.** If a workflow or doc points hev images anywhere else, that's a
  defect to retarget at ECR, not the house style.

## Where findings go

An engine gap or bug is the engine's **own** paper trail now — a GitHub issue or
an RFC on **`hev/search`** (RFCs in `docs/rfcs/`), with the workload as the
motivating case. It does **not** go to `hev/layer` (that's for edge findings) and
it does **not** go upstream to `gordonmurray/firnflow` (hard fork). File on
**GitHub, never Linear**.

## Pointers

- `../layer/docs/rfcs/0086-hev-search-vectorstore-backend.md` — the Layer-side
  strategy and direction (fork-as-engine, the capability matrix, the open-stack
  deploy).
- `docs/rfcs/` — the engine's own RFCs (where engine capability gaps land).
- `README.md` — public product framing, full build/test (containerized cargo,
  MinIO-gated tests), storage-backend matrix.
