# hev search

**hev search** is a vector, full-text, and hybrid search engine that runs directly on object storage. It pairs LanceDB (vector + BM25 search over S3) with foyer (a RAM + NVMe cache), so data sits on cheap object storage while repeated queries are served from cache without a backend round-trip.

It is a hard fork of [firnflow](https://github.com/gordonmurray/firnflow) by Gordon Murray, now developed independently. The original copyright and [Apache-2.0 license](LICENSE) are retained.

## Built to run behind hev layer

hev search is the **engine**. It is designed to run behind **[hev layer](https://hevlayer.com)**, the gateway that fronts it — Layer is its only client, reachable over a `NetworkPolicy`. This split is the main difference from stock firnflow:

- **Layer owns the edge** — authn and authz, semantic caching, rate limiting, and the API contract and clients.
- **hev search owns the engine** — vector / FTS / hybrid search, LanceDB storage on object storage, and index caching. The only tenancy concept it keeps is physical: a namespace is an isolated object-storage prefix.

The engine itself is an open, trusted internal service — it does no auth of its own. Don't expose it directly; put Layer (or another authenticating gateway) in front.

## Performance

Benchmarked at 100,000 vectors of 1536 dimensions against AWS S3 in `eu-west-1`:

| Query path | p50 latency |
| --- | --- |
| Cold, no index (brute-force scan over S3) | ~25.1 s |
| Cold, IVF_PQ index (first run of a query) | ~979 ms |
| Warm (byte-identical repeat, served from cache) | ~72 µs |
| End-to-end HTTP, warm | < 5 ms |

An **IVF_PQ index** turns an unindexed ~25 s scan into a ~979 ms cold query. Build it with `POST /ns/{ns}/index` after your first writes. The **result cache** returns byte-identical repeats in microseconds and uses the namespace version to invalidate results after writes. The NVMe **object cache** keeps immutable byte ranges local for new queries over already-read data. Setting `HEVSEARCH_CACHE_NVME_PATH` enables it for remote storage with a 1 GiB budget under that directory. Use `HEVSEARCH_OBJECT_CACHE_ENABLED=false` to opt out.

Embedded/container hosts can make that residency a readiness contract. Every
successful IVF_PQ build emits a versioned hydration manifest containing the
immutable Lance index objects for that exact table version. The host calls
`NamespaceManager::hydrate_index` with an explicit byte budget and bounded
concurrency before opening readiness. It fails on a stale version, incomplete
admission, or budget overflow; mutable Lance manifests and transaction objects
always bypass the cache. A hydrated whole index object serves later bounded,
offset, suffix, and HEAD reads locally, so the first novel query can be checked
for zero index-object backend GETs. See [issue #50](https://github.com/hev/search/issues/50).

## Architecture

Tiered storage:

1. **L1 — RAM cache** (foyer): microsecond reads for the hottest queries.
2. **L2 — NVMe cache** (foyer): durable cache for high-volume results.
3. **L3 — object storage** (LanceDB on S3): the source of truth; each namespace is its own object-storage prefix.

Built on **axum** (REST API), **LanceDB** (vector + BM25 on object storage), **foyer** (hybrid RAM/NVMe cache), and **Prometheus** (cache-hit and backend-request metrics).

## Quickstart

The engine speaks a small internal REST API. In production you reach it through hev layer; the calls below talk to it directly for local development.

### 1. Launch the stack

MinIO storage + the hev search API, via Docker Compose:

```bash
git clone https://github.com/hev/search
cd search
docker compose up --build
```

### 2. Upsert a vector

The API is live at `http://localhost:3000`:

```bash
curl -X POST http://localhost:3000/ns/demo/upsert \
     -H 'Content-Type: application/json' \
     -d '{"rows": [{"id": 1, "vector": [1.0, 0.0, 0.0, 0.0], "attributes": {"section": "warnings"}}]}'
```

Upsert is keyed by `id` and latest-write-wins. Rows may carry scalar `attributes` for filtering and facets.

### 3. Search

```bash
curl -X POST http://localhost:3000/ns/demo/query \
     -H 'Content-Type: application/json' \
     -d '{"vector": [1.0, 0.0, 0.0, 0.0], "k": 1}'
```

Add `"filter": "id > 1000"` to scope the search, or `"include_vector": false` to drop vectors from the response.

Use the [scalar query endpoint](docs/scalar-query.md) for ordered top-k and exact grouped counts.

### 4. Check the savings

```bash
curl http://localhost:3000/metrics | grep s3_requests
```

(`hevsearch_s3_requests_total` counts requests against whichever backend is configured.)

## CLI

`cli/` ships `hev`, a Go operator CLI for the same internal REST surface — an interactive TUI browser for humans and clean JSON output for scripts and agents:

```bash
cd cli && make install   # drops `hev` in $GOBIN

hev                      # TUI: browse namespaces → documents → full JSON
hev ls                   # list namespaces (pipe it and you get JSON)
hev query -n demo "brown fox" -k 5 --filter "section = 'warnings'"
hev index create -n demo --wait
```

Endpoint resolution: `--url` > `HEVSEARCH_URL` > the active profile in `~/.hevsearch/config.toml` (`hev env add`) > `http://localhost:3000`. To reach an engine running behind hev layer's `NetworkPolicy`, port-forward the engine Service (`kubectl port-forward svc/hevsearch 3001:3000`) and keep it as a profile — the CLI is the operator/admin path, not the inbound wire. See `cli/README.md` for the full command tree.

## Storage backend

Backend choice is operator config, not a recompile. Point hev search at a bucket with `HEVSEARCH_STORAGE_URI`. The supported, validated path is **AWS S3** (and S3-compatible MinIO for local dev):

```bash
# AWS S3
HEVSEARCH_STORAGE_URI=s3://my-hevsearch-bucket
HEVSEARCH_S3_REGION=eu-west-1
# Credentials from the standard AWS chain (instance profile, AWS_ACCESS_KEY_ID/…).

# MinIO (local / self-hosted)
HEVSEARCH_STORAGE_URI=s3://hevsearch
HEVSEARCH_S3_ENDPOINT=http://localhost:9000
HEVSEARCH_S3_ACCESS_KEY=minioadmin
HEVSEARCH_S3_SECRET_KEY=minioadmin
```

`HEVSEARCH_STORAGE_URI` takes an optional prefix (`s3://shared-bucket/tenants/acme`) when several deployments share one bucket; namespace tables live at `{root}/{namespace}/`. Correctness depends on the store offering linearizable compare-and-swap (`If-None-Match: *`) for Lance's commit protocol. Other S3-family backends and native GCS have been validated against this contract — see [the docs](https://hevsearch.com/configuration.html) for their config and the full compatibility matrix.

## Development

Containerized toolchain — no local Rust needed:

```bash
# Full test suite (requires MinIO)
./scripts/cargo test --workspace -- --ignored

# Cold-vs-warm latency benchmark
./scripts/cargo run --release -p hevsearch-bench
```

Native bounded SQL/aggregate execution and metadata-first schemas are documented in
[Native aggregates](docs/native-aggregates.md).

MinIO's public images are no longer available. The Compose fixture and Linux CI
build the same test release from pinned official source commit
`07c3a429bfed433e49018cb0f78a52145d4bedeb`; no third-party image mirror or `mc`
is needed. Without Docker, Go 1.24.2+ can build the isolated fixture with
`./scripts/build-test-minio /absolute/owned/path/minio`; start it on owned ports
with public test credentials `minioadmin:minioadmin`, then run
`./scripts/init-test-bucket http://127.0.0.1:9000 hevsearch-test`.
This source-built fixture is for tests only; it is not a production storage
rollout or an engine image publication.

Phrase predicates and bounded conditional writes are documented in
[guarded mutations](docs/guarded-mutations.md), including concurrency, legacy
profile restrictions and unknown write outcomes.
