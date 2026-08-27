# Millipede Roadmap 2.0 — Releases 0.2–0.6

## Summary

This roadmap covers the next several scope-boxed `0.x` releases. Work is sequenced as:

1. Streaming and performance foundations.
2. Anti-blocking identity, proxy, and policy.
3. Impersonating HTTP transport and a Millipede-focused Rustwright fork.
4. Deterministic, then learned, smart rendering.
5. Production lifecycle, observability, and politeness.
6. Distributed Redis crawling.

Reqwest and Chromiumoxide remain supported throughout. Agent frameworks, MCP, model integrations, CAPTCHA solving, and broad Playwright parity are explicitly deferred.

---

## 0.2 — Fast Discovery and Anti-Blocking Policy

### Scope

- Integrate `perf/streaming-extraction` onto current `main`, preserving ordered-link and DOM conformance. Keep eager DOM as the default and expose adaptive processing as opt-in.
- Introduce one coherent session identity spanning headers, browser profile inputs, proxy stickiness, and the future transport-emulation profile.
- Convert anti-bot detection into typed policy input that can choose retry, proxy rotation, identity rotation, browser promotion, or terminal failure.
- Add tiered proxies with per-domain success feedback, session stickiness, bounded retained history, and fallback between tiers.
- Expand WAF/block classification while keeping custom detectors composable.

### Exit Criteria

- Adaptive and eager extraction produce conformant URL ordering, base-URL handling, selector behavior, and encoding fallbacks.
- Extraction benchmarks show the streaming path's benefit without regressing warm-DOM workloads outside agreed thresholds.
- Identity consistency tests prove that headers, proxy choice, and fingerprint inputs remain stable for a session.
- Retry and tiered-proxy decisions pass deterministic simulations covering success, blocks, exhaustion, and recovery.

---

## 0.3 — Impersonating Transport and Rustwright Provider

### Impersonating HTTP Transport

- Build an optional `millipede-http-wreq` backend while retaining Reqwest as the default.
- Require Rust 1.85 compatibility, Linux/macOS CI, redirect/cookie/proxy/streaming parity, cancellation safety, and verified TLS/HTTP2/header behavior before release.
- Treat `wreq`'s BoringSSL build requirements and current release-candidate status as explicit gates rather than imposing them on default users. See the [wreq project](https://github.com/0x676e67/wreq).
- Preserve the existing `HttpClient` contract so custom and test transports continue to work without depending on either concrete backend.

### Rustwright Fork and Provider

- Fork Rustwright to `satvik007/rustwright` from a pinned snapshot. Do not continuously merge upstream changes during this roadmap.
- Limit fork development to Millipede needs: native async Rust APIs, local launch and remote CDP, proxy/argument handling, navigation response metadata, cookies, headers, request interception, initialization scripts, waits/actions, screenshots, OOPIF correctness, and deterministic close-and-reap behavior.
- Remove telemetry or make it strictly opt-in for library consumers.
- Add `millipede-browser-rustwright` behind the existing `BrowserProvider` interface.
- Keep Chromiumoxide available until Rustwright passes the same provider-conformance, lifecycle, and soak suites.
- Do not pursue Rustwright's full Playwright surface, non-Rust language bindings, Firefox/WebKit, MCP, or agent CLI. Rustwright remains alpha and Chromium-only today; see its [status and limitations](https://github.com/Skyvern-AI/rustwright/blob/main/README.md).

### Exit Criteria

- The wreq backend satisfies the full buffered and streaming `HttpClient` conformance suite on Linux and macOS without changing default features.
- Browser-profile fixtures verify coherent TLS, HTTP/2, header order, and header values for supported profiles.
- The Rustwright provider passes every provider-neutral browser test currently applied to Chromiumoxide.
- Repeated launch, crawl, page retirement, shutdown, and forced-error tests leave no orphan browser processes.
- Chromiumoxide and Reqwest remain usable fallbacks with no mandatory dependency on wreq, BoringSSL, or Rustwright.

---

## 0.4 — Smart and Adaptive Rendering

### Deterministic Smart Rendering

- Rework `SmartCrawler` around typed rendering decisions using response quality, anti-bot results, status, framework/hydration signals, content sufficiency, route labels, and user validators.
- Persist host/route rendering preferences with a versioned schema and bounded retention.
- Add main-document interception so a promoted browser attempt can reuse the initial HTTP response while loading scripts and subresources normally.
- Add a hybrid HTTP/browser cache with profile-aware keys, freshness rules, and rejection of empty or blocked shells.
- Make browser startup lazy and account for HTTP and browser capacity separately.

### Learned Rendering

- Introduce a buffered handler-effects API that prevents sampled or fallback executions from double-writing datasets, queues, or state.
- Add an experimental rendering predictor only after buffered effects are available.
- Keep learned prediction opt-in; deterministic heuristics remain the stable default.
- Persist predictor state and training examples through versioned recoverable state.
- Track HTTP-only runs, browser promotions, cache avoidance, detection samples, mispredictions, and latency/cost deltas.

### Exit Criteria

- Static pages stay on HTTP, JS shells promote, and blocked responses follow the configured mitigation path.
- Browser promotion does not refetch the main document from the origin when response replay is supported.
- Cache tests prevent empty, challenged, or profile-incompatible responses from poisoning later crawls.
- Sampled dual execution commits side effects exactly once, including failure and cancellation paths.
- The learned predictor can be disabled without changing deterministic smart-crawler behavior.

---

## 0.5 — Production Lifecycle and Politeness

### Lifecycle and Recovery

- Add built-in SIGINT/SIGTERM handling with idempotent graceful stop, final persistence, queue-lease release, and configurable escalation to abort.
- Wire automatic restoration for statistics and registered saved state.
- Add explicit pause, resume, migrating, persisting, stopping, and aborting lifecycle events.
- Ensure owners can await complete shutdown and observe persistence or lease-release failures.

### Politeness and Discovery

- Implement robots.txt fetching, caching, user-agent matching, `Allow`/`Disallow`, `Crawl-delay`, and `Request-rate` enforcement.
- Discover sitemaps declared by robots.txt and pass them through existing sitemap limits, deduplication, and queue policies.
- Combine robots-derived delays, explicit limits, 429 penalties, and response-latency feedback under one per-origin scheduler contract.

### Observability and Resource Control

- Activate CPU, memory, runtime-lag, and client-rate-limit signals automatically from configuration.
- Define stable tracing spans and an optional metrics integration with documented Prometheus/OTLP examples.
- Emit system snapshots through the event stream.
- Add configurable memory ceilings and disk spooling for large response bodies and result streams.
- Strengthen filesystem durability and make production-safe purge/resume behavior explicit.

### Exit Criteria

- SIGINT/SIGTERM tests prove state is persisted and leases are released before clean exit.
- Restart tests restore registered state and cumulative statistics without double-counting active work.
- Robots fixtures cover grouping, wildcard matching, precedence, status handling, crawl delays, request rates, and sitemap declarations.
- Stable span and metric names are documented and verified through an in-process recorder.
- Memory-pressure tests spool large bodies without changing handler-visible content or leaking temporary files.

---

## 0.6 — Distributed Crawling

### RequestQueue v2 Semantics

- Evolve `RequestQueue` leases to include renewal and fencing tokens without allowing stale workers to complete reclaimed requests.
- Define completion semantics that account for leased requests, deferred retries, background ingestion, sitemap tandem sources, and migration.
- Release all owned leases during migration or graceful shutdown and recover abandoned work after worker failure.
- Publish a shared queue-backend conformance suite covering every lease transition.

### Redis Backend

- Add `millipede-storage-redis` with atomic deduplication, enqueue, lease, renew, complete, reclaim, and forefront operations.
- Use server-side atomic operations for ownership transitions and completion checks.
- Add optional distributed per-origin throttling while keeping local limiting as the default.
- Document deployment topology, Redis persistence expectations, key namespacing, cleanup, and rolling upgrades.

### Exit Criteria

- Multi-process tests cover worker crashes, network interruption, duplicate delivery, stale owners, lease expiry, renewal races, and rolling restarts.
- A stale fencing token can never complete or reclaim a request owned by a newer worker.
- Crawls do not finish while background ingestion, tandem sitemap input, deferred retry, or leased work remains.
- Redis and in-memory/filesystem backends pass the same semantic conformance suite where their documented guarantees overlap.

---

## Public Interfaces and Documentation

- Add optional backend crates: `millipede-http-wreq`, `millipede-browser-rustwright`, and `millipede-storage-redis`.
- Extend fingerprinting from header-only profiles to a coherent session identity shared by HTTP, TLS emulation, browser initialization, viewport, locale, timezone, and proxy selection.
- Add typed block-mitigation and rendering-decision hooks rather than embedding policy inside individual crawler kinds.
- Extend queue leases with renewal and fencing semantics and publish one shared backend conformance suite.
- Document all additive or breaking public API changes with migration notes and regenerate public-API baselines per release.
- Link this roadmap from the existing roadmap and root documentation, and mark promoted entries in `docs/tracked-issues.md`.
- Record phase-start ADRs for streaming defaults, impersonating transport, the Rustwright fork boundary, smart-rendering side effects, robots policy, and distributed queue semantics.

---

## Test and Acceptance Strategy

- Preserve the current workspace gates: formatting, Clippy, tests, docs, examples, Rust 1.85 MSRV, semver checks, and public-API baselines.
- Require deterministic offline fixtures for block detection, fingerprints, robots, rendering decisions, cache behavior, and proxy learning.
- Run shared live-browser conformance against both Chromiumoxide and Rustwright, plus repeated lifecycle and orphan-process soak tests.
- Maintain benchmark comparisons for eager/adaptive extraction, Reqwest/wreq, Chromiumoxide/Rustwright, HTTP-only/smart/browser crawling, and Redis queue throughput.
- Keep external anti-bot and fingerprint probes as ignored/manual diagnostics; CI must not depend on third-party sites.
- Require Redis integration tests against a real ephemeral Redis instance, including killed-worker and stale-fencing scenarios.

---

## Assumptions and Explicit Deferrals

- This is a roadmap for `0.2` through approximately `0.6`, not a commitment to product version 2.0 or a complete path to 1.0.
- Agent frameworks, LLM providers, MCP, search/research tooling, semantic memory, and autonomous browser actions are deferred to a later study and roadmap.
- Millipede may detect and report CAPTCHA/challenge pages and expose user hooks, but ships no built-in challenge solver or automated challenge interaction.
- The Rustwright fork starts from a pinned upstream snapshot and ignores ongoing upstream changes for this roadmap; upstreaming useful work can be reconsidered later.
- Chromiumoxide and Reqwest remain supported fallbacks; experimental backends do not become defaults until their stated gates pass.
- Tokio-only execution, Rust 1.85 MSRV, `unsafe_code = "deny"`, and the existing dual license remain unchanged.
- CLI, Apify storage, broad utility/extras packages, WARC, WASM, and additional browser engines remain outside this roadmap horizon.

