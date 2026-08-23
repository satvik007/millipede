# ADR-0009: Lazy DOM materialization and adaptive link extraction

## Status

Accepted (Phase 1: `Adaptive` is opt-in; the default remains `EagerDom`). The default flip to
`Adaptive` is a separately gated decision — see Rollout.

## Context

ADR-0005 kept engine link extraction on the pre-parsed `scraper` document because `HtmlContext`
paid for the parse regardless, and re-scanning the same bytes with `lol_html` on top of that parse
was a strict net loss (its d2-vs-d3 table shows streaming is 6–9× slower than selecting from an
already-parsed DOM). ADR-0005 also stated the escape hatch explicitly: a future **parse-free**
extraction path has a different cost model and "would require a new benchmark and ADR". This is
that ADR.

The cross-crawler benchmark (docs/benchmarks-vs-crawlers.md) shows why the parse-free path now
matters. `HtmlKind::execute` unconditionally built the full `scraper` DOM for every response
before the request handler ran. On the accounting-style scenarios — payload (1,023 × 256 KiB
pages), compressed (4,095 × 32 KiB decoded pages), tree/mesh/wide — the bench handler never
touches `ctx.html`, so the dominant per-page cost was building a DOM that was discarded unused:
payload ran at 0.09× spider (≈3.9 s of CPU per trial vs ≈0.3 s), compressed at 0.21×. On the
scraping-style scenarios (books, hn) the handler reads the DOM before enqueueing, so eager parsing
was never wasted — those wins, and the peak-RSS advantage, are hard no-regression gates.

Two constraints shape the design:

- `HtmlContext` must keep exposing the full `scraper::Html` DOM to handlers, with
  `SynchronizedHtml`'s public API unchanged (ADR-0005's soundness analysis of `Send`/`!Sync`
  still applies verbatim).
- Link discovery feeds the crawl frontier. Whichever engine extracts links must be unobservable
  in the frontier: identical resolved URLs, unique keys, and `RequestId`s, or the crawl itself
  becomes dependent on an internal dispatch decision.

## Decision

### `HtmlProcessingMode` on `HtmlKind`

```rust
#[non_exhaustive]
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum HtmlProcessingMode {
    #[default]
    EagerDom, // today's behavior verbatim, incl. eager parse timing in execute()
    Adaptive, // lazy DOM; default-selector discovery streams when eligible
}
```

Configured via `HtmlKindBuilder::processing_mode(..)` or `HtmlKind::with_processing_mode(..)`.
The mode governs lazy materialization *and* extraction dispatch, never results.

### Lazy `SynchronizedHtml`

`SynchronizedHtml` now holds `source: bytes::Bytes` (a refcount bump on the buffered response
body the context already retains — zero copy) plus `OnceLock<Mutex<scraper::Html>>`. The eager
constructor pre-seeds the cell, so `EagerDom` is bit-identical to previous releases including
parse timing. Under `Adaptive` the first query materializes the DOM exactly once
(`OnceLock::get_or_init`; concurrent first touches parse once), from
`String::from_utf8_lossy(&source)` — the same input the eager path fed the parser. All public
methods (`with_html`, `lock`, `select`, `select_first`) keep their exact signatures and the
`Send + Sync` reasoning, positive assertions, and the `Arc<scraper::Html>` compile-fail guard
from ADR-0005 are unchanged. `Debug` never forces a parse.

Timeout semantics: parsing is infallible, so laziness introduces no new failure class, but in
`Adaptive` the first DOM access happens inside the handler and therefore counts against
`request_handler_timeout`. This is documented on the enum and covered by a test that shows the
same oversized document timing out under `Adaptive` and passing under `EagerDom`.

### Materialization-aware extraction dispatch

`HtmlLinkExtractor::extract` dispatches per call, in order:

| condition | path |
|---|---|
| `mode == EagerDom` | DOM (previous behavior, verbatim) |
| custom selector `Some(_)` | materialize + scraper (selector semantics and invalid-selector diagnostics preserved) |
| DOM already materialized | DOM select (ADR-0005's d2 path — far cheaper than another streaming pass) |
| content type `application/xhtml+xml`, or body not valid UTF-8 | materialize + DOM (statically ineligible for streaming) |
| otherwise | streaming `lol_html` pass (`stream.rs`) |

The DOM-already-materialized row is checked before the UTF-8 scan so DOM-reuse dispatch is O(1);
since both rows route to the same DOM path, their relative order is unobservable in results.

That row is what protects books/hn-style handlers: they touch `ctx.html` before enqueueing, so
their extraction takes literally the previous path and never pays for streaming. The public
`HtmlLinkExtractor::new(Arc<scraper::Html>, Url)` is unchanged and always DOM.

### The streaming pass and its parity contract

`stream.rs` exposes a synchronous helper (`HtmlRewriter` is not `Send` and must never cross an
`.await`; `LinkExtractor::extract` is async, so the pass completes before returning to async
code). It mirrors `extract.rs` exactly: default `a[href]` selector; first-`base[href]`-in-document
resolution with invalid-base fallback to the document URL and later bases ignored; the base is
applied after the pass so an anchor preceding its `<base>` is still governed by it.

**Parity contract (hard gate):** for every response where the streaming row can run, the
resolved, admitted URL sequence — post `resolve_raw_url`, post entity decode, post strategy/host
filtering, deduplicated by resolved URL — and therefore unique keys and `RequestId`s must be
identical to the DOM path's, **order included**: `EnqueueLinker` dedupes candidates by resolved
URL before applying `.limit()` truncation (`enqueue.rs`), so relative order of distinct URLs
decides what a limited enqueue keeps, while same-URL duplicates are frontier-invisible. The
dispatch decision is thereby frontier-invisible. Enforcement:

- **Entity decoding.** lol_html returns raw attribute bytes ("The value may have HTML/XML
  entities"), while html5ever decodes character references during tokenization. Hrefs (and the
  base href) are decoded with `htmlize::unescape_attribute`, which implements the WHATWG
  attribute-context rules including the legacy no-semicolon behavior (`&ampb=2` stays raw,
  `&amp b` decodes), applied only when the raw value contains `&`. U+0000 is replaced with
  U+FFFD, matching the tokenizer. Verified by fixtures and differential property tests.
- **Static DOM routing.** `<select>` and `<frameset>` subtrees abort the pass
  (`StreamError::RequiresDom`): a spec tree builder *drops* their illegal children (verified:
  html5ever produces no anchor for `<select><a href>`), which a streaming matcher cannot mirror.
  XHTML content types and non-UTF-8 bodies never reach the pass at all.
- **Pinned constructs.** Behavior was pinned DOM-first with fixtures, then matched in streaming:
  template contents (scraper traverses them; lol_html matches inside them), raw-text and
  RCDATA containers (`script`/`style`/`title`/`textarea`/`xmp`/`iframe`/`noscript`/`noembed`/
  `noframes`/`plaintext` hide apparent anchors in both engines — html5ever parses with
  scripting enabled, and lol_html's tree-builder simulator matches), foreign content (SVG and
  MathML anchors match in both; `xlink:href` matches in neither; CDATA-in-foreign is fed
  through lol_html's tree-builder feedback), misnesting/adoption-agency (elements survive in
  both), and duplicate attributes (both keep the first).
- **Foster parenting and iteration order.** html5ever re-homes content that appears illegally
  inside `<table>` (between the table and its rows/cells) to *before* the table — including
  `<base>` and `<a href>` — so document order genuinely differs from source order there. This
  does **not** diverge the two engines, and not because sets absorb it: `scraper::Html::select`
  iterates `tree.nodes()` in node-creation order, which equals token order, which equals stream
  order. Both paths therefore observe fostered anchors — and pick the first `base[href]` — in
  identical order, so a fostered base can never change the effective base out from under the
  streaming pass, and `.limit()` truncation sees the same prefix. This is a load-bearing
  property of scraper's `Select` (an implementation detail, not a documented guarantee): the
  ordered differential fixtures and property tests pin it, so a scraper upgrade that switches
  `Select` to document-order traversal fails those tests instead of silently splitting the
  frontier. Adversarial variants are pinned too, where lol_html's open-element bookkeeping
  differs from html5ever's insertion modes (mismatched end tags crossing the table, implied
  cell closes, fostered foreign subtrees, `<colgroup>` ejection): creation order still equals
  token order, so no table construct is routed to the DOM path and table-bearing pages keep
  streaming at full speed.
- **Formatting-element clones.** html5ever clones active formatting elements (`<a>` is one)
  during reconstruction and the adoption agency, so the DOM path can emit the same href more
  than once where the stream emits it once (for example `<p><a href="/x">t<p>more`). The clone
  carries identical attributes and resolves to the same URL; within-page dedup runs before
  `.limit()`, so the duplicates are frontier-invisible. This is the only tolerated
  raw-sequence difference; differential tests compare deduplicated ordered sequences (and
  strict raw sequences on clone-free fixtures). Residual observable: per-candidate skip
  reports (for example `StrategyExcluded`) are emitted before dedup, so a *skipped* duplicated
  link yields one more skip report under the DOM path than under streaming.
- **Fallback.** Any genuine rewriter error discards the partial result and falls back to the DOM
  path — streaming can never fail a request. A successful-but-divergent parse must never trigger
  the fallback; divergence is caught by the differential tests and the cross-mode conformance
  scenario instead.
- **Determinism tests.** Four handler shapes (DOM-first, enqueue-first, enqueue-only,
  concurrent-clone-first-touch) discover an identical frontier in both modes, over a site
  exercising entity-encoded hrefs, `<base>` resolution, fragments, in-page duplicates, and
  off-host links.

### Dependencies

`lol_html =2.8.1` moves from dev-dependencies to dependencies (already workspace-pinned and
bench-exercised since ADR-0005). `htmlize 1.1` (MIT OR Apache-2.0, declared MSRV 1.60; pulls
`phf`/`memchr`/`pastey`) is added with the `unescape` feature. `cargo deny check` (advisories,
bans, licenses, sources) and `cargo +1.85 check --workspace --all-features` both pass with the
new graph.

## Measurements

`cargo bench -p millipede-html --bench link_extraction` with rustc 1.96 (`aarch64-apple-darwin`)
on a 12-core Apple M2 Pro MacBook Pro with 32 GB RAM. Documents are deterministic single pages of
the target size with one anchor per ~200 bytes of nested markup (mixed relative / same-domain /
off-domain hrefs), mirroring the shape of the spider-bench accounting pages. Values are
Criterion point estimates per document.

| document | streaming_cold | dom_cold (parse + select) | dom_warm (pre-parsed select) | dom_first dispatch | enqueue_first (stream + later parse) |
|---|---:|---:|---:|---:|---:|
| 4 KiB | 13.32 µs (13.30–13.34) | 49.10 µs (48.89–49.32) | 3.546 µs (3.537–3.556) | 3.622 µs (3.606–3.642) | 61.28 µs (60.90–61.70) |
| 32 KiB | 97.66 µs (97.25–98.16) | 407.7 µs (406.8–408.6) | 23.83 µs (23.75–23.91) | 23.68 µs (23.63–23.73) | 626.2 µs (601.1–652.5) |
| 256 KiB | 863.8 µs (837.0–896.9) | 3.323 ms (3.279–3.379) | 230.7 µs (223.6–237.3) | 217.0 µs (213.8–219.9) | 3.674 ms (3.662–3.688) |

Gates evaluated on this run:

- `streaming_cold` ≥3× faster than `dom_cold` at ≥32 KiB: **pass** — 4.17× at 32 KiB, 3.85× at
  256 KiB (and 3.69× already at 4 KiB).
- `dom_then_enqueue_dom_first` within 5% of `dom_warm` (DOM-reuse dispatch, zero streaming
  passes — also asserted structurally by unit tests): **pass** — +2.2% / −0.6% / −5.9%, with
  overlapping confidence intervals at 32 and 256 KiB.
- `selector_bench` d2 (pre-parsed select) within ±10% of the ADR-0005 baseline: **pass** —
  45.81 µs / 131.94 µs / 1.0432 ms per four-document batch vs ADR-0005's 45.656 µs / 136.25 µs /
  1.0190 ms (+0.3% / −3.2% / +2.4%).

The `dom_then_enqueue_enqueue_first` row quantifies the documented double-work of enqueue-first
handlers that later touch the DOM: they pay one streaming pass on top of the parse they were
always going to pay. DOM-first handlers never pay for streaming.

## Rollout

Phase 1 (this ADR): `Adaptive` ships opt-in; `EagerDom` stays the default and is bit-identical to
previous releases. The spider-bench engine opts in explicitly, disclosed in the report alongside
the existing sessions-off disclosure.

Phase 2 (default flip) is a separate decision gated on: differential property tests green; the
adversarial-HTML conformance scenario (Track D) producing identical normalized URL sets, request
IDs, server hit-sets, and off-host counts under both modes across 5 trials; books/hn throughput
and peak-RSS no-regression gates holding with the bench running `Adaptive`; and a clean full
suite. Until all of those hold, `EagerDom` remains the default indefinitely.

## Consequences

- Accounting-style crawls (fetch + enqueue, DOM untouched) skip DOM construction entirely under
  `Adaptive`; scraping-style crawls are unaffected by construction because dispatch reuses the
  materialized DOM.
- Peak RSS improves on pages whose DOM is never built; `SynchronizedHtml` otherwise costs one
  `Bytes` refcount clone per page.
- `lol_html` joins the production dependency graph, scoped to default-selector link discovery;
  handlers still see only `scraper` types. ADR-0005's `selectors!`/no-registry decisions are
  untouched.
- The parity contract is now load-bearing: any future change to `extract.rs` semantics (selector
  default, base handling) must update `stream.rs` and the differential tests in the same change.
- In `Adaptive`, first-DOM-access time is attributed to the handler budget
  (`request_handler_timeout`) rather than the request phase; `EagerDom` preserves today's
  attribution.
