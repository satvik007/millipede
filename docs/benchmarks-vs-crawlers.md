# Millipede vs Spider vs Colly vs Crawlee

**Date:** 2026-07-25 · **Machine:** Apple M2 Pro (12 cores, 32 GiB), macOS
Darwin 24.6.0 · **Concurrency:** 32 · **Trials:** median of 5 valid fresh-process
runs after one warm-up per engine

Versions: millipede workspace `0.1.x` at `6a47106`, spider `2.52.9` (`sync`
only), Colly `2.3.0` on Go `1.26.0`, Crawlee `3.17.0` on Node `24.15.0`, rustc
`1.96.1`. Rust and Go were capped at four scheduler workers; Crawlee's Cheerio
handler/parsing work ran on Node's single JavaScript thread. Every measured
trial passed exact page-count, decoded-byte, checksum, extraction-digest,
dedup, robots, off-host, and server hit-set validation.

Command: `cargo bench-spider orchestrate --iters 5 --concurrency 32`

## Throughput

| scenario | pages | millipede | spider | Colly | Crawlee | fastest crawler |
|---|---:|---:|---:|---:|---:|---|
| `books` (DOM extraction) | 5,100 | **31,464 p/s** | 16,504 p/s | 26,326 p/s | 1,055 p/s | millipede |
| `hn` (DOM extraction) | 1,040 | 7,329 p/s | 2,382 p/s | **8,208 p/s** | 351 p/s | Colly |
| `tree` | 8,191 | 37,062 p/s | **60,100 p/s** | 31,793 p/s | 1,181 p/s | spider² |
| `wide` | 5,001 | 46,375 p/s | **58,790 p/s** | 38,925 p/s | 543 p/s | spider² |
| `mesh` (dedup stress) | 8,192 | 33,283 p/s | **54,654 p/s** | 23,647 p/s | 1,079 p/s | spider² |
| `payload` (256 KiB/page) | 1,023 | 1,060 p/s | **11,636 p/s** | 3,205 p/s | 260 p/s | spider² |
| `compressed` (gzip) | 4,095 | 4,406 p/s | **20,009 p/s** | 5,317 p/s | 340 p/s | spider |
| `latency` (10 ms response delay) | 2,047 | 1,918 p/s | 1,915 p/s | **2,116 p/s** | 684 p/s | server-bound² |
| `redirects`³ | 2,047 | **27,466 p/s** | N/A | 22,066 p/s | 899 p/s | server-bound² |

¹ Deltas under 5% are noise. On `hn`, Colly's 12% lead over millipede is above
that threshold this run (it was a tie in the 2026-07-19 run).

² The marked engine reached at least 70% of the raw-reqwest client ceiling on
that scenario, so the suite's publication gate flags it: the row is a valid
pipeline/behavior check but not a publishable framework speed claim without
redesigning or scaling the scenario. Affected engine/scenario pairs this run:
spider on `tree` (86%), `wide` (76%), `mesh` (70%), `payload` (75%); millipede
(96%) and Colly (77%) on `redirects`; millipede (82%), spider (82%), and Colly
(90%) on `latency`. The orchestrator exits non-zero for this reason — every
trial itself validated cleanly.

³ Spider 2.52.9 rejects redirects to loopback/private addresses through its
SSRF guard, so the offline redirect scenario cannot exercise Spider.

## Peak RSS

| scenario | millipede | spider | Colly | Crawlee |
|---|---:|---:|---:|---:|
| `books` | **17.4 MiB** | 45.2 MiB | 22.6 MiB | 491.7 MiB |
| `hn` | **22.5 MiB** | 54.3 MiB | **22.9 MiB** | 455.5 MiB |
| `tree` | **21.1 MiB** | 62.1 MiB | 62.2 MiB | 530.9 MiB |
| `payload` | **57.4 MiB** | 292.7 MiB | 131.4 MiB | 587.9 MiB |
| `compressed` | **26.4 MiB** | 150.6 MiB | 105.2 MiB | 501.9 MiB |

Millipede and Colly are tied on `hn` RSS (1.8% apart); spider and Colly are
tied on `tree` RSS.

## Interpretation

- Millipede wins the realistic `books` extraction workload by 1.20× over
  Colly, 1.91× over Spider, and 29.8× over Crawlee. On `hn`, Colly leads
  Millipede by 1.12×.
- Spider is the raw-fetch/link-discovery leader. Its streaming link parser is
  especially strong on large payloads and gzip, while Millipede's full DOM is
  costly there. Note that most of Spider's link-discovery wins now sit above
  the server-bound gate, so those rows describe the harness ceiling as much as
  the engine.
- Colly is competitive and memory-efficient after configuring a concurrency-
  sized HTTP connection pool. Its asynchronous built-in visited check races on
  dense frontiers, so the runner uses an atomic admission set to guarantee the
  exact-once contract.
- Crawlee/CheerioCrawler is much slower and uses substantially more memory in
  this synthetic loopback suite. These rows emphasize framework, JavaScript
  parsing, queue, and runtime overhead; they should not be extrapolated to
  latency-heavy internet crawls without a separate live-network study.

The scope is HTTP/1.1 loopback success paths. These results do not characterize
TLS, DNS, retries/errors, anti-bot behavior, JavaScript rendering, or politeness.
Raw samples and the generated detailed report for this run are under
`benchmarks/spider-bench/target/results/1784929992-*` in the machine that ran
the suite.

## Configuration disclosures and diagnostic scenarios

The published millipede rows above were measured at `6a47106` with sessions
disabled (`HttpKind::builder().disable_sessions()`) and the then-only eager DOM
path, matching spider, Colly, and Crawlee, none of which do equivalent session-
pool work in this suite. The current harness now opts headline runs into
`HtmlProcessingMode::Adaptive` (lazy DOM + adaptive streaming link extraction,
ADR-0009) explicitly; the library default remains `EagerDom`. Publish new
Adaptive numbers only from a fresh full run rather than attributing the
historical table to the new mode. The dual-mode conformance gate passed 5/5
trials with identical frontier digests (URL sets, stored request IDs, off-host/
strategy-skip counts) across both modes. Conformance trials always pair
`EagerDom` against `millipede-adaptive`, so the gate never degenerates into
comparing `Adaptive` with itself.

The harness also provides diagnostic (non-headline) tooling used to attribute
the gaps above before optimizing:

- **`compressed-identity`** — the `compressed` corpus served without gzip
  (identical bodies, checksums, and gates). The wall/CPU delta between the
  pair isolates gzip-decompression cost from HTML/DOM cost; run it via
  `cargo bench-spider orchestrate --scenario compressed-identity`.
- **`conformance`** — an adversarial-HTML corpus (misnested/adoption-agency
  anchors, foster-parented table content, template/RAWTEXT/RCDATA/plaintext
  apparent anchors, multiple/invalid `<base>`, entity-encoded hrefs including
  legacy no-semicolon forms, fragments, relative traversals, SVG/MathML/
  `foreignObject`, an XHTML-content-type page, and a non-UTF-8 page). Ground
  truth is a simulated DOM-path crawl; each trial must reproduce the exact
  discovered-URL set, the request-ID derivation (stored IDs validated against
  the canonical derivation), and per-page off-host rejection counts
  (commutative digest) plus the server hit-set/off-host gates. The scenario
  runs the `millipede`/`millipede-adaptive` pair; an `--engines` filter that
  would silently drop half the pair is rejected (explicit single-mode runs
  remain possible via exactly `--engines millipede` or
  `--engines millipede-adaptive`). This is the parity gate that any change to
  millipede's link-extraction path (in particular `Adaptive` vs `EagerDom`)
  must pass identically across 5 trials per mode before defaults change. It
  is a correctness gate, not a throughput row.
- **Phase timing** — setting `SPIDER_BENCH_PHASES=1` adds a per-trial
  `phases` object to millipede samples (handler/accounting/extract/enqueue
  cumulative wall-time sums) and a handler phase-decomposition section to
  the summary: per-phase shares of total handler wall-time, with process CPU
  reported separately. The sums overlap under concurrency and include await
  time, so they are not CPU and are never subtracted from it. Off by
  default; headline runs are uninstrumented.
- **`--engines`** — `cargo bench-spider orchestrate --engines
  millipede,baseline` restricts a run to the named engines (external runners
  are only built when needed); `cargo bench-spider compare before.jsonl
  after.jsonl` reports per-row before/after medians with deltas for
  validating a performance change against a saved baseline run.
