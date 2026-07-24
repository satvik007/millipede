//! Millipede driver — configuration as PLAN.md §5, with two deliberate
//! deviations found during review:
//!
//! 1. **No `max_requests_per_crawl` cap.** The plan's `expected + 16` slack is
//!    unsound against millipede's admission accounting: an admission slot is
//!    reserved per candidate link BEFORE queue dedup
//!    (`millipede-core/src/enqueue.rs`), and reservations from in-flight
//!    batches are only released after the batch resolves. With C = 32
//!    concurrent handlers each enqueueing ~10+ candidates, transient
//!    reservations far exceed 16, so unique URLs near the end of dense
//!    scenarios (e.g. `mesh`) get `SkipReason::MaxRequestsReached` and are
//!    silently dropped — the trial then always fails the exact-count gate.
//!    The synthetic sites are terminal and `SameHostname`-bounded, so an
//!    unbounded crawl is exactly `expected` pages; the server-side gates
//!    (unique hits == expected, duplicates == 0, unknown/off-host == 0)
//!    still catch any runaway.
//! 2. **Truncation is surfaced as a hard error.** The handler inspects each
//!    `EnqueueResult` and counts `MaxRequestsReached` skips; any non-zero
//!    count invalidates the trial loudly instead of relying solely on the
//!    exact-count gate (defense in depth if a cap is ever reintroduced).

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use millipede::{
    CrawlPolicy, Crawler, EnqueueStrategy, HtmlContext, HtmlKind, HtmlProcessingMode, HttpKind,
    MemoryStorageClient, SkipReason,
};

use crate::engines::{Accum, EngineOutcome, PhaseTimings, phase_timing_enabled};
use crate::scenario::{PageWork, TrialSpec};
use crate::scenarios::conformance::frontier_record;

/// Which `HtmlProcessingMode` the driver requests from millipede.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ProcessingMode {
    /// Today's default: eager full-DOM parse in `HtmlKind::execute`.
    EagerDom,
    /// Lazy DOM + adaptive streaming link extraction (Track A). Requesting
    /// it before Track A merges fails with a clear error rather than
    /// silently measuring `EagerDom` and vacuously passing the parity gate.
    Adaptive,
}

/// Cumulative phase wall-time (ns) recorded by the handler when
/// [`crate::engines::PHASE_TIMING_ENV`] opts in.
#[derive(Default)]
struct PhaseAccum {
    handler_ns: AtomicU64,
    record_ns: AtomicU64,
    extract_ns: AtomicU64,
    enqueue_ns: AtomicU64,
    handler_calls: AtomicU64,
}

impl PhaseAccum {
    fn add(counter: &AtomicU64, since: Instant) {
        let ns = u64::try_from(since.elapsed().as_nanos()).unwrap_or(u64::MAX);
        counter.fetch_add(ns, Ordering::AcqRel);
    }

    /// Reads through `&self`: like `Accum`, the crawler permanently retains
    /// its handler closure (and thus an `Arc<PhaseAccum>` clone), so the
    /// accumulator can never be unwrapped after `run()`.
    fn timings(&self) -> PhaseTimings {
        let ms = |counter: &AtomicU64| counter.load(Ordering::Acquire) as f64 / 1e6;
        let record_ns = self.record_ns.load(Ordering::Acquire);
        let extract_ns = self.extract_ns.load(Ordering::Acquire);
        PhaseTimings {
            handler_ms: ms(&self.handler_ns),
            // record_body wraps the extract closure; report them disjointly.
            accounting_ms: record_ns.saturating_sub(extract_ns) as f64 / 1e6,
            extract_ms: extract_ns as f64 / 1e6,
            enqueue_ms: ms(&self.enqueue_ns),
            handler_calls: self.handler_calls.load(Ordering::Acquire),
        }
    }
}

pub async fn run(
    spec: &TrialSpec,
    concurrency: usize,
    root_url: &str,
    mode: ProcessingMode,
) -> anyhow::Result<EngineOutcome> {
    let expected = spec.expected.pages;
    let work = spec.work;
    let accum = Arc::new(Accum::default());
    let truncated = Arc::new(AtomicU64::new(0));
    // Origin prefix for conformance frontier records (server-relative keys).
    let origin: Arc<str> = url::Url::parse(root_url)?
        .origin()
        .ascii_serialization()
        .into();
    // Phase timing is opt-in so the per-page Instant reads stay out of the
    // headline timed region (final-plan §4 S4).
    let phases = phase_timing_enabled().then(|| Arc::new(PhaseAccum::default()));

    // Engine construction happens here, INSIDE the timed region (review A-2).
    let http = HttpKind::builder()
        .disable_sessions() // spider has no equivalent session-pool work in this baseline
        .coalesce_in_flight(false)
        .header_generator(false)
        .user_agents(["millipede-bench/1.0"])
        .retry_status_codes([])
        .retry_server_errors(false)
        .session_status_codes([])
        .request_timeout(Duration::from_secs(15))
        .max_redirects(7)
        .build()?;
    // Real DOM parse; parsed once, shared with handler.
    let kind = match mode {
        ProcessingMode::EagerDom => HtmlKind::from_http(http),
        // Explicit opt-in to the adaptive lazy-DOM/streaming path (ADR-0009);
        // the headline `Engine::Millipede` arm stays EagerDom until the
        // conformance gate passes across 5 trials (disclosed in
        // docs/benchmarks-vs-crawlers.md).
        ProcessingMode::Adaptive => {
            HtmlKind::from_http(http).with_processing_mode(HtmlProcessingMode::Adaptive)
        }
    };

    let handler_accum = Arc::clone(&accum);
    let handler_truncated = Arc::clone(&truncated);
    let handler_phases = phases.clone();
    let handler_origin = Arc::clone(&origin);
    let crawler = Crawler::builder(kind)
        .min_concurrency(concurrency)
        .max_concurrency(concurrency)
        .desired_concurrency(concurrency) // fixed; no autoscale
        .max_request_retries(0)
        .max_session_rotations(0)
        .same_domain_delay(Duration::ZERO)
        .storage_client(Arc::new(MemoryStorageClient::new()))
        // No max_requests_per_crawl: see module docs — the site is terminal
        // and SameHostname-bounded, and any cap small enough to be a "slack"
        // races millipede's pre-dedup admission reservations.
        .crawl_policy(CrawlPolicy::new().strategy(EnqueueStrategy::SameHostname))
        .request_handler(move |ctx: HtmlContext| {
            let accum = Arc::clone(&handler_accum);
            let truncated = Arc::clone(&handler_truncated);
            let phases = handler_phases.clone();
            let origin = Arc::clone(&handler_origin);
            async move {
                let handler_start = phases.as_deref().map(|_| Instant::now());
                // Raw rows: count + byte-sum + checksum from ctx.response (no
                // extra parse; the DOM was already built by HtmlKind).
                // Extraction rows: the shared selector fn REUSES that DOM.
                // Conformance rows: folded AFTER enqueue below — the frontier
                // record includes the enqueue result's strategy-skip count.
                let record_start = phases.as_deref().map(|_| Instant::now());
                accum.record_body(&work, &ctx.response.body, |digest| {
                    let extract_start = phases.as_deref().map(|_| Instant::now());
                    match work {
                        PageWork::Extract(extract) => {
                            ctx.html.with_html(|html| extract(html, digest));
                        }
                        PageWork::FrontierConformance | PageWork::Accounting => {}
                    }
                    if let (Some(p), Some(t)) = (phases.as_deref(), extract_start) {
                        PhaseAccum::add(&p.extract_ns, t);
                    }
                });
                if let (Some(p), Some(t)) = (phases.as_deref(), record_start) {
                    PhaseAccum::add(&p.record_ns, t);
                }
                let enqueue_start = phases.as_deref().map(|_| Instant::now());
                let result = ctx
                    .enqueue
                    .options()
                    .strategy(EnqueueStrategy::SameHostname)
                    .send()
                    .await?;
                if let (Some(p), Some(t)) = (phases.as_deref(), enqueue_start) {
                    PhaseAccum::add(&p.enqueue_ns, t);
                }
                if matches!(work, PageWork::FrontierConformance) {
                    // Fold this request's server-relative unique key, its
                    // STORED RequestId (validated against the canonical
                    // derivation), and the strategy-skip count from the
                    // enqueue result into the frontier digest, so off-host
                    // filtering and ID-derivation divergence between modes
                    // fail the trial (uninstrumented: runs after `enqueue`).
                    let strategy_skips = result
                        .skipped
                        .iter()
                        .filter(|s| matches!(s.reason, SkipReason::StrategyExcluded))
                        .count() as u64;
                    accum.fold_record(
                        frontier_record(
                            &ctx.request.unique_key,
                            &ctx.request.id,
                            strategy_skips,
                            &origin,
                        )
                        .as_bytes(),
                    );
                }
                // Surface admission-cap truncation as a hard error instead of
                // silently dropping URLs (module docs, deviation 2).
                let dropped = result
                    .skipped
                    .iter()
                    .filter(|s| matches!(s.reason, SkipReason::MaxRequestsReached { .. }))
                    .count() as u64;
                if dropped > 0 {
                    truncated.fetch_add(dropped, Ordering::AcqRel);
                }
                if let (Some(p), Some(t)) = (phases.as_deref(), handler_start) {
                    p.handler_calls.fetch_add(1, Ordering::AcqRel);
                    PhaseAccum::add(&p.handler_ns, t);
                }
                Ok(())
            }
        })
        .build()
        .await?;

    let stats = crawler.run(root_url.to_owned()).await?;

    let mut errors = Vec::new();
    if stats.requests_finished != expected {
        errors.push(format!(
            "millipede requests_finished {} != expected {expected}",
            stats.requests_finished
        ));
    }
    if stats.requests_failed != 0 {
        errors.push(format!(
            "millipede requests_failed {} != 0",
            stats.requests_failed
        ));
    }
    let dropped = truncated.load(Ordering::Acquire);
    if dropped != 0 {
        errors.push(format!(
            "millipede dropped {dropped} candidate URLs via MaxRequestsReached"
        ));
    }
    // Read through the Arc: the crawler retains its handler closure (and thus
    // an Accum clone) after run(), so Arc::into_inner is never possible here.
    // run() returning with all requests finished means accumulation is done.
    let mut outcome = accum.snapshot(errors);
    outcome.phases = phases.as_deref().map(PhaseAccum::timings);
    Ok(outcome)
}
