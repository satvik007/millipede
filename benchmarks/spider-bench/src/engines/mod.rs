//! Generic engine drivers. Each takes a `&TrialSpec`, a fixed concurrency
//! `C`, and the root URL, and returns an [`EngineOutcome`] once fully drained.
//!
//! ALL drivers are called AFTER the `go` signal: the timed region includes
//! engine/client construction (review A-2). The tokio runtime is built by the
//! child before `ready`, identically for all engines (review A-3).

use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, Ordering};

use crate::scenario::{Digest, PageWork, TrialSpec, body_checksum};

pub mod baseline;
pub mod millipede;
pub mod spider;

/// Engine selector for the child `run` subcommand.
#[derive(Debug, Clone, Copy, PartialEq, Eq, clap::ValueEnum)]
pub enum Engine {
    /// Headline millipede configuration (today `EagerDom`; the disclosed
    /// `Adaptive` opt-in lands after Track A — see `engines/millipede.rs`).
    Millipede,
    /// Explicit `HtmlProcessingMode::Adaptive` millipede row, used by the
    /// `conformance` mode-parity gate. Fails with a clear error until
    /// Track A merges.
    MillipedeAdaptive,
    Spider,
    Gocolly,
    Crawlee,
    Baseline,
}

impl Engine {
    pub fn as_str(self) -> &'static str {
        match self {
            Engine::Millipede => "millipede",
            Engine::MillipedeAdaptive => "millipede-adaptive",
            Engine::Spider => "spider",
            Engine::Gocolly => "gocolly",
            Engine::Crawlee => "crawlee",
            Engine::Baseline => "baseline",
        }
    }
}

/// Env var enabling phase-level timing in the millipede engine driver
/// (final-plan §4 S4). Set to any non-empty value other than `0`; children
/// inherit the orchestrator's environment, so exporting it before
/// `orchestrate` instruments every millipede trial. Off by default: the
/// per-page `Instant` reads stay out of headline timed regions.
pub const PHASE_TIMING_ENV: &str = "SPIDER_BENCH_PHASES";

/// Whether phase timing is enabled for this process.
pub fn phase_timing_enabled() -> bool {
    std::env::var_os(PHASE_TIMING_ENV).is_some_and(|value| !value.is_empty() && value != "0")
}

/// Cumulative wall-time spent inside instrumented handler sections, summed
/// over all handler invocations (so with 4 workers the sums can exceed the
/// trial wall clock). These are WALL-TIME sums under concurrency, not CPU:
/// sections overlap each other and include await/scheduling time, so they
/// cannot be subtracted from the trial's `cpu_user+cpu_sys`. The report
/// presents each phase as a share of total handler time; process CPU (which
/// additionally covers engine scheduling, HTTP transport, body buffering,
/// and — under `EagerDom` — the pre-handler DOM parse) is shown separately.
//
// TODO(track-a): once `HtmlProcessingMode` lands, add a DOM-materialization
// counter/time (first `ctx.html` touch under `Adaptive`) so lazy-parse counts
// become directly observable instead of folding into `extract_ms`.
#[derive(Debug, Clone, Default, serde::Serialize)]
pub struct PhaseTimings {
    /// Total time inside the request handler body.
    pub handler_ms: f64,
    /// Count/byte-sum/checksum accounting (excludes `extract_ms`).
    pub accounting_ms: f64,
    /// Extraction-row DOM work (conformance frontier records are folded
    /// after enqueue, outside every instrumented section).
    pub extract_ms: f64,
    /// `enqueue.options().send()` — link extraction + admission + queueing.
    pub enqueue_ms: f64,
    /// Handler invocations instrumented (equals pages on a valid trial).
    pub handler_calls: u64,
}

/// What an engine driver observed for one trial (engine-side view; the
/// server-side hit set remains the authoritative count).
#[derive(Debug, Default)]
pub struct EngineOutcome {
    /// Pages the engine processed.
    pub pages: u64,
    /// Sum of decoded body lengths.
    pub bytes_decoded: u64,
    /// Wrapping sum of per-body seahash checksums.
    pub checksum: u64,
    /// Extraction digest (zero for raw rows and the baseline).
    pub digest: Digest,
    /// Engine-side validation failures (non-empty invalidates the trial).
    pub errors: Vec<String>,
    /// Phase-level timing decomposition, present only when
    /// [`PHASE_TIMING_ENV`] opted in (millipede driver only).
    pub phases: Option<PhaseTimings>,
}

/// Thread-safe accumulator shared by handler/drain tasks. Checksum and byte
/// sums use wrapping atomic adds, so accumulation is scheduling-order
/// independent by construction.
#[derive(Debug, Default)]
pub struct Accum {
    pub count: AtomicU64,
    pub bytes: AtomicU64,
    pub checksum: AtomicU64,
    pub digest: Mutex<Digest>,
}

impl Accum {
    /// Performs the shared per-page work on one decoded body.
    ///
    /// `parse` lazily supplies a parsed DOM for extraction rows; plain
    /// accounting rows never invoke it (no re-parse anywhere on raw rows —
    /// review A-4). Conformance rows fold their frontier record via
    /// [`Accum::fold_record`] after enqueue instead.
    pub fn record_body(&self, work: &PageWork, body: &[u8], parse: impl FnOnce(&mut Digest)) {
        self.count.fetch_add(1, Ordering::AcqRel);
        self.bytes.fetch_add(body.len() as u64, Ordering::AcqRel);
        self.checksum
            .fetch_add(body_checksum(body), Ordering::AcqRel);
        if matches!(work, PageWork::Extract(_) | PageWork::FrontierConformance) {
            let mut local = Digest::default();
            parse(&mut local);
            self.digest
                .lock()
                .expect("digest mutex poisoned")
                .merge(&local);
        }
    }

    /// Folds one pre-serialized record directly into the shared digest.
    ///
    /// The conformance driver uses this instead of `record_body`'s closure:
    /// its frontier record is only complete after the enqueue result reports
    /// the page's strategy-skip count.
    pub fn fold_record(&self, record_bytes: &[u8]) {
        self.digest
            .lock()
            .expect("digest mutex poisoned")
            .record(record_bytes);
    }

    /// Reads the accumulator into an outcome.
    ///
    /// Takes `&self` deliberately: millipede's crawler permanently owns its
    /// request-handler closure (`Arc<dyn RequestHandler>`), so the handler's
    /// `Arc<Accum>` clone outlives `run()` and `Arc::into_inner` can never
    /// succeed there. All fields are atomics (plus a mutex-guarded `Copy`
    /// digest), so reading through the `Arc` is exact once the engine reports
    /// that every request has finished.
    pub fn snapshot(&self, errors: Vec<String>) -> EngineOutcome {
        EngineOutcome {
            pages: self.count.load(Ordering::Acquire),
            bytes_decoded: self.bytes.load(Ordering::Acquire),
            checksum: self.checksum.load(Ordering::Acquire),
            digest: *self.digest.lock().expect("digest mutex poisoned"),
            errors,
            phases: None,
        }
    }
}

/// Dispatches to the requested driver.
pub async fn run(
    engine: Engine,
    spec: &TrialSpec,
    concurrency: usize,
    root_url: &str,
) -> anyhow::Result<EngineOutcome> {
    match engine {
        Engine::Millipede => {
            // Headline rows run Adaptive (ADR-0009 opt-in): the dual-mode
            // conformance gate passed 5/5 trials with identical frontier
            // digests, per the final plan's flip criterion. Disclosed in
            // docs/benchmarks-vs-crawlers.md; the library default remains
            // EagerDom. Conformance trials keep this arm on EagerDom so the
            // gate always compares EagerDom against `millipede-adaptive`
            // rather than Adaptive against itself.
            let mode = match spec.work {
                crate::scenario::PageWork::FrontierConformance => {
                    millipede::ProcessingMode::EagerDom
                }
                _ => millipede::ProcessingMode::Adaptive,
            };
            millipede::run(spec, concurrency, root_url, mode).await
        }
        Engine::MillipedeAdaptive => {
            millipede::run(
                spec,
                concurrency,
                root_url,
                millipede::ProcessingMode::Adaptive,
            )
            .await
        }
        Engine::Spider => spider::run(spec, concurrency, root_url).await,
        Engine::Gocolly | Engine::Crawlee => {
            anyhow::bail!(
                "external engine {} must be launched by the orchestrator",
                engine.as_str()
            )
        }
        Engine::Baseline => baseline::run(spec, concurrency, root_url).await,
    }
}
