//! Fixed scenario registry. This file is owned by the scaffold and is NEVER
//! edited after scaffolding; scenario tasks implement only their own
//! `scenarios/<name>.rs` file against the [`crate::scenario::ScenarioSpec`]
//! contract.
//!
//! Constructor contract: `fn build(nonce: &str, depth: Option<u32>) ->
//! anyhow::Result<ScenarioSpec>`. All site paths must embed the run-nonce
//! prefix (e.g. `/<nonce>/p/{i}`) with relative links preserving it; `depth`
//! is the optional CLI override for depth-scalable scenarios (others must
//! reject or ignore it per their spec in PLAN.md §4).

use crate::scenario::ScenarioSpec;

pub mod books;
pub mod compressed;
pub mod conformance;
pub mod hn;
pub mod latency;
pub mod mesh;
pub mod payload;
pub mod redirects;
pub mod tree;
pub mod wide;

/// All headline scenario names, in PLAN.md §4 matrix order. `--scenario all`
/// runs exactly this set.
pub const ALL: &[&str] = &[
    "tree",
    "wide",
    "mesh",
    "latency",
    "payload",
    "redirects",
    "compressed",
    "books",
    "hn",
];

/// On-demand scenarios (run via `--scenario <name>`, never part of `all`):
/// - `compressed-identity`: the `compressed` corpus served identity-encoded —
///   the B2 control isolating gzip CPU from DOM-parse CPU.
/// - `conformance`: the adversarial-HTML `HtmlProcessingMode` parity gate
///   (millipede-only; see [`conformance`] module docs).
pub const EXTRA: &[&str] = &["compressed-identity", "conformance"];

/// Whether `name` is a known scenario (headline or on-demand).
pub fn is_known(name: &str) -> bool {
    ALL.contains(&name) || EXTRA.contains(&name)
}

/// All known scenario names, for error messages.
fn known_names() -> String {
    ALL.iter()
        .chain(EXTRA)
        .copied()
        .collect::<Vec<_>>()
        .join(", ")
}

/// Resolves the per-page work fn for a scenario WITHOUT building the site.
///
/// Child trials use this: they receive ground truth from the orchestrator
/// (see [`crate::scenario::TrialWire`]) and must never pre-render the page
/// bodies, which would contaminate the child's peak-RSS/CPU self-report.
pub fn work(name: &str) -> anyhow::Result<crate::scenario::PageWork> {
    match name {
        "books" => Ok(crate::scenario::PageWork::Extract(books::extract)),
        "hn" => Ok(crate::scenario::PageWork::Extract(hn::extract)),
        "conformance" => Ok(crate::scenario::PageWork::FrontierConformance),
        other if is_known(other) => Ok(crate::scenario::PageWork::Accounting),
        other => anyhow::bail!("unknown scenario `{other}`; known: {}", known_names()),
    }
}

/// Builds a scenario by registry name.
pub fn build(name: &str, nonce: &str, depth: Option<u32>) -> anyhow::Result<ScenarioSpec> {
    match name {
        "tree" => tree::build(nonce, depth),
        "wide" => wide::build(nonce, depth),
        "mesh" => mesh::build(nonce, depth),
        "latency" => latency::build(nonce, depth),
        "payload" => payload::build(nonce, depth),
        "redirects" => redirects::build(nonce, depth),
        "compressed" => compressed::build(nonce, depth),
        "compressed-identity" => compressed::build_identity(nonce, depth),
        "books" => books::build(nonce, depth),
        "hn" => hn::build(nonce, depth),
        "conformance" => conformance::build(nonce, depth),
        other => anyhow::bail!("unknown scenario `{other}`; known: {}", known_names()),
    }
}
