//! Reporting: `samples.jsonl` -> `summary.md`, plus `metadata.json`.
//!
//! Sample lines are the child JSON (measure::Sample) with orchestrator-added
//! fields: `concurrency`, `runtime_workers`, `connections` (server-side).

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::path::Path;
use std::process::Command;

use anyhow::Context as _;
use serde_json::Value;

/// Claims-scope statement (PLAN.md §1). Included verbatim in every summary
/// and in the README.
pub const CLAIMS_SCOPE: &str = "Scope of claims: this suite measures success-path \
HTTP/1.1 (plus one redirect and one compression scenario) crawl throughput and \
peak RSS against a synthetic axum site on loopback, with identical page sets, \
fixed concurrency, zero client-side delays, no retries, and robots disabled on \
all crawler engines. It does NOT characterize TLS, DNS, error/retry paths, anti-bot \
behavior, JS rendering, or politeness compliance. Live-network examples are \
never benchmarked directly; their workload shapes are replicated locally. \
Never publish a ratio without the absolute numbers and raw samples alongside.";

#[derive(Debug, Clone)]
struct Row {
    scenario: String,
    concurrency: u64,
    engine: String,
    pages: u64,
    wall_median_ms: f64,
    wall_iqr_ms: f64,
    wall_min_ms: u64,
    wall_max_ms: u64,
    pages_per_sec_median: f64,
    mib_per_sec_median: f64,
    /// Median server-reported bytes-on-wire (compressed size when gzip).
    wire_mib_median: f64,
    /// Median count of requests whose Accept-Encoding permitted gzip.
    ae_gzip_median: f64,
    /// Median count of requests negotiated as identity.
    ae_identity_median: f64,
    rss_median_bytes: f64,
    cpu_median_ms: f64,
    conns_median: f64,
    valid: usize,
    total: usize,
}

/// Result of summarizing a samples file.
pub struct Summary {
    /// The rendered `summary.md` content.
    pub markdown: String,
    /// Human-readable descriptions of rows flagged server-bound (fastest
    /// crawler >= 70% of the baseline ceiling). PLAN.md §5 forbids publishing
    /// these without scaling the scenario up; the orchestrator turns each
    /// entry into a suite failure.
    pub server_bound: Vec<String>,
}

fn median(sorted: &[f64]) -> f64 {
    if sorted.is_empty() {
        return 0.0;
    }
    let n = sorted.len();
    if n % 2 == 1 {
        sorted[n / 2]
    } else {
        (sorted[n / 2 - 1] + sorted[n / 2]) / 2.0
    }
}

fn quartile_span(sorted: &[f64]) -> f64 {
    if sorted.len() < 2 {
        return 0.0;
    }
    let q = |p: f64| -> f64 {
        let idx = p * (sorted.len() - 1) as f64;
        let lo = idx.floor() as usize;
        let hi = idx.ceil() as usize;
        sorted[lo] + (sorted[hi] - sorted[lo]) * (idx - lo as f64)
    };
    q(0.75) - q(0.25)
}

/// Fixed engine display order for grouped tables.
fn engine_order(engine: &str) -> u8 {
    match engine {
        "millipede" => 0,
        "millipede-adaptive" => 1,
        "spider" => 2,
        "gocolly" => 3,
        "crawlee" => 4,
        "baseline" => 5,
        _ => 6,
    }
}

fn f(value: &Value, key: &str) -> f64 {
    value.get(key).and_then(Value::as_f64).unwrap_or(0.0)
}

fn u(value: &Value, key: &str) -> u64 {
    value.get(key).and_then(Value::as_u64).unwrap_or(0)
}

/// Reads a numeric field from the nested server-side snapshot object.
fn server_f(value: &Value, key: &str) -> f64 {
    value
        .get("server")
        .and_then(|s| s.get(key))
        .and_then(Value::as_f64)
        .unwrap_or(0.0)
}

/// Generates `summary.md` content (plus the server-bound row list) from raw
/// sample lines.
pub fn summarize(samples_path: &Path) -> anyhow::Result<Summary> {
    let raw = std::fs::read_to_string(samples_path)
        .with_context(|| format!("reading {}", samples_path.display()))?;
    let samples: Vec<Value> = raw
        .lines()
        .filter(|l| !l.trim().is_empty())
        .map(|l| serde_json::from_str(l).with_context(|| format!("parsing sample line: {l}")))
        .collect::<anyhow::Result<_>>()?;
    anyhow::ensure!(
        !samples.is_empty(),
        "no samples in {}",
        samples_path.display()
    );

    // Group by (scenario, C, engine); engine order fixed for readability.
    let mut groups: BTreeMap<(String, u64, u8, String), Vec<&Value>> = BTreeMap::new();
    for sample in &samples {
        let scenario = sample["scenario"].as_str().unwrap_or("?").to_owned();
        let engine = sample["engine"].as_str().unwrap_or("?").to_owned();
        let c = u(sample, "concurrency");
        let order = engine_order(&engine);
        groups
            .entry((scenario, c, order, engine))
            .or_default()
            .push(sample);
    }

    let mut rows = Vec::new();
    for ((scenario, concurrency, _, engine), group) in &groups {
        let valid: Vec<&&Value> = group
            .iter()
            .filter(|s| s["valid"].as_bool().unwrap_or(false))
            .collect();
        let sorted = |key: &str| -> Vec<f64> {
            let mut v: Vec<f64> = valid.iter().map(|s| f(s, key)).collect();
            v.sort_by(f64::total_cmp);
            v
        };
        let sorted_server = |key: &str| -> Vec<f64> {
            let mut v: Vec<f64> = valid.iter().map(|s| server_f(s, key)).collect();
            v.sort_by(f64::total_cmp);
            v
        };
        let walls = sorted("wall_ms");
        let wall_median_ms = median(&walls);
        let bytes = valid.first().map(|s| u(s, "bytes_decoded")).unwrap_or(0);
        let mib_per_sec_median = if wall_median_ms > 0.0 {
            (bytes as f64 / (1024.0 * 1024.0)) / (wall_median_ms / 1000.0)
        } else {
            0.0
        };
        rows.push(Row {
            scenario: scenario.clone(),
            concurrency: *concurrency,
            engine: engine.clone(),
            pages: group.first().map(|s| u(s, "pages")).unwrap_or(0),
            wall_median_ms,
            wall_iqr_ms: quartile_span(&walls),
            wall_min_ms: walls.first().copied().unwrap_or(0.0) as u64,
            wall_max_ms: walls.last().copied().unwrap_or(0.0) as u64,
            pages_per_sec_median: median(&sorted("pages_per_sec")),
            mib_per_sec_median,
            wire_mib_median: median(&sorted("bytes_on_wire")) / (1024.0 * 1024.0),
            ae_gzip_median: median(&sorted_server("accept_encoding_gzip")),
            ae_identity_median: median(&sorted_server("accept_encoding_identity")),
            rss_median_bytes: median(&sorted("max_rss_bytes")),
            cpu_median_ms: {
                let mut v: Vec<f64> = valid
                    .iter()
                    .map(|s| f(s, "cpu_user_ms") + f(s, "cpu_sys_ms"))
                    .collect();
                v.sort_by(f64::total_cmp);
                median(&v)
            },
            conns_median: median(&sorted("connections")),
            valid: valid.len(),
            total: group.len(),
        });
    }

    let mut out = String::new();
    let mut server_bound_rows = Vec::new();
    writeln!(out, "# Cross-language crawler benchmark summary\n")?;
    writeln!(out, "{CLAIMS_SCOPE}\n")?;
    writeln!(
        out,
        "| scenario | C | engine | pages | median wall | IQR | pages/s | MiB/s | wire MiB | enc gz/id | vs millipede | peak RSS | CPU (u+s) | conns | validation |"
    )?;
    writeln!(
        out,
        "|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|"
    )?;
    for row in &rows {
        let millipede_pps = rows
            .iter()
            .find(|r| {
                r.scenario == row.scenario
                    && r.concurrency == row.concurrency
                    && r.engine == "millipede"
            })
            .map(|r| r.pages_per_sec_median)
            .unwrap_or(0.0);
        let vs_millipede =
            if row.engine != "baseline" && millipede_pps > 0.0 && row.pages_per_sec_median > 0.0 {
                format!("{:.2}x", row.pages_per_sec_median / millipede_pps)
            } else {
                "-".to_owned()
            };
        // Server-bound flag: fastest crawler >= 70% of baseline throughput.
        let baseline_pps = rows
            .iter()
            .find(|r| {
                r.scenario == row.scenario
                    && r.concurrency == row.concurrency
                    && r.engine == "baseline"
            })
            .map(|r| r.pages_per_sec_median)
            .unwrap_or(0.0);
        let server_bound = row.engine != "baseline"
            && baseline_pps > 0.0
            && row.pages_per_sec_median >= 0.7 * baseline_pps;
        if server_bound {
            server_bound_rows.push(format!(
                "{} (C={}) engine {} at {:.0}% of the baseline ceiling",
                row.scenario,
                row.concurrency,
                row.engine,
                100.0 * row.pages_per_sec_median / baseline_pps
            ));
        }
        let validation = if row.valid == row.total && row.valid > 0 {
            format!(
                "ok ({}/{}){}",
                row.valid,
                row.total,
                if server_bound {
                    " ⚠ SERVER-BOUND (≥70% of baseline) — scale up before publication"
                } else {
                    ""
                }
            )
        } else {
            format!("INVALID ({}/{})", row.valid, row.total)
        };
        writeln!(
            out,
            "| {} | {} | {} | {} | {:.0} ms | {:.0} ms | {:.1} | {:.1} | {:.1} | {:.0}/{:.0} | {} | {:.1} MiB | {:.0} ms | {:.0} | {} |",
            row.scenario,
            row.concurrency,
            row.engine,
            row.pages,
            row.wall_median_ms,
            row.wall_iqr_ms,
            row.pages_per_sec_median,
            row.mib_per_sec_median,
            row.wire_mib_median,
            row.ae_gzip_median,
            row.ae_identity_median,
            vs_millipede,
            row.rss_median_bytes / (1024.0 * 1024.0),
            row.cpu_median_ms,
            row.conns_median,
            validation,
        )?;
    }
    writeln!(out)?;
    write_phase_decomposition(&mut out, &groups)?;
    // Compression-negotiation transparency (PLAN.md §4 row 7, §8 gate 7): if
    // the engines negotiated different encodings on a gzip scenario, the wall
    // clocks cover materially different transport workloads — say so.
    for scenario in rows
        .iter()
        .map(|r| r.scenario.as_str())
        .collect::<std::collections::BTreeSet<_>>()
    {
        let in_scenario: Vec<&Row> = rows.iter().filter(|r| r.scenario == scenario).collect();
        let gzip_used = in_scenario.iter().any(|r| r.ae_gzip_median > 0.0);
        let identity_used = in_scenario.iter().any(|r| r.ae_identity_median > 0.0);
        if gzip_used && identity_used {
            writeln!(
                out,
                "NOTE {scenario}: engines negotiated DIFFERENT encodings (see `enc gz/id` and \
`wire MiB`); throughput numbers cover different transport workloads and are \
annotated, not directly comparable (PLAN.md §8 gate 7)."
            )?;
        }
    }
    // Gate rows are not perf rows: keep readers from quoting them as such.
    if rows.iter().any(|r| r.scenario == "conformance") {
        writeln!(
            out,
            "NOTE conformance: mode-parity/correctness gate over an adversarial-HTML \
corpus (millipede only; cross-language engines discover different link sets there \
by design). Digest validation covers the discovered URL set, stored + derived \
request IDs, and per-page off-host/strategy rejection counts; the server gates \
cover hit-sets and off-host fetches. Not a throughput row."
        )?;
    }
    // Spider-N/A scenarios: rows that exist without a spider entry.
    for scenario in rows
        .iter()
        .map(|r| r.scenario.as_str())
        .collect::<std::collections::BTreeSet<_>>()
    {
        if !rows
            .iter()
            .any(|r| r.scenario == scenario && r.engine == "spider")
            && let Some(reason) = crate::engines::spider::unsupported_reason(scenario)
        {
            writeln!(out, "NOTE {scenario}: spider N/A — {reason}.")?;
        }
    }
    writeln!(
        out,
        "\nWall min/max per row: {}.",
        rows.iter()
            .map(|r| format!(
                "{}/{}/{}: {}–{} ms",
                r.scenario, r.concurrency, r.engine, r.wall_min_ms, r.wall_max_ms
            ))
            .collect::<Vec<_>>()
            .join("; ")
    )?;
    writeln!(
        out,
        "\nDeltas under 5% are noise. Never compare RSS across OSes. Extraction \
rows (books, hn): spider re-parses bytes with scraper in its subscriber; \
millipede reuses its one parse. This mirrors spider's native extraction path — \
spider_utils::css_query_select_map_streamed (2.52.9) is built on spider_scraper, \
an html5ever full-DOM parser like scraper — because spider's internal lol_html \
pass extracts links only and exposes no DOM, so every spider extraction user \
pays this second parse. The CPU column makes that extra work visible \
(PLAN.md §7). Spider RSS note: \
spider's subscription channel (sized drop-free at pages + 64) retains every \
page until the crawl ends, because `subscribe` keeps an internal receiver that \
never reads; its peak RSS therefore includes up to the full corpus — an \
architectural cost of its subscription model, disclosed per PLAN.md §7."
    )?;
    Ok(Summary {
        markdown: out,
        server_bound: server_bound_rows,
    })
}

/// Writes the handler phase decomposition (final-plan §4 S4) for rows whose
/// samples carry the opt-in `phases` object (see `engines::PHASE_TIMING_ENV`).
///
/// Phase columns are CUMULATIVE WALL-TIME inside instrumented handler
/// sections, summed over all handler invocations. Under concurrency these
/// sums overlap each other, include await/scheduling time, and can exceed
/// both the trial wall clock and the process CPU time — so no arithmetic
/// against the trial's `cpu_user+cpu_sys` is sound. What IS sound: each
/// phase's share of total handler time (all columns share the same
/// instrumentation), reported here alongside — not subtracted from — the
/// separate process-CPU number.
fn write_phase_decomposition(
    out: &mut String,
    groups: &BTreeMap<(String, u64, u8, String), Vec<&Value>>,
) -> anyhow::Result<()> {
    let mut lines = Vec::new();
    for ((scenario, concurrency, _, engine), group) in groups {
        let instrumented: Vec<&&Value> = group
            .iter()
            .filter(|s| s["valid"].as_bool().unwrap_or(false) && s.get("phases").is_some())
            .collect();
        if instrumented.is_empty() {
            continue;
        }
        let phase_median = |key: &str| -> f64 {
            let mut v: Vec<f64> = instrumented
                .iter()
                .filter_map(|s| s.get("phases").and_then(|p| p.get(key)))
                .filter_map(Value::as_f64)
                .collect();
            v.sort_by(f64::total_cmp);
            median(&v)
        };
        let handler = phase_median("handler_ms");
        let accounting = phase_median("accounting_ms");
        let extract = phase_median("extract_ms");
        let enqueue = phase_median("enqueue_ms");
        // Handler time outside the instrumented subsections (all four columns
        // are wall-time under the same instrumentation, so this difference —
        // unlike anything involving process CPU — is meaningful).
        let other = (handler - accounting - extract - enqueue).max(0.0);
        let share = |phase: f64| -> String {
            if handler > 0.0 {
                format!("{phase:.0} ({:.0}%)", 100.0 * phase / handler)
            } else {
                format!("{phase:.0}")
            }
        };
        lines.push(format!(
            "| {scenario} | {concurrency} | {engine} | {handler:.0} | {} | {} | {} | {} | {:.0} | {} |",
            share(accounting),
            share(extract),
            share(enqueue),
            share(other),
            {
                let mut v: Vec<f64> = instrumented
                    .iter()
                    .map(|s| f(s, "cpu_user_ms") + f(s, "cpu_sys_ms"))
                    .collect();
                v.sort_by(f64::total_cmp);
                median(&v)
            },
            instrumented.len(),
        ));
    }
    if lines.is_empty() {
        return Ok(());
    }
    writeln!(
        out,
        "## Handler phase decomposition (opt-in instrumentation)\n"
    )?;
    writeln!(
        out,
        "Phase columns are cumulative handler-section WALL-TIME medians (ms; \
summed over all handler invocations, so they can exceed trial wall time under \
concurrency and include await/scheduling time), with each subsection's share \
of total handler time in parentheses. They are not CPU measurements and \
cannot be subtracted from `process cpu`; the process-CPU column (user+sys, \
whole trial: handler work plus engine scheduling, HTTP transport, body \
buffering, and — under EagerDom — the pre-handler DOM parse) is shown \
separately for context."
    )?;
    // `Adaptive` does not currently expose lazy-DOM materialization counts;
    // first-touch parse time therefore folds into the surrounding handler
    // phase (typically `extract`).
    writeln!(out)?;
    writeln!(
        out,
        "| scenario | C | engine | handler wall | accounting | extract | enqueue | other handler | process cpu (u+s) | trials |"
    )?;
    writeln!(out, "|---|---|---|---|---|---|---|---|---|---|")?;
    for line in lines {
        writeln!(out, "{line}")?;
    }
    writeln!(out)?;
    Ok(())
}

/// One side of a before/after comparison: per-(scenario, engine) medians.
#[derive(Debug, Clone, Copy)]
struct CompareStats {
    pages_per_sec: f64,
    wall_ms: f64,
    rss_bytes: f64,
    cpu_ms: f64,
    valid: usize,
    total: usize,
}

fn compare_stats(
    samples_path: &Path,
) -> anyhow::Result<BTreeMap<(String, u64, u8, String), CompareStats>> {
    let raw = std::fs::read_to_string(samples_path)
        .with_context(|| format!("reading {}", samples_path.display()))?;
    let samples: Vec<Value> = raw
        .lines()
        .filter(|l| !l.trim().is_empty())
        .map(|l| serde_json::from_str(l).with_context(|| format!("parsing sample line: {l}")))
        .collect::<anyhow::Result<_>>()?;
    anyhow::ensure!(
        !samples.is_empty(),
        "no samples in {}",
        samples_path.display()
    );
    let mut groups: BTreeMap<(String, u64, u8, String), Vec<&Value>> = BTreeMap::new();
    for sample in &samples {
        let scenario = sample["scenario"].as_str().unwrap_or("?").to_owned();
        let engine = sample["engine"].as_str().unwrap_or("?").to_owned();
        let c = u(sample, "concurrency");
        groups
            .entry((scenario, c, engine_order(&engine), engine))
            .or_default()
            .push(sample);
    }
    Ok(groups
        .into_iter()
        .map(|(key, group)| {
            let valid: Vec<&&Value> = group
                .iter()
                .filter(|s| s["valid"].as_bool().unwrap_or(false))
                .collect();
            let med = |key: &str| -> f64 {
                let mut v: Vec<f64> = valid.iter().map(|s| f(s, key)).collect();
                v.sort_by(f64::total_cmp);
                median(&v)
            };
            let mut cpu: Vec<f64> = valid
                .iter()
                .map(|s| f(s, "cpu_user_ms") + f(s, "cpu_sys_ms"))
                .collect();
            cpu.sort_by(f64::total_cmp);
            let stats = CompareStats {
                pages_per_sec: med("pages_per_sec"),
                wall_ms: med("wall_ms"),
                rss_bytes: med("max_rss_bytes"),
                cpu_ms: median(&cpu),
                valid: valid.len(),
                total: group.len(),
            };
            (key, stats)
        })
        .collect())
}

/// Before/after median comparison over two `samples.jsonl` files (final-plan
/// §4 S4): one markdown row per (scenario, engine) present in either run,
/// with signed deltas. Deltas under 5% are noise (same threshold as the
/// summary); rows missing on one side are reported as such rather than
/// silently dropped. Compares raw samples (the source of every summary.md)
/// so the result is robust to summary formatting changes.
pub fn compare(before_path: &Path, after_path: &Path) -> anyhow::Result<String> {
    let before = compare_stats(before_path)?;
    let after = compare_stats(after_path)?;
    let mut out = String::new();
    writeln!(out, "# Before/after comparison (medians of valid trials)\n")?;
    writeln!(out, "- before: `{}`", before_path.display())?;
    writeln!(out, "- after:  `{}`\n", after_path.display())?;
    writeln!(
        out,
        "| scenario | C | engine | pages/s before | pages/s after | Δ pages/s | wall Δ | peak RSS Δ | CPU Δ | valid (b/a) |"
    )?;
    writeln!(out, "|---|---|---|---|---|---|---|---|---|---|")?;
    let delta = |before: f64, after: f64| -> String {
        if before <= 0.0 {
            return "-".to_owned();
        }
        format!("{:+.1}%", 100.0 * (after - before) / before)
    };
    let keys: std::collections::BTreeSet<_> = before.keys().chain(after.keys()).cloned().collect();
    for key in keys {
        let (scenario, c, _, engine) = &key;
        match (before.get(&key), after.get(&key)) {
            (Some(b), Some(a)) => writeln!(
                out,
                "| {scenario} | {c} | {engine} | {:.1} | {:.1} | {} | {} | {} | {} | {}/{} vs {}/{} |",
                b.pages_per_sec,
                a.pages_per_sec,
                delta(b.pages_per_sec, a.pages_per_sec),
                delta(b.wall_ms, a.wall_ms),
                delta(b.rss_bytes, a.rss_bytes),
                delta(b.cpu_ms, a.cpu_ms),
                b.valid,
                b.total,
                a.valid,
                a.total,
            )?,
            (Some(b), None) => writeln!(
                out,
                "| {scenario} | {c} | {engine} | {:.1} | - | missing in after | - | - | - | {}/{} vs - |",
                b.pages_per_sec, b.valid, b.total,
            )?,
            (None, Some(a)) => writeln!(
                out,
                "| {scenario} | {c} | {engine} | - | {:.1} | missing in before | - | - | - | - vs {}/{} |",
                a.pages_per_sec, a.valid, a.total,
            )?,
            (None, None) => unreachable!("key came from one of the maps"),
        }
    }
    writeln!(
        out,
        "\nDeltas under 5% are noise. Wall/RSS/CPU deltas are relative (negative \
is an improvement); pages/s delta positive is an improvement. Only compare runs \
from the same machine, OS, and configuration."
    )?;
    Ok(out)
}

fn cmd_out(program: &str, args: &[&str]) -> String {
    Command::new(program)
        .args(args)
        .output()
        .ok()
        .filter(|o| o.status.success())
        .map(|o| String::from_utf8_lossy(&o.stdout).trim().to_owned())
        .unwrap_or_else(|| "unknown".to_owned())
}

/// Run parameters the orchestrator must record for reproducibility.
pub struct RunMeta {
    pub concurrency: usize,
    pub runtime_workers: usize,
    /// Measured trials per engine actually executed (1 in quick mode).
    pub iters: usize,
    pub quick: bool,
    pub depth: Option<u32>,
    pub scenarios: Vec<String>,
    /// The exact command line that produced this run.
    pub command: String,
}

/// Writes `metadata.json` describing the run environment (PLAN.md §8).
///
/// Provenance: `git_commit` alone is not enough — the working tree may be
/// dirty, in which case the commit cannot reproduce the results. Record a
/// dirty flag and a digest of `git diff HEAD` (tracked changes) so published
/// numbers are either tied to a clean commit or visibly tied to uncommitted
/// state, plus the exact command/iterations/depth/scenario list.
pub fn write_metadata(path: &Path, run: &RunMeta) -> anyhow::Result<()> {
    let (cpu_model, ram_bytes) = if cfg!(target_os = "macos") {
        (
            cmd_out("sysctl", &["-n", "machdep.cpu.brand_string"]),
            cmd_out("sysctl", &["-n", "hw.memsize"]),
        )
    } else {
        (
            cmd_out(
                "sh",
                &["-c", "grep -m1 'model name' /proc/cpuinfo | cut -d: -f2"],
            ),
            cmd_out(
                "sh",
                &[
                    "-c",
                    "grep -m1 MemTotal /proc/meminfo | awk '{print $2*1024}'",
                ],
            ),
        )
    };
    let git_status = cmd_out("git", &["status", "--porcelain"]);
    let git_dirty = git_status != "unknown" && !git_status.is_empty();
    let git_diff_digest = if git_dirty {
        let diff = cmd_out("git", &["diff", "HEAD"]);
        format!("{:016x}", seahash::hash(diff.as_bytes()))
    } else {
        String::new()
    };
    let metadata = serde_json::json!({
        "os": std::env::consts::OS,
        "arch": std::env::consts::ARCH,
        "kernel": cmd_out("uname", &["-sr"]),
        "cpu_model": cpu_model.trim(),
        "ram_bytes": ram_bytes,
        "rustc": cmd_out("rustc", &["-V"]),
        "go": cmd_out("go", &["version"]),
        "node": cmd_out("node", &["--version"]),
        "git_commit": cmd_out("git", &["rev-parse", "HEAD"]),
        "git_dirty": git_dirty,
        "git_diff_digest": git_diff_digest,
        "spider_version": "2.52.9",
        "gocolly_version": "2.3.0",
        "crawlee_version": "3.17.0",
        "spider_features": if cfg!(feature = "spider-upstream-defaults") {
            "sync + upstream defaults (sensitivity build)"
        } else {
            "sync only (headline)"
        },
        "rust_tokio_workers": run.runtime_workers,
        "go_gomaxprocs": run.runtime_workers,
        "crawlee_js_threads": 1,
        "concurrency": run.concurrency,
        "iters": run.iters,
        "quick": run.quick,
        "depth": run.depth,
        "scenarios": run.scenarios,
        "command": run.command,
        "profile": if cfg!(debug_assertions) { "debug (NOT publishable)" } else { "release" },
        "publishable": !run.quick && !git_dirty && !cfg!(debug_assertions),
    });
    std::fs::write(path, serde_json::to_string_pretty(&metadata)?)?;
    Ok(())
}
