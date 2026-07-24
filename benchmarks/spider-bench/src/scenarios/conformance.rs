//! `conformance` scenario — adversarial-HTML parity gate for
//! `HtmlProcessingMode` (final-plan §4 S4; the Phase-2 default-flip gate).
//!
//! Unlike the throughput scenarios (plain ASCII links, incapable of catching
//! parser-boundary divergence), this corpus concentrates the constructs where
//! a streaming link extractor could diverge from the html5ever DOM path:
//!
//! - misnested/adoption-agency anchors and unclosed formatting elements
//! - foster-parented table content (anchors hoisted out of `<table>`)
//! - `<template>` and `<noscript>` apparent anchors
//! - RAWTEXT/RCDATA apparent anchors: `iframe`, `xmp`, `style`, `script`,
//!   `title`-in-body, `textarea`, and `<plaintext>`
//! - multiple, duplicate, and invalid `<base>` elements
//! - entity-encoded hrefs: `&amp;` in queries, numeric references in paths,
//!   an entity-encoded colon that only becomes an invalid URL after
//!   decoding, and a legacy no-semicolon form that must NOT be decoded
//! - fragment-only and fragment-carrying links (unique-key defragmentation)
//! - relative traversals (`../`, `./`, `mid/../`) and a protocol-relative
//!   off-host link
//! - SVG / MathML / `foreignObject` anchors (foreign content)
//! - an XHTML-content-type page (path ends `.xhtml`; the bench server serves
//!   it as `application/xhtml+xml` — statically DOM-routed under `Adaptive`)
//! - a non-UTF-8 (Latin-1) page whose links must survive lossy decoding
//!
//! **Ground truth is simulated, not hand-maintained.** The constructor
//! replays millipede's DOM path over the corpus with the same `scraper`
//! version: `HtmlLinkExtractor` semantics (first `base[href]` wins, invalid
//! first base falls back to the document URL, later bases are ignored),
//! `resolve_raw_url`'s RFC 3986 colon rule, `EnqueueStrategy::SameHostname`
//! admission, and `Request::compute_unique_key` dedup. Whatever html5ever
//! produces for an ambiguous construct is thereby *pinned*: sink pages are
//! materialized for exactly the reachable URL set, and the expected frontier
//! digest (unique keys + derived `RequestId`s + per-page strategy-skip
//! counts) is computed from it. A
//! divergent mode either produces a different digest (engine-side gate) or
//! hits an unknown/duplicate/off-host path (server-side gate) — both fail
//! the trial loudly.
//!
//! Unique keys embed the server's ephemeral port, which is unknown at
//! render time, so the digest records the SERVER-RELATIVE form: the unique
//! key with the origin (`http://127.0.0.1:PORT`) stripped, plus
//! `RequestId::from_unique_key` over that relative key. `RequestId` is a
//! pure function of the unique key, so relative-key identity is exactly
//! request-ID identity; the record additionally validates the STORED
//! request ID against that derivation and folds the per-page count of
//! strategy-rejected candidates (see [`frontier_record`]), so ID-derivation
//! and off-host-filtering divergence fail the digest too. Absolute same-host
//! links cannot appear in the corpus for the same pre-rendering reason
//! (documented limitation shared with
//! [`crate::scenarios::tree::off_host_href`]).
//!
//! The corpus is fixed: `--depth` is rejected. Each reachable URL maps 1:1
//! onto a distinct server path (asserted), so the server's exact-hit-set and
//! zero-duplicate gates double as URL-set validation.

use std::collections::{BTreeMap, VecDeque};

use anyhow::Context as _;
use bytes::Bytes;
use millipede::{Method, Request, RequestId};
use scraper::Selector;
use url::Url;

use crate::scenario::{PageWork, ScenarioSpec, SiteSpec, expected_from_site};

/// One frontier digest record: the server-relative unique key, the
/// `RequestId` derived from it, a stored-ID validity marker, and the page's
/// strategy-skip count. Both the orchestrator's simulation and the millipede
/// engine driver call this, so the comparison is symmetric.
///
/// `origin` is the ASCII origin serialization (`http://127.0.0.1:PORT`, no
/// trailing slash). A key that does not start with the origin is recorded
/// verbatim, which can never match a simulated record — divergence surfaces
/// as a digest mismatch instead of being silently dropped.
///
/// `stored_id` is the ID the engine actually stored for the request (the
/// simulation passes the canonical derivation). The full unique key embeds
/// the ephemeral port, so the stored ID itself cannot be compared across
/// sides; instead the record folds `ok` when it equals
/// `RequestId::from_unique_key` over the full key and the divergent ID
/// verbatim otherwise — an ID-derivation divergence between modes therefore
/// fails the digest, not just a URL-set divergence.
///
/// `strategy_skips` is the number of this page's candidates the enqueue
/// strategy rejected (off-host hosts and non-http schemes). Those candidates
/// never reach the frontier or the server, so without this count a mode that
/// wrongly extracts or wrongly drops off-host candidates would still pass.
pub fn frontier_record(
    unique_key: &str,
    stored_id: &RequestId,
    strategy_skips: u64,
    origin: &str,
) -> String {
    let relative = unique_key.strip_prefix(origin).unwrap_or(unique_key);
    let id_part = if *stored_id == RequestId::from_unique_key(unique_key) {
        "ok"
    } else {
        stored_id.as_str()
    };
    format!(
        "{relative}|{}|{id_part}|strategy_skips={strategy_skips}",
        RequestId::from_unique_key(relative)
    )
}

/// Placeholder simulation origin. The relative frontier records are
/// port-independent (all corpus links are relative or off-host), so any
/// loopback origin yields the same digest as the runtime server.
const SIM_ORIGIN: &str = "http://127.0.0.1:9";

/// Builds the `conformance` scenario for the given run-nonce.
pub fn build(nonce: &str, depth: Option<u32>) -> anyhow::Result<ScenarioSpec> {
    anyhow::ensure!(
        depth.is_none(),
        "conformance has a fixed adversarial corpus; --depth is not supported"
    );
    let root_path = format!("/{nonce}/c/0");
    let pages = corpus(nonce);
    let sim = simulate(pages, &root_path)?;

    let site = SiteSpec {
        pages: sim.pages,
        latency: None,
        redirects: BTreeMap::new(),
        gzip: false,
    };
    let expected = expected_from_site(&site, Some(sim.frontier_len), Some(sim.digest_value));
    Ok(ScenarioSpec {
        name: "conformance",
        root_path,
        site,
        expected,
        work: PageWork::FrontierConformance,
    })
}

/// Renders the hand-written construct pages (root + one page per construct
/// family). Sink pages are NOT rendered here — [`simulate`] materializes one
/// for every reachable non-construct path, so the page set always matches
/// whatever the pinned DOM behavior actually discovers.
fn corpus(nonce: &str) -> BTreeMap<String, Bytes> {
    let mut pages = BTreeMap::new();
    let mut page = |path: String, body: String| {
        pages.insert(path, Bytes::from(body));
    };

    // Root: links every construct page; standard duplicate-root + off-host
    // trap links (relative links resolve against `/<nonce>/c/`).
    page(
        format!("/{nonce}/c/0"),
        format!(
            "<!doctype html><html><head><title>conformance root</title></head><body>\n\
<h1>adversarial-HTML conformance corpus</h1>\n<ul>\n\
<li><a href=\"k/adoption\">adoption agency</a></li>\n\
<li><a href=\"k/tables\">foster parenting</a></li>\n\
<li><a href=\"k/template\">template</a></li>\n\
<li><a href=\"k/rawtext\">RAWTEXT/RCDATA</a></li>\n\
<li><a href=\"k/plaintext\">plaintext</a></li>\n\
<li><a href=\"k/bases\">multiple base</a></li>\n\
<li><a href=\"k/badbase\">invalid base</a></li>\n\
<li><a href=\"k/entities\">entity-encoded hrefs</a></li>\n\
<li><a href=\"k/fragments\">fragments</a></li>\n\
<li><a href=\"k/traversal\">relative traversal</a></li>\n\
<li><a href=\"k/foreign\">SVG/MathML</a></li>\n\
<li><a href=\"k/nonutf8\">non-UTF-8</a></li>\n\
<li><a href=\"k/page.xhtml\">XHTML content type</a></li>\n\
<li><a href=\"/{nonce}/c/0\">root (duplicate)</a></li>\n\
<li><a href=\"http://localhost/{nonce}/c/0\">off-host trap</a></li>\n\
</ul>\n</body></html>\n"
        ),
    );

    // Misnested formatting: the adoption agency algorithm restructures (and
    // may clone) active formatting elements around these anchors.
    page(
        format!("/{nonce}/c/k/adoption"),
        "<!doctype html><html><body>\
<p><b>bold <a href=\"s/aa1\">one</a><i>italic</b><a href=\"s/aa2\">two</a></i></p>\
<div><em><a href=\"s/aa3\">three</em> tail crossing the anchor</a></div>\
<b>unclosed formatting <a href=\"s/aa4\">four\
</body></html>"
            .to_owned(),
    );

    // Foster parenting: text/anchors between table tokens are hoisted out of
    // the table; the anchors remain real links at a surprising tree position.
    page(
        format!("/{nonce}/c/k/tables"),
        "<!doctype html><html><body>\
<table><a href=\"s/fp1\">fostered before rows</a>\
<tr><a href=\"s/fp2\">fostered from row</a><td><a href=\"s/fp3\">in cell</a></td></tr>\
</table></body></html>"
            .to_owned(),
    );

    // Template contents: whatever the DOM path does (template contents live
    // in a separate fragment) is pinned by the simulation.
    page(
        format!("/{nonce}/c/k/template"),
        "<!doctype html><html><body>\
<template><a href=\"s/tp1\">inside template</a></template>\
<a href=\"s/tp2\">after template</a>\
</body></html>"
            .to_owned(),
    );

    // RAWTEXT/RCDATA elements: apparent anchors inside must never become
    // links. html5ever's tree builder defaults to scripting ENABLED, so
    // `<noscript>` is RAWTEXT too; the simulation pins whatever the parse
    // stack does either way.
    page(
        format!("/{nonce}/c/k/rawtext"),
        "<!doctype html><html><body>\
<xmp><a href=\"s/x1\">xmp</a></xmp>\
<iframe><a href=\"s/if1\">iframe</a></iframe>\
<noscript><a href=\"s/ns1\">noscript</a></noscript>\
<style>a::after{content:'<a href=\"s/st1\">style</a>'}</style>\
<script>var x = '<a href=\"s/sc1\">script</a>';</script>\
<title><a href=\"s/ti1\">title in body</a></title>\
<textarea><a href=\"s/ta1\">textarea</a></textarea>\
<a href=\"s/rt1\">real link</a>\
</body></html>"
            .to_owned(),
    );

    // `<plaintext>` swallows everything after it as raw text, unterminated.
    page(
        format!("/{nonce}/c/k/plaintext"),
        "<!doctype html><html><body>\
<a href=\"s/pt1\">before plaintext</a>\
<plaintext><a href=\"s/pt2\">swallowed</a></body></html>"
            .to_owned(),
    );

    // Multiple bases: extractor semantics take the FIRST `base[href]`; the
    // second is ignored. Absolute-path hrefs are unaffected by base.
    page(
        format!("/{nonce}/c/k/bases"),
        format!(
            "<!doctype html><html><head>\
<base href=\"/{nonce}/c/based/\"><base href=\"/{nonce}/c/ignored/\">\
</head><body>\
<a href=\"b1\">relative via base</a>\
<a href=\"/{nonce}/c/k/s/abs1\">absolute path ignores base</a>\
</body></html>"
        ),
    );

    // Invalid first base: `document_url.join` fails, so the document URL is
    // the effective base; the second (valid-looking) base stays ignored.
    page(
        format!("/{nonce}/c/k/badbase"),
        format!(
            "<!doctype html><html><head>\
<base href=\"http://:invalid/\"><base href=\"/{nonce}/c/ignored/\">\
</head><body><a href=\"s/bb1\">falls back to document URL</a></body></html>"
        ),
    );

    // Entity-encoded hrefs. html5ever decodes character references during
    // tokenization, so the DOM path sees decoded values:
    // - `&amp;` in a query -> `&`
    // - `s/e&#50;` -> `s/e2`
    // - `s&#47;e4` -> `s/e4` (encoded path separator)
    // - `a&#58;b/c` -> `a:b/c`, which parses as an ABSOLUTE URL with scheme
    //   `a` -> strategy skip for its non-http scheme (must never be fetched;
    //   the UNdecoded string would have resolved to a perfectly fetchable
    //   path, and it counts toward this page's `strategy_skips`)
    // - `s/e3?x=1&ampy=2`: legacy no-semicolon `&amp` followed by an
    //   alphanumeric is NOT decoded in attribute context (must stay verbatim)
    page(
        format!("/{nonce}/c/k/entities"),
        "<!doctype html><html><body>\
<a href=\"s/e1?a=1&amp;b=2\">amp entity</a>\
<a href=\"s/e&#50;\">numeric reference</a>\
<a href=\"s&#47;e4\">encoded slash</a>\
<a href=\"a&#58;b/c\">encoded colon (invalid after decoding)</a>\
<a href=\"s/e3?x=1&ampy=2\">legacy no-semicolon form</a>\
</body></html>"
            .to_owned(),
    );

    // Fragments: unique keys are defragmented, so f1/f1#top/f1#bottom are one
    // request; `#self` defragments to this document (already visited).
    page(
        format!("/{nonce}/c/k/fragments"),
        "<!doctype html><html><body>\
<a href=\"s/f1#top\">one</a>\
<a href=\"s/f1\">two</a>\
<a href=\"s/f1#bottom\">three</a>\
<a href=\"#self\">fragment-only</a>\
</body></html>"
            .to_owned(),
    );

    // Relative traversals plus a protocol-relative off-host link (must be
    // admission-filtered, never fetched; `//127.0.0.1/...` would resolve to
    // port 80 and cannot be used — see the module docs' port limitation).
    page(
        format!("/{nonce}/c/k/traversal"),
        format!(
            "<!doctype html><html><body>\
<a href=\"../k/s/t1\">up and back down</a>\
<a href=\"./s/t2\">explicit current dir</a>\
<a href=\"s/../s/t3\">mid-path traversal</a>\
<a href=\"//localhost/{nonce}/c/0\">protocol-relative off-host</a>\
</body></html>"
        ),
    );

    // Foreign content: SVG/MathML anchors and an anchor inside foreignObject.
    page(
        format!("/{nonce}/c/k/foreign"),
        "<!doctype html><html><body>\
<svg width=\"10\" height=\"10\"><a href=\"s/sv1\"><text>svg anchor</text></a>\
<foreignObject><a href=\"s/fo1\">foreignObject anchor</a></foreignObject></svg>\
<math><mtext><a href=\"s/ma1\">math anchor</a></mtext></math>\
</body></html>"
            .to_owned(),
    );

    // Non-UTF-8 (Latin-1) body: 0xE9 is invalid UTF-8; the lossy conversion
    // both paths share must leave the ASCII href intact. Under `Adaptive`
    // this page is statically DOM-routed (body not valid UTF-8).
    let mut nonutf8 = Vec::new();
    nonutf8.extend_from_slice(b"<!doctype html><html><body><p>caf");
    nonutf8.push(0xE9); // Latin-1 e-acute: invalid UTF-8 on purpose
    nonutf8.extend_from_slice(b" latin-1</p><a href=\"s/nu1\">non-utf8 link</a></body></html>");

    // XHTML content type: the bench server serves `*.xhtml` paths as
    // `application/xhtml+xml`; under `Adaptive` this content type is
    // statically DOM-routed, so both modes must take the identical path.
    page(
        format!("/{nonce}/c/k/page.xhtml"),
        "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\
<!DOCTYPE html><html xmlns=\"http://www.w3.org/1999/xhtml\"><head>\
<title>xhtml</title></head><body>\
<a href=\"s/xh1\">xhtml link</a>\
</body></html>"
            .to_owned(),
    );

    pages.insert(format!("/{nonce}/c/k/nonutf8"), Bytes::from(nonutf8));
    pages
}

/// Simulation output: the completed page map (construct pages + materialized
/// sinks) and the frontier ground truth.
struct Simulation {
    pages: BTreeMap<String, Bytes>,
    /// Resolved frontier URLs, exposed so tests can pin per-construct
    /// behavior against the exact URL set the digest covers.
    #[cfg_attr(not(test), allow(dead_code))]
    frontier: Vec<Url>,
    /// Per-page strategy-rejected candidate counts (page path -> count),
    /// exposed so tests can pin which pages carry off-host/non-http traps.
    #[cfg_attr(not(test), allow(dead_code))]
    strategy_skips: BTreeMap<String, u64>,
    frontier_len: u64,
    digest_value: u64,
}

/// Replays millipede's DOM-path crawl over the corpus (see module docs for
/// the exact semantics mirrored) and materializes sink pages for every
/// reachable non-construct path.
fn simulate(mut pages: BTreeMap<String, Bytes>, root_path: &str) -> anyhow::Result<Simulation> {
    let a_selector = Selector::parse("a[href]").expect("a[href] must parse");
    let base_selector = Selector::parse("base[href]").expect("base[href] must parse");

    let sim_base = Url::parse(SIM_ORIGIN).context("simulation origin must parse")?;
    let origin = sim_base.origin().ascii_serialization();
    let root_url = sim_base.join(root_path).context("root path must join")?;

    let root_key = Request::compute_unique_key(&root_url, &Method::GET, None);
    // unique key -> resolved URL, in first-discovery order (order itself is
    // irrelevant: the digest is commutative and the gates are set-based).
    let mut visited: BTreeMap<String, Url> = BTreeMap::new();
    visited.insert(root_key.clone(), root_url.clone());
    // unique key -> count of this page's candidates the strategy rejected
    // (mirrors the `StrategyExcluded` entries in the engine's enqueue
    // result; folded into each page's frontier record).
    let mut strategy_skips: BTreeMap<String, u64> = BTreeMap::new();
    let mut queue = VecDeque::from([root_url]);

    while let Some(page_url) = queue.pop_front() {
        let path = page_url.path().to_owned();
        let body = pages
            .entry(path.clone())
            .or_insert_with(|| sink_body(&path))
            .clone();
        // Mirrors `HtmlKind::execute`: lossy UTF-8 decode, full DOM parse.
        let text = String::from_utf8_lossy(&body).into_owned();
        let html = scraper::Html::parse_document(&text);

        // Mirrors `HtmlLinkExtractor::extract`: FIRST base[href] element,
        // joined against the document URL; a failed join falls back to the
        // document URL (later bases are never consulted).
        let effective_base = html
            .select(&base_selector)
            .next()
            .and_then(|element| element.value().attr("href"))
            .and_then(|href| page_url.join(href).ok())
            .unwrap_or_else(|| page_url.clone());

        let page_key = Request::compute_unique_key(&page_url, &Method::GET, None);
        for href in html
            .select(&a_selector)
            .filter_map(|element| element.value().attr("href"))
        {
            // Mirrors `enqueue::resolve_raw_url` + SameHostname admission.
            let Some(candidate) = resolve_raw_url(&effective_base, href) else {
                continue; // InvalidUrl skip
            };
            if !same_hostname_allows(&page_url, &candidate) {
                // Strategy skip (off-host / non-http); the engine reports one
                // `StrategyExcluded` entry per occurrence, so count them all.
                *strategy_skips.entry(page_key.clone()).or_default() += 1;
                continue;
            }
            let key = Request::compute_unique_key(&candidate, &Method::GET, None);
            if let std::collections::btree_map::Entry::Vacant(entry) = visited.entry(key) {
                entry.insert(candidate.clone());
                queue.push_back(candidate);
            }
        }
    }

    // Hard invariants: every page reachable, every reachable URL on its own
    // path (so server hit-set gates double as URL-set gates), no off-host
    // URL admitted.
    let mut per_path = BTreeMap::<&str, u64>::new();
    for url in visited.values() {
        *per_path.entry(url.path()).or_default() += 1;
        anyhow::ensure!(
            url.host_str() == Some("127.0.0.1"),
            "conformance: off-host URL admitted by simulation: {url}"
        );
    }
    for (path, count) in &per_path {
        anyhow::ensure!(
            *count == 1,
            "conformance: {count} distinct frontier URLs map to path {path}; \
the server's exact-hit gates require a 1:1 mapping"
        );
        anyhow::ensure!(
            pages.contains_key(*path),
            "conformance: reachable path {path} has no page"
        );
    }
    for path in pages.keys() {
        anyhow::ensure!(
            per_path.contains_key(path.as_str()),
            "conformance: page {path} is unreachable from the root"
        );
    }

    let mut digest = crate::scenario::Digest::default();
    for key in visited.keys() {
        let skips = strategy_skips.get(key).copied().unwrap_or(0);
        // The canonical derivation stands in for the stored ID (the engine
        // side passes the request's actual stored ID; see frontier_record).
        let stored_id = RequestId::from_unique_key(key);
        digest.record(frontier_record(key, &stored_id, skips, &origin).as_bytes());
    }
    Ok(Simulation {
        frontier_len: visited.len() as u64,
        strategy_skips: strategy_skips
            .iter()
            .map(|(key, count)| {
                let url = &visited[key];
                (url.path().to_owned(), *count)
            })
            .collect(),
        frontier: visited.into_values().collect(),
        pages,
        digest_value: digest.value(),
    })
}

/// Terminal sink page for one reachable target path (no outgoing links; the
/// path is embedded so every sink body has a distinct checksum).
fn sink_body(path: &str) -> Bytes {
    Bytes::from(format!(
        "<!doctype html><html><head><title>sink</title></head><body>\
<h1>conformance sink {path}</h1></body></html>\n"
    ))
}

/// Mirror of `millipede-core`'s `enqueue::resolve_raw_url`: absolute parse
/// first; a colon in the first path segment of a relative reference is
/// rejected (RFC 3986 `path-noscheme`); otherwise join against the base.
fn resolve_raw_url(base: &Url, raw: &str) -> Option<Url> {
    if let Ok(absolute) = Url::parse(raw) {
        return Some(absolute);
    }
    let first_path_segment = raw
        .split_once(['?', '#'])
        .map_or(raw, |(path, _)| path)
        .split('/')
        .next()
        .unwrap_or_default();
    if first_path_segment.contains(':') {
        return None;
    }
    base.join(raw).ok()
}

/// Mirror of `millipede-core`'s `strategy_allows` for
/// `EnqueueStrategy::SameHostname`: http(s) scheme plus case-insensitive
/// host equality.
fn same_hostname_allows(parent: &Url, candidate: &Url) -> bool {
    if !matches!(candidate.scheme(), "http" | "https") {
        return false;
    }
    match (parent.host_str(), candidate.host_str()) {
        (Some(left), Some(right)) => left.eq_ignore_ascii_case(right),
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const NONCE: &str = "cafef00ddeadbeef";

    fn built() -> ScenarioSpec {
        build(NONCE, None).expect("conformance corpus must build")
    }

    fn frontier() -> Vec<Url> {
        simulate(corpus(NONCE), &format!("/{NONCE}/c/0"))
            .expect("simulation must succeed")
            .frontier
    }

    fn paths() -> Vec<String> {
        frontier().iter().map(|u| u.path().to_owned()).collect()
    }

    #[test]
    fn builds_with_consistent_ground_truth() {
        let spec = built();
        assert_eq!(spec.name, "conformance");
        assert_eq!(spec.expected.pages, spec.site.pages.len() as u64);
        assert_eq!(spec.expected.records, Some(spec.expected.pages));
        assert!(spec.expected.digest.is_some());
        assert!(matches!(spec.work, PageWork::FrontierConformance));
        assert!(spec.site.pages.contains_key(&format!("/{NONCE}/c/0")));
    }

    #[test]
    fn depth_override_is_rejected() {
        assert!(build(NONCE, Some(3)).is_err());
    }

    #[test]
    fn digest_is_deterministic_across_builds() {
        assert_eq!(built().expected.digest, built().expected.digest);
    }

    #[test]
    fn entity_decoding_is_pinned_to_the_dom_path() {
        let urls = frontier();
        // `&amp;` decoded in the query.
        assert!(
            urls.iter()
                .any(|u| u.path().ends_with("/s/e1") && u.query() == Some("a=1&b=2")),
            "decoded &amp; query must be discovered"
        );
        assert!(
            !urls.iter().any(|u| u.as_str().contains("&amp;")),
            "no un-decoded &amp; may survive"
        );
        // Numeric references decoded in paths.
        assert!(paths().iter().any(|p| p.ends_with("/s/e2")));
        assert!(paths().iter().any(|p| p.ends_with("/s/e4")));
        // The encoded colon decodes to an invalid relative URL: never fetched.
        assert!(!paths().iter().any(|p| p.contains("b/c")));
        // Legacy no-semicolon `&ampy` must stay verbatim in the query.
        assert!(
            urls.iter()
                .any(|u| u.path().ends_with("/s/e3") && u.query() == Some("x=1&ampy=2")),
            "legacy no-semicolon entity must NOT be decoded"
        );
    }

    #[test]
    fn rawtext_and_plaintext_anchors_are_not_links() {
        let paths = paths();
        for swallowed in [
            "/s/x1", "/s/if1", "/s/st1", "/s/sc1", "/s/ti1", "/s/ta1", "/s/pt2",
        ] {
            assert!(
                !paths.iter().any(|p| p.ends_with(swallowed)),
                "{swallowed} must not be discovered (RAWTEXT/RCDATA/plaintext)"
            );
        }
        assert!(paths.iter().any(|p| p.ends_with("/s/rt1")));
        assert!(paths.iter().any(|p| p.ends_with("/s/pt1")));
    }

    #[test]
    fn ambiguous_construct_behavior_is_pinned() {
        // These document what the DOM path actually does (scraper 0.24 /
        // html5ever, scripting disabled) so any change in the parse stack
        // shows up as a test failure, not silent frontier drift:
        let paths = paths();
        // template contents live in a separate fragment scraper's traversal
        // DOES descend into -> the templated link IS discovered.
        assert!(paths.iter().any(|p| p.ends_with("/s/tp1")));
        assert!(paths.iter().any(|p| p.ends_with("/s/tp2")));
        // html5ever's tree builder defaults to scripting ENABLED, so
        // `<noscript>` is RAWTEXT and its apparent anchor is NOT a link.
        assert!(!paths.iter().any(|p| p.ends_with("/s/ns1")));
        // Foreign-content anchors are matched by the `a[href]` selector.
        assert!(paths.iter().any(|p| p.ends_with("/s/sv1")));
        assert!(paths.iter().any(|p| p.ends_with("/s/fo1")));
        assert!(paths.iter().any(|p| p.ends_with("/s/ma1")));
    }

    #[test]
    fn adoption_and_foster_parenting_links_survive() {
        let paths = paths();
        for kept in [
            "/s/aa1", "/s/aa2", "/s/aa3", "/s/aa4", "/s/fp1", "/s/fp2", "/s/fp3",
        ] {
            assert!(
                paths.iter().any(|p| p.ends_with(kept)),
                "{kept} must be discovered despite misnesting/fostering"
            );
        }
    }

    #[test]
    fn base_resolution_is_pinned() {
        let paths = paths();
        // First base wins; second is ignored.
        assert!(paths.iter().any(|p| p.contains("/c/based/b1")));
        assert!(!paths.iter().any(|p| p.contains("/c/ignored/")));
        // Absolute path bypasses base.
        assert!(paths.iter().any(|p| p.ends_with("/c/k/s/abs1")));
        // Invalid first base falls back to the document URL.
        assert!(paths.iter().any(|p| p.ends_with("/c/k/s/bb1")));
    }

    #[test]
    fn fragments_defragment_to_one_request() {
        let urls = frontier();
        let hits: Vec<&Url> = urls
            .iter()
            .filter(|u| u.path().ends_with("/s/f1"))
            .collect();
        assert_eq!(
            hits.len(),
            1,
            "f1/f1#top/f1#bottom must dedup to one request"
        );
        // The stored URL keeps the first-discovered fragment; the UNIQUE KEY
        // (what dedup, the digest, and the wire all see) is defragmented.
        let key = Request::compute_unique_key(hits[0], &Method::GET, None);
        assert!(!key.contains('#'));
    }

    #[test]
    fn traversals_normalize_and_off_host_is_filtered() {
        let paths = paths();
        for t in ["/c/k/s/t1", "/s/t2", "/s/t3"] {
            assert!(paths.iter().any(|p| p.ends_with(t)));
        }
        assert!(frontier().iter().all(|u| u.host_str() == Some("127.0.0.1")));
    }

    #[test]
    fn nonutf8_and_xhtml_pages_link_out() {
        let paths = paths();
        assert!(paths.iter().any(|p| p.ends_with("/s/nu1")));
        assert!(paths.iter().any(|p| p.ends_with("/s/xh1")));
        assert!(paths.iter().any(|p| p.ends_with("/c/k/page.xhtml")));
    }

    #[test]
    fn frontier_record_strips_only_the_origin() {
        let key = "http://127.0.0.1:9/x/y?q=1";
        let stored = RequestId::from_unique_key(key);
        let rec = frontier_record(key, &stored, 0, "http://127.0.0.1:9");
        assert!(rec.starts_with("/x/y?q=1|"));
        let mut parts = rec.split('|');
        let rel = parts.next().unwrap();
        assert_eq!(
            parts.next().unwrap(),
            RequestId::from_unique_key(rel).as_str()
        );
        assert_eq!(parts.next(), Some("ok"));
        assert_eq!(parts.next(), Some("strategy_skips=0"));
        // Foreign keys are recorded verbatim (guaranteed mismatch).
        let foreign = frontier_record("http://evil/x", &stored, 0, "http://127.0.0.1:9");
        assert!(foreign.starts_with("http://evil/x|"));
    }

    #[test]
    fn frontier_record_surfaces_stored_id_and_skip_divergence() {
        let key = "http://127.0.0.1:9/x";
        let stored = RequestId::from_unique_key(key);
        let baseline = frontier_record(key, &stored, 0, "http://127.0.0.1:9");
        // A stored ID that is not the canonical derivation over the full key
        // is folded verbatim, so the record (and thus the digest) diverges.
        let wrong = RequestId::from_unique_key("something else");
        let diverged = frontier_record(key, &wrong, 0, "http://127.0.0.1:9");
        assert_ne!(baseline, diverged);
        assert!(diverged.contains(wrong.as_str()));
        // A different strategy-skip count diverges too.
        assert_ne!(
            baseline,
            frontier_record(key, &stored, 1, "http://127.0.0.1:9")
        );
    }

    #[test]
    fn strategy_skip_counts_are_pinned_per_page() {
        let sim =
            simulate(corpus(NONCE), &format!("/{NONCE}/c/0")).expect("simulation must succeed");
        // Exactly three pages carry strategy-rejected candidates: the root
        // (absolute localhost trap), traversal (protocol-relative off-host),
        // and entities (decoded scheme-`a` URL, rejected for non-http).
        let expected = BTreeMap::from([
            (format!("/{NONCE}/c/0"), 1),
            (format!("/{NONCE}/c/k/traversal"), 1),
            (format!("/{NONCE}/c/k/entities"), 1),
        ]);
        assert_eq!(sim.strategy_skips, expected);
    }
}
