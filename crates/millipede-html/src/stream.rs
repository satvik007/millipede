//! Streaming default-selector link extraction for [`HtmlProcessingMode::Adaptive`].
//!
//! [`stream_links`] runs a single synchronous `lol_html` pass over the raw response bytes and
//! mirrors the DOM extraction semantics of [`crate::HtmlLinkExtractor`] exactly: the default
//! `a[href]` selector, first-`base[href]` resolution with invalid-base fallback, and
//! html5ever-equivalent attribute-value decoding (character references and U+0000 replacement).
//!
//! The helper is deliberately synchronous: `lol_html::HtmlRewriter` is not `Send` and must never
//! be held across an `.await` point, while [`millipede_core::link_extraction::LinkExtractor`] is
//! an async trait on `Send + Sync` types. The caller completes the whole pass before returning to
//! asynchronous code.
//!
//! Parity contract (ADR-0009): for every document this pass accepts, the produced links —
//! post-resolution, post-decoding — must match what the DOM path produces in first-occurrence
//! order per resolved URL. That includes foster-parented table content: html5ever re-homes such
//! elements to *before* the enclosing table in the tree, but `scraper::Html::select` iterates
//! nodes in creation (token) order, not document order, so the DOM path still observes them
//! exactly where this pass does — including which `base[href]` counts as "first". The ordered
//! differential tests below pin that guarantee so a scraper upgrade that changes `Select`
//! iteration order fails loudly here. The one tolerated difference: html5ever clones active
//! formatting elements (reconstruction / adoption agency), so the DOM path can emit the same
//! href more than once; `EnqueueLinker` dedupes resolved URLs *before* `.limit()` truncation,
//! which makes those clones frontier-invisible. Constructs a spec tree builder may *drop*
//! (`<select>` and `<frameset>` subtrees, whose illegal children html5ever discards) abort the
//! pass with [`StreamError::RequiresDom`] so the caller falls back to the DOM path instead of
//! risking divergence. Any rewriter failure likewise falls back; streaming can therefore never
//! fail a request.
//!
//! [`HtmlProcessingMode::Adaptive`]: crate::HtmlProcessingMode::Adaptive

use std::{borrow::Cow, fmt, sync::OnceLock};

use lol_html::{ElementContentHandlers, HtmlRewriter, Settings, errors::RewritingError};
use millipede_core::link_extraction::ExtractedLink;
use url::Url;

/// Why a streaming pass produced no result. Every variant routes the caller to the DOM path.
#[derive(Debug)]
#[non_exhaustive]
pub enum StreamError {
    /// The document contains a construct that is statically routed to the DOM path because a
    /// spec-compliant tree builder may drop elements from it (`<select>`, `<frameset>`).
    RequiresDom,
    /// The rewriter itself failed (for example, a memory limit); the partial result is discarded.
    Rewriter(RewritingError),
}

impl fmt::Display for StreamError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::RequiresDom => {
                write!(formatter, "document requires DOM-based link extraction")
            }
            Self::Rewriter(error) => write!(formatter, "streaming rewriter failed: {error}"),
        }
    }
}

impl std::error::Error for StreamError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::RequiresDom => None,
            Self::Rewriter(error) => Some(error),
        }
    }
}

fn anchor_selector() -> &'static lol_html::Selector {
    static SELECTOR: OnceLock<lol_html::Selector> = OnceLock::new();
    SELECTOR.get_or_init(|| "a[href]".parse().expect("built-in selector must parse"))
}

fn base_selector() -> &'static lol_html::Selector {
    static SELECTOR: OnceLock<lol_html::Selector> = OnceLock::new();
    SELECTOR.get_or_init(|| "base[href]".parse().expect("built-in selector must parse"))
}

fn select_selector() -> &'static lol_html::Selector {
    static SELECTOR: OnceLock<lol_html::Selector> = OnceLock::new();
    SELECTOR.get_or_init(|| "select".parse().expect("built-in selector must parse"))
}

fn frameset_selector() -> &'static lol_html::Selector {
    static SELECTOR: OnceLock<lol_html::Selector> = OnceLock::new();
    SELECTOR.get_or_init(|| "frameset".parse().expect("built-in selector must parse"))
}

/// Decodes a raw attribute value the way html5ever's tokenizer would have.
///
/// html5ever replaces U+0000 with U+FFFD and expands character references (with the
/// attribute-specific legacy rules) during tokenization, so `scraper` attribute values arrive
/// decoded. `lol_html` hands back the raw source bytes, so this applies the same two
/// transformations. The fast path — no `&` and no NUL — borrows the input untouched.
fn decode_attribute(raw: &str) -> Cow<'_, str> {
    let raw = if raw.contains('\0') {
        Cow::Owned(raw.replace('\0', "\u{FFFD}"))
    } else {
        Cow::Borrowed(raw)
    };
    if raw.contains('&') {
        Cow::Owned(htmlize::unescape_attribute(raw.into_owned()).into_owned())
    } else {
        raw
    }
}

/// Collects default-selector links from `body` in one streaming pass.
///
/// Semantics mirror the DOM path in `extract.rs`: the first `base[href]` in document order
/// resolves against `document_url`; an invalid first base falls back to `document_url` and later
/// bases are ignored; every `a[href]` yields one [`ExtractedLink`] carrying the effective base.
/// The base is applied after the pass completes, so a `<base>` that appears later in the stream
/// than an anchor still governs it, exactly as in the DOM path.
pub fn stream_links(body: &[u8], document_url: &Url) -> Result<Vec<ExtractedLink>, StreamError> {
    #[cfg(test)]
    test_support::record_pass();

    let mut hrefs: Vec<String> = Vec::new();
    let mut base_href: Option<String> = None;
    // Shared by the two abort handlers, hence a `Cell` instead of two `&mut` captures.
    let requires_dom = std::cell::Cell::new(false);

    let result = {
        let element_content_handlers = vec![
            (
                Cow::Borrowed(anchor_selector()),
                ElementContentHandlers::default().element(
                    |element: &mut lol_html::html_content::Element<'_, '_, _>| {
                        if let Some(href) = element.get_attribute("href") {
                            hrefs.push(href);
                        }
                        Ok(())
                    },
                ),
            ),
            (
                Cow::Borrowed(base_selector()),
                ElementContentHandlers::default().element(
                    |element: &mut lol_html::html_content::Element<'_, '_, _>| {
                        if base_href.is_none() {
                            if let Some(href) = element.get_attribute("href") {
                                base_href = Some(href);
                            }
                        }
                        Ok(())
                    },
                ),
            ),
            (
                Cow::Borrowed(select_selector()),
                ElementContentHandlers::default().element(
                    |_: &mut lol_html::html_content::Element<'_, '_, _>| {
                        requires_dom.set(true);
                        Err("select subtree requires DOM extraction".into())
                    },
                ),
            ),
            (
                Cow::Borrowed(frameset_selector()),
                ElementContentHandlers::default().element(
                    |_: &mut lol_html::html_content::Element<'_, '_, _>| {
                        requires_dom.set(true);
                        Err("frameset subtree requires DOM extraction".into())
                    },
                ),
            ),
        ];
        let mut rewriter = HtmlRewriter::new(
            Settings {
                element_content_handlers,
                ..Settings::new()
            },
            |_: &[u8]| {},
        );
        rewriter.write(body).and_then(|()| rewriter.end())
    };

    if requires_dom.get() {
        return Err(StreamError::RequiresDom);
    }
    result.map_err(StreamError::Rewriter)?;

    let effective_base = base_href
        .as_deref()
        .map(decode_attribute)
        .and_then(|href| document_url.join(&href).ok())
        .unwrap_or_else(|| document_url.clone());

    Ok(hrefs
        .into_iter()
        .map(|href| {
            let url = match decode_attribute(&href) {
                Cow::Borrowed(_) => href,
                Cow::Owned(decoded) => decoded,
            };
            ExtractedLink {
                url,
                base: Some(effective_base.clone()),
            }
        })
        .collect())
}

#[cfg(test)]
pub(crate) mod test_support {
    //! Thread-local streaming-pass counter for dispatch assertions.
    //!
    //! Tests that assert "zero/one streaming pass" run on a current-thread Tokio runtime so the
    //! extraction executes on the test thread; a thread-local keeps parallel tests independent.

    use std::cell::Cell;

    thread_local! {
        static STREAM_PASSES: Cell<usize> = const { Cell::new(0) };
    }

    pub(crate) fn record_pass() {
        STREAM_PASSES.with(|passes| passes.set(passes.get() + 1));
    }

    pub(crate) fn passes_on_this_thread() -> usize {
        STREAM_PASSES.with(Cell::get)
    }
}

#[cfg(test)]
mod tests {
    use std::{collections::BTreeSet, sync::Arc};

    use futures_util::FutureExt;
    use millipede_core::request::{Method, Request, RequestId};
    use proptest::prelude::*;

    use super::*;
    use crate::HtmlLinkExtractor;
    use millipede_core::link_extraction::LinkExtractor;

    fn document_url() -> Url {
        Url::parse("https://example.test/landing/page").expect("document URL must parse")
    }

    /// Reference output: the DOM path over the same bytes, exactly as `EagerDom` would run it.
    fn dom_links(document: &str) -> Vec<ExtractedLink> {
        let extractor = HtmlLinkExtractor::new(
            #[allow(clippy::arc_with_non_send_sync)]
            Arc::new(scraper::Html::parse_document(document)),
            document_url(),
        );
        extractor
            .extract(None)
            .now_or_never()
            .expect("DOM extraction has no await points")
            .expect("default selector must extract")
    }

    /// Mirrors `millipede-core`'s private `resolve_raw_url` plus unique-key/request-id
    /// derivation, so parity is asserted on exactly what the frontier would see.
    fn resolved_identity(link: &ExtractedLink) -> (String, String) {
        let base = link.base.as_ref().expect("extractors always attach a base");
        let absolute = Url::parse(&link.url).ok().or_else(|| {
            let first_path_segment = link
                .url
                .split_once(['?', '#'])
                .map_or(link.url.as_str(), |(path, _)| path)
                .split('/')
                .next()
                .unwrap_or_default();
            if first_path_segment.contains(':') {
                None
            } else {
                base.join(&link.url).ok()
            }
        });
        match absolute {
            Some(url) => {
                let unique_key = Request::compute_unique_key(&url, &Method::GET, None);
                let id = RequestId::from_unique_key(&unique_key);
                (unique_key, format!("{id:?}"))
            }
            None => (format!("<invalid:{}>", link.url), String::from("<invalid>")),
        }
    }

    /// Frontier-observable projection of an extraction result: resolved identities in
    /// first-occurrence order. `EnqueueLinker` dedupes candidates by resolved URL *before*
    /// applying `.limit()` truncation (`enqueue.rs`), so duplicate links resolving to the same
    /// URL are frontier-invisible while the relative order of distinct URLs is not — ordering
    /// decides what `.limit(n)` keeps.
    fn frontier_sequence(links: &[ExtractedLink]) -> Vec<(String, String)> {
        let mut seen = BTreeSet::new();
        links
            .iter()
            .map(resolved_identity)
            .filter(|identity| seen.insert(identity.clone()))
            .collect()
    }

    /// Hard parity gate: on streaming-eligible documents the deduplicated resolved-URL
    /// sequence — order included — must be identical to the DOM path's; `RequiresDom` (static
    /// routing) is also acceptable because the caller then runs the DOM path. Any other error
    /// fails the test. Duplicates are projected out because html5ever clones active formatting
    /// elements (see `frontier_sequence`); documents that cannot produce clones should use the
    /// stricter [`assert_streams_identically`].
    fn assert_frontier_parity(document: &str) {
        let dom = dom_links(document);
        match stream_links(document.as_bytes(), &document_url()) {
            Ok(streamed) => {
                assert_eq!(
                    frontier_sequence(&streamed),
                    frontier_sequence(&dom),
                    "streaming and DOM disagree on {document:?}\nstream: {streamed:?}\ndom: {dom:?}"
                );
            }
            Err(StreamError::RequiresDom) => {}
            Err(error) => panic!("unexpected rewriter failure on {document:?}: {error}"),
        }
    }

    /// Stricter assertion for documents that must stream: identical link sequences, including
    /// raw URL text, base, and ordering.
    fn assert_streams_identically(document: &str) {
        let dom = dom_links(document);
        let streamed = stream_links(document.as_bytes(), &document_url())
            .expect("document must be streaming-eligible");
        let simplify = |links: &[ExtractedLink]| -> Vec<(String, Option<String>)> {
            links
                .iter()
                .map(|link| (link.url.clone(), link.base.as_ref().map(Url::to_string)))
                .collect()
        };
        assert_eq!(
            simplify(&streamed),
            simplify(&dom),
            "streaming and DOM disagree on {document:?}"
        );
    }

    // --- first-base semantics, mirroring `extract.rs` fixtures ---

    #[test]
    fn extracts_raw_hrefs_against_the_first_valid_base() {
        let document = r#"<base href="/catalog/"><base href="/ignored/">
               <a href="item">default</a><a class="product" href="../other">other</a>"#;
        let links = stream_links(document.as_bytes(), &document_url()).expect("must stream");
        assert_eq!(links.len(), 2);
        assert_eq!(links[0].url, "item");
        assert_eq!(
            links[0].base.as_ref().map(Url::as_str),
            Some("https://example.test/catalog/")
        );
        assert_streams_identically(document);
    }

    #[test]
    fn missing_base_uses_document_url_for_every_link() {
        let document = r#"<a href="child">child</a>"#;
        let links = stream_links(document.as_bytes(), &document_url()).expect("must stream");
        assert_eq!(links.len(), 1);
        assert_eq!(
            links[0].base.as_ref().map(Url::as_str),
            Some("https://example.test/landing/page")
        );
        assert_streams_identically(document);
    }

    #[test]
    fn invalid_first_base_falls_back_to_document_url_and_ignores_later_bases() {
        let document = r#"<base href="http://["><base href="/later-valid/">
               <a href="child">child</a>"#;
        let links = stream_links(document.as_bytes(), &document_url()).expect("must stream");
        assert_eq!(links.len(), 1);
        assert_eq!(
            links[0].base.as_ref().map(Url::as_str),
            Some("https://example.test/landing/page")
        );
        assert_streams_identically(document);
    }

    #[test]
    fn base_without_href_does_not_count_as_first_base() {
        assert_streams_identically(
            r#"<base target="_blank"><base href="/real/"><a href="child">c</a>"#,
        );
    }

    #[test]
    fn base_appearing_after_anchor_still_governs_it() {
        assert_streams_identically(r#"<a href="child">c</a><base href="/late/">"#);
    }

    // --- entity decoding parity (htmlize attribute rules vs html5ever tokenizer) ---

    #[test]
    fn entity_decoding_matches_dom_attribute_rules() {
        for document in [
            // Standard named/numeric references decode.
            r##"<a href="/p?a=1&amp;b=2">x</a>"##,
            r##"<a href="/p?c=&#65;&#x2F;">x</a>"##,
            r##"<a href="&#47;slash">x</a>"##,
            // Attribute-context legacy rule: `&amp` followed by an alphanumeric or `=` must NOT
            // decode; followed by anything else it must.
            r##"<a href="/p?a=1&ampb=2">x</a>"##,
            r##"<a href="/p?a=1&amp=2">x</a>"##,
            r##"<a href="/p?a=1&amp b">x</a>"##,
            r##"<a href="/p?x&notit;y">x</a>"##,
            r##"<a href="/p?x&not y">x</a>"##,
            // Unterminated / bogus references stay untouched.
            r##"<a href="/p?a=1&">x</a>"##,
            r##"<a href="/p?a=1&bogusref;">x</a>"##,
            // Entity-encoded scheme/host characters change the resolved URL meaningfully.
            r##"<a href="https&#58;//other.example/enc">x</a>"##,
            r##"<a href="//other.example&#47;path">x</a>"##,
            // The base href is decoded too.
            r##"<base href="/cat&amp;dog/"><a href="child">x</a>"##,
        ] {
            assert_streams_identically(document);
        }
    }

    #[test]
    fn nul_bytes_in_attribute_values_become_replacement_characters() {
        assert_streams_identically("<a href=\"/p\u{0}q\">x</a>");
    }

    // --- static DOM routing ---

    #[test]
    fn select_subtrees_require_dom_routing() {
        // html5ever drops illegal `<select>` children entirely; streaming must not guess.
        let document = r#"<select><a href="/inside">x</a></select><a href="/outside">y</a>"#;
        assert!(matches!(
            stream_links(document.as_bytes(), &document_url()),
            Err(StreamError::RequiresDom)
        ));
        // The fallback (DOM path) remains the reference behavior.
        assert_frontier_parity(document);
    }

    #[test]
    fn frameset_documents_require_dom_routing() {
        let document = r#"<frameset><frame src="a"></frameset>"#;
        assert!(matches!(
            stream_links(document.as_bytes(), &document_url()),
            Err(StreamError::RequiresDom)
        ));
    }

    // --- parser-boundary constructs: pinned DOM behavior, streaming must match ---

    #[test]
    fn raw_text_and_metadata_containers_hide_apparent_anchors_in_both_engines() {
        for document in [
            r#"<script>"<a href='/fake'>x</a>"</script><a href="/real">y</a>"#,
            r#"<style><a href='/fake'></style><a href="/real">y</a>"#,
            r#"<title><a href='/fake'></title><a href="/real">y</a>"#,
            r#"<textarea><a href='/fake'></textarea><a href="/real">y</a>"#,
            r#"<xmp><a href='/fake'></xmp><a href="/real">y</a>"#,
            r#"<iframe><a href='/fake'></iframe><a href="/real">y</a>"#,
            r#"<noscript><a href='/fake'></noscript><a href="/real">y</a>"#,
            r#"<noembed><a href='/fake'></noembed><a href="/real">y</a>"#,
            r#"<noframes><a href='/fake'></noframes><a href="/real">y</a>"#,
            r#"<a href="/real">y</a><plaintext><a href='/fake'>"#,
            r#"<!-- <a href='/fake'> --><a href="/real">y</a>"#,
        ] {
            assert_streams_identically(document);
        }
    }

    #[test]
    fn template_contents_are_extracted_by_both_engines() {
        // Pinned DOM behavior: scraper attaches template contents to the template's fragment
        // node and `select` traverses them, so streaming must match them too.
        assert_streams_identically(
            r#"<template><a href="/templated">x</a></template><a href="/plain">y</a>"#,
        );
    }

    #[test]
    fn foreign_content_anchors_match_in_both_engines() {
        for document in [
            r#"<svg><a href="/svg-link">x</a></svg>"#,
            r#"<math><a href="/math-link">x</a></math>"#,
            r#"<svg><foreignObject><a href="/fo-link">x</a></foreignObject></svg>"#,
            r#"<svg><![CDATA[<a href='/fake'>]]></svg><a href="/real">y</a>"#,
            // xlink:href is not a no-namespace `href`; neither engine may match it.
            r#"<svg><a xlink:href="/xlink">x</a></svg>"#,
        ] {
            assert_streams_identically(document);
        }
    }

    #[test]
    fn misnested_and_foster_parented_content_preserves_link_order() {
        // Adoption agency: nested anchors both survive in start-tag order, but the outer
        // anchor can be cloned (html5ever re-creates formatting elements), so these compare
        // the deduplicated frontier sequence rather than raw output.
        for document in [
            r#"<a href="/outer"><div><a href="/inner">x</a></div></a>"#,
            r#"<b><a href="/one"><i></b>text</i></a>"#,
        ] {
            assert_frontier_parity(document);
        }
        for document in [
            // Foster parenting: html5ever re-homes these elements to *before* the table in the
            // tree, but `scraper::Html::select` iterates in creation (token) order, so the DOM
            // path still yields them exactly where the stream does. Ordered identity is the
            // contract — `.limit()` truncation depends on it.
            r#"<table><tr><td><a href="/cell">c</a></td></tr><a href="/fostered">f</a></table>"#,
            r#"<table><a href="/fostered">f</a><tr><td><a href="/cell">c</a></td></tr></table>"#,
            r#"<table><base href="/fostered-base/"><tr><td><a href="child">c</a></td></tr></table>"#,
        ] {
            assert_streams_identically(document);
        }
    }

    /// Regression for the adversarial-review finding on ADR-0009: a `<base>` in a foster-prone
    /// position (directly inside `<table>`, outside any cell) is re-homed by html5ever to
    /// *before* the table — ahead of a `<base>` that appears earlier in source order inside a
    /// cell. If the DOM path picked its first base in document order, the two engines would
    /// resolve against different bases and produce different `RequestId`s. It does not:
    /// `scraper::Html::select` iterates in creation (token) order, so both paths pick `/cell/`.
    /// This test pins that choice with full ordered identity so a scraper upgrade that changes
    /// `Select` iteration order fails here instead of silently splitting the frontier.
    #[test]
    fn fostered_base_after_cell_base_does_not_change_the_effective_base() {
        let document = r#"<table><tr><td><base href="/cell/"><a href="one"></a></td></tr><base href="/foster/"><a href="two"></a></table>"#;
        let links = stream_links(document.as_bytes(), &document_url()).expect("must stream");
        assert_eq!(links.len(), 2);
        assert_eq!(
            links[0].base.as_ref().map(Url::as_str),
            Some("https://example.test/cell/"),
            "the first base in token order governs, not the fostered one"
        );
        assert_streams_identically(document);
    }

    /// Fostered anchors and `.limit()`-style truncation: ordering decides which URLs survive
    /// `EnqueueLinksOptions::limit`, so ordered parity (not set parity) is asserted, including
    /// the truncated prefix both engines would feed the frontier.
    #[test]
    fn fostered_anchor_ordering_survives_limit_truncation() {
        let document = r#"<table><tr><td><a href="alpha"></a></td></tr><a href="/fostered"></a><tr><td><a href="omega"></a></td></tr></table>"#;
        assert_streams_identically(document);
        let dom = dom_links(document);
        let streamed = stream_links(document.as_bytes(), &document_url()).expect("must stream");
        // `.limit(1)` keeps the first deduplicated resolved URL; both engines must agree on it.
        assert_eq!(
            frontier_sequence(&streamed)[..1],
            frontier_sequence(&dom)[..1]
        );
    }

    /// Anchors inside `td`/`th`/`caption` subtrees are not foster-prone and must keep
    /// streaming — table-bearing pages are the common case and may not be routed to the DOM.
    #[test]
    fn table_cell_anchors_keep_streaming_in_document_order() {
        for document in [
            r#"<table><tr><td><a href="/one"></a></td><th><a href="/two"></a></th></tr></table><a href="/after"></a>"#,
            r#"<a href="/before"></a><table><caption><a href="/cap"></a></caption><tr><td><base href="/cell/"><a href="rel"></a></td></tr></table>"#,
            r#"<table><tbody><tr><td><table><tr><td><a href="/nested"></a></td></tr></table></td></tr></tbody></table>"#,
        ] {
            let result = stream_links(document.as_bytes(), &document_url());
            assert!(
                result.is_ok(),
                "cell-contained anchors must not route to the DOM path: {document:?}"
            );
            assert_streams_identically(document);
        }
    }

    /// Adversarial table markup where lol_html's open-element bookkeeping diverges from
    /// html5ever's insertion modes (mismatched end tags crossing the table, implied cell
    /// closes, fostered foreign subtrees, colgroup ejection, template-wrapped tables). Creation
    /// order still equals token order for every anchor and base, so ordered parity holds
    /// without routing any of these to the DOM path.
    #[test]
    fn adversarial_table_markup_streams_in_order() {
        for document in [
            // `</div>` closes nothing in html5ever (the table blocks scope) yet pops the table
            // in lol_html's selector stack; the later base/anchor are fostered either way.
            r#"<div><table><tr><td>x</td></tr></div><base href="/foster/"><a href="y"></a></table>"#,
            r#"<div><table></div><a href="/still-fostered">z</a></table>"#,
            // A new `<tr>` implicitly closes the open cell; the following anchor is fostered.
            r#"<table><tr><td>x<tr><a href="/fostered-implicit"></a><tr><td><a href="/cell2"></a></table>"#,
            r#"<table><tr><td>x</tr><a href="/after-tr"></a><tr><td><a href="/c"></a></table>"#,
            // Fostered `<svg>` subtree carrying anchors, after an in-cell anchor.
            r#"<table><tr><td><a href="/cell"></a></td></tr><svg><a href="/svg-fostered"></a></svg></table>"#,
            r#"<table><tr><td><a href="/cell"></a></td></tr><svg><td><a href="/svg-td"></a></td></svg></table>"#,
            // `<table>` is a foreign-content breakout tag: this is a real HTML table.
            r#"<svg><table><tr><td><a href="/breakout"></a></td></tr></table></svg><a href="/after"></a>"#,
            // `</template>` implicitly closes the unclosed table inside it.
            r#"<template><table><tr><td><a href="/tpl-cell"></a></template><a href="/after-tpl"></a>"#,
            // Nested tables with a fostered anchor in the inner one.
            r#"<table><tr><td><table><a href="/inner-fostered"></a><tr><td><a href="/inner-cell"></a></table><a href="/outer"></a></td></tr></table>"#,
            // Anything inside `<colgroup>` is ejected and fostered.
            r#"<table><colgroup><a href="/in-colgroup"></a></colgroup><tr><td><a href="/cell"></a></table>"#,
            // Caption content stays in place; the sibling anchor is fostered.
            r#"<table><caption><a href="/cap"></a></caption><a href="/fostered"></a><tr><td><a href="/cell"></a></table>"#,
            // An `<a>` left open across a table (active formatting element + fostering).
            r#"<a href="/spanning">t<table><tr><td><a href="/cell"></a></td></tr></table>rest</a>"#,
        ] {
            assert_streams_identically(document);
        }
    }

    /// html5ever clones active formatting elements when reconstructing them (`<a>` is one), so
    /// the DOM path can emit the same href twice where the stream emits it once. The clone
    /// resolves to the same URL, and `EnqueueLinker` dedupes resolved URLs before `.limit()`
    /// truncation, so the frontier — order included — is identical. This is the only tolerated
    /// raw-sequence difference between the two engines.
    #[test]
    fn reconstructed_formatting_anchor_clones_are_frontier_invisible() {
        let document = r#"<p><a href="/x">t<p>more text"#;
        let dom = dom_links(document);
        assert_eq!(dom.len(), 2, "pin the html5ever clone behavior");
        let streamed = stream_links(document.as_bytes(), &document_url()).expect("must stream");
        assert_eq!(streamed.len(), 1);
        assert_eq!(frontier_sequence(&streamed), frontier_sequence(&dom));
    }

    #[test]
    fn attribute_edge_cases_match_the_dom_path() {
        for document in [
            // html5ever keeps the first duplicate attribute; so does lol_html.
            r#"<a href="/first" href="/second">x</a>"#,
            // Valueless and empty hrefs still match `a[href]`.
            r#"<a href>x</a>"#,
            r#"<a href="">x</a>"#,
            // Attribute names are case-insensitive; unquoted values are fine.
            r#"<A HREF=/upper>x</A>"#,
            r#"<a href = /spaced >x</a>"#,
        ] {
            assert_streams_identically(document);
        }
    }

    #[test]
    fn empty_and_linkless_documents_stream_to_empty() {
        for document in ["", "<p>no links here</p>", "<!doctype html><html></html>"] {
            let links = stream_links(document.as_bytes(), &document_url()).expect("must stream");
            assert!(links.is_empty());
        }
    }

    // --- differential property tests ---

    fn arb_href() -> impl Strategy<Value = String> {
        prop_oneof![
            "[a-z]{1,8}",
            "/[a-z]{1,8}/[a-z0-9]{0,6}",
            "\\.\\./[a-z]{1,6}",
            "https://other\\.example/[a-z]{1,5}",
            "//protocol\\.example/[a-z]{1,5}",
            "\\?q=[a-z]{1,4}",
            "#frag[0-9]{1,2}",
            Just(String::from("/p?a=1&amp;b=2")),
            Just(String::from("/p?a=1&b=2")),
            Just(String::from("/p?a=1&ampb=2")),
            Just(String::from("/p?a=1&amp=2")),
            Just(String::from("&#47;encoded&#x2F;path")),
            Just(String::from("/legacy&notit;x")),
            Just(String::from("mailto:someone@example.test")),
            Just(String::from("http://[")),
            Just(String::from("::odd::path")),
            Just(String::from(" /padded ")),
            Just(String::from("")),
            Just(String::from("/nul\u{0}byte")),
        ]
    }

    fn arb_fragment() -> impl Strategy<Value = String> {
        prop_oneof![
            arb_href().prop_map(|h| format!("<a href=\"{h}\">t</a>")),
            arb_href().prop_map(|h| format!("<a href='{h}'>t</a>")),
            arb_href().prop_map(|h| format!("<base href=\"{h}\"><p>base</p>")),
            Just(String::from("<base target=\"_blank\">")),
            arb_href().prop_map(|h| format!("<template><a href=\"{h}\">t</a></template>")),
            (arb_href(), arb_href()).prop_map(|(a, b)| format!(
                "<table><tr><td><a href=\"{a}\">c</a></td></tr><a href=\"{b}\">f</a></table>"
            )),
            // Foster-prone table content: anchors and bases directly inside the table (outside
            // any cell), before, between, and after rows.
            (arb_href(), arb_href(), arb_href()).prop_map(|(a, b, c)| format!(
                "<table><a href=\"{a}\">f</a><tr><td><a href=\"{b}\">c</a></td></tr>\
                 <base href=\"{c}\"></table>"
            )),
            (arb_href(), arb_href()).prop_map(|(a, b)| format!(
                "<table><base href=\"{a}\"><tr><td><base href=\"{b}\"><a href=\"rel\">c</a>\
                 </td></tr></table>"
            )),
            // Implied cell close: the second `<tr>` closes the open cell, fostering what follows.
            (arb_href(), arb_href()).prop_map(|(a, b)| format!(
                "<table><tr><td><a href=\"{a}\">c</a><tr><a href=\"{b}\">f</a></table>"
            )),
            // Mismatched end tag crossing the table: `</div>` is ignored by html5ever (scope)
            // but pops the table in lol_html's selector stack.
            (arb_href(), arb_href()).prop_map(|(a, b)| format!(
                "<div><table><tr><td><a href=\"{a}\">c</a></div><a href=\"{b}\">f</a></table>"
            )),
            // Anything inside `<colgroup>` is ejected and fostered.
            arb_href().prop_map(|h| format!(
                "<table><colgroup><a href=\"{h}\">f</a></colgroup><tr><td>x</td></tr></table>"
            )),
            // Fostered foreign subtree carrying an anchor.
            (arb_href(), arb_href()).prop_map(|(a, b)| format!(
                "<table><tr><td><a href=\"{a}\">c</a></td></tr><svg><a href=\"{b}\">s</a></svg></table>"
            )),
            // Unclosed anchor across block boundaries: html5ever reconstructs (clones) it, so
            // the DOM path emits duplicates the frontier projection must absorb.
            (arb_href(), arb_href()).prop_map(|(a, b)| format!(
                "<p><a href=\"{a}\">t<p>u<a href=\"{b}\">v</a>"
            )),
            // Bare table fragments outside any table.
            arb_href().prop_map(|h| format!("<td><a href=\"{h}\">t</a></td>")),
            (arb_href(), arb_href()).prop_map(|(a, b)| format!(
                "<a href=\"{a}\"><div><a href=\"{b}\">nested</a></div></a>"
            )),
            arb_href().prop_map(|h| format!("<b><a href=\"{h}\"><i></b>misnested</i></a>")),
            Just(String::from("<script>\"<a href='/fake'>\"</script>")),
            Just(String::from("<title><a href='/fake'></title>")),
            Just(String::from("<textarea><a href='/fake'></textarea>")),
            Just(String::from("<xmp><a href='/fake'></xmp>")),
            Just(String::from("<iframe><a href='/fake'></iframe>")),
            Just(String::from("<noscript><a href='/fake'></noscript>")),
            arb_href().prop_map(|h| format!("<svg><a href=\"{h}\">s</a></svg>")),
            arb_href().prop_map(|h| format!("<math><a href=\"{h}\">m</a></math>")),
            Just(String::from("<svg><![CDATA[<a href='/fake'>]]></svg>")),
            arb_href()
                .prop_map(|h| format!("<select><option><a href=\"{h}\">s</a></option></select>")),
            Just(String::from("<!-- <a href='/fake'> -->")),
            "[ -~&&[^<>&'\"]]{0,24}".prop_map(|text| format!("<p>{text}</p>")),
            Just(String::from("<div><span>unclosed")),
        ]
    }

    fn arb_document() -> impl Strategy<Value = String> {
        (
            proptest::bool::ANY,
            proptest::collection::vec(arb_fragment(), 0..10),
        )
            .prop_map(|(doctype, fragments)| {
                let mut document = String::new();
                if doctype {
                    document.push_str("<!doctype html>");
                }
                for fragment in fragments {
                    document.push_str(&fragment);
                }
                document
            })
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(256))]

        /// The parity contract, fuzzed: on every generated document the streaming pass either
        /// produces the DOM path's deduplicated resolved-URL sequence — request IDs and order
        /// included — or statically routes to the DOM path.
        #[test]
        fn differential_streaming_matches_dom_or_routes_to_it(document in arb_document()) {
            let dom = dom_links(&document);
            match stream_links(document.as_bytes(), &document_url()) {
                Ok(streamed) => {
                    prop_assert_eq!(
                        frontier_sequence(&streamed),
                        frontier_sequence(&dom),
                        "divergence on {}",
                        document
                    );
                }
                Err(StreamError::RequiresDom) => {}
                Err(error) => return Err(TestCaseError::fail(format!(
                    "unexpected rewriter failure on {document:?}: {error}"
                ))),
            }
        }

        /// Base handling, fuzzed with 0–3 `<base>` tags in arbitrary positions — including
        /// foster-prone positions directly inside a `<table>` — plus anchors before or after:
        /// whichever path runs, every link must resolve identically and carry the same
        /// effective base, in the same order.
        #[test]
        fn differential_first_base_semantics(
            bases in proptest::collection::vec(arb_href(), 0..3),
            anchors in proptest::collection::vec(arb_href(), 1..4),
            base_first in proptest::bool::ANY,
            bases_in_table in proptest::bool::ANY,
        ) {
            let mut document = String::new();
            let base_tags: String = if bases_in_table {
                // Every base is foster-prone: directly inside the table, around a row.
                let mut tags = String::from("<table>");
                for (index, href) in bases.iter().enumerate() {
                    if index == 1 {
                        tags.push_str("<tr><td>cell</td></tr>");
                    }
                    tags.push_str(&format!("<base href=\"{href}\">"));
                }
                tags.push_str("</table>");
                tags
            } else {
                bases
                    .iter()
                    .map(|href| format!("<base href=\"{href}\">"))
                    .collect()
            };
            let anchor_tags: String = anchors
                .iter()
                .map(|href| format!("<a href=\"{href}\">t</a>"))
                .collect();
            if base_first {
                document.push_str(&base_tags);
                document.push_str(&anchor_tags);
            } else {
                document.push_str(&anchor_tags);
                document.push_str(&base_tags);
            }

            let dom = dom_links(&document);
            match stream_links(document.as_bytes(), &document_url()) {
                Ok(streamed) => {
                    prop_assert_eq!(frontier_sequence(&streamed), frontier_sequence(&dom));
                    let effective_bases = |links: &[ExtractedLink]| -> Vec<String> {
                        links
                            .iter()
                            .filter_map(|link| link.base.as_ref().map(Url::to_string))
                            .collect()
                    };
                    prop_assert_eq!(effective_bases(&streamed), effective_bases(&dom));
                }
                Err(StreamError::RequiresDom) => {}
                Err(error) => return Err(TestCaseError::fail(format!(
                    "unexpected rewriter failure on {document:?}: {error}"
                ))),
            }
        }
    }
}
