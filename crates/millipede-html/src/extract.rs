use std::sync::Arc;

use millipede_core::{
    errors::CrawlError,
    link_extraction::{ExtractedLink, LinkExtractor},
};
use scraper::Selector;
use url::Url;

use crate::{HtmlProcessingMode, SynchronizedHtml, stream};

/// Extracts raw link targets from an HTML document.
///
/// Under [`HtmlProcessingMode::EagerDom`] (and through [`Self::new`]) extraction always queries
/// the parsed `scraper` DOM. Under [`HtmlProcessingMode::Adaptive`] default-selector extraction
/// dispatches per call: custom selectors, XHTML responses, non-UTF-8 bodies, and documents whose
/// DOM has already been materialized use the DOM; everything else runs a streaming `lol_html`
/// pass whose results are contractually identical (see `stream.rs` and ADR-0009). A streaming
/// failure falls back to the DOM path and never fails the request.
pub struct HtmlLinkExtractor {
    html: Arc<SynchronizedHtml>,
    document_url: Url,
    mode: HtmlProcessingMode,
    /// The response was `application/xhtml+xml`; statically ineligible for streaming.
    force_dom: bool,
}

impl HtmlLinkExtractor {
    /// Creates an extractor for `html`, resolving document bases against `document_url`.
    pub fn new(html: Arc<scraper::Html>, document_url: Url) -> Self {
        Self::from_synchronized(
            Arc::new(SynchronizedHtml::from_html(Arc::unwrap_or_clone(html))),
            document_url,
        )
    }

    pub(crate) fn from_synchronized(html: Arc<SynchronizedHtml>, document_url: Url) -> Self {
        Self::for_kind(html, document_url, HtmlProcessingMode::EagerDom, false)
    }

    pub(crate) fn for_kind(
        html: Arc<SynchronizedHtml>,
        document_url: Url,
        mode: HtmlProcessingMode,
        force_dom: bool,
    ) -> Self {
        Self {
            html,
            document_url,
            mode,
            force_dom,
        }
    }

    /// DOM-based extraction: byte-for-byte the pre-Adaptive behavior.
    fn extract_dom(&self, selector: Option<&str>) -> Result<Vec<ExtractedLink>, CrawlError> {
        let selector_text = selector.unwrap_or("a[href]");
        let selector = Selector::parse(selector_text).map_err(|error| {
            CrawlError::non_retryable(anyhow::anyhow!(
                "invalid link selector {selector_text:?}: {error}"
            ))
        })?;
        let base_selector = Selector::parse("base[href]")
            .expect("the built-in base[href] selector must always parse");

        Ok(self.html.with_html(|html| {
            let effective_base = html
                .select(&base_selector)
                .next()
                .and_then(|element| element.value().attr("href"))
                .and_then(|href| self.document_url.join(href).ok())
                .unwrap_or_else(|| self.document_url.clone());

            html.select(&selector)
                .filter_map(|element| element.value().attr("href"))
                .map(|href| ExtractedLink {
                    url: href.to_owned(),
                    base: Some(effective_base.clone()),
                })
                .collect()
        }))
    }
}

#[async_trait::async_trait]
impl LinkExtractor for HtmlLinkExtractor {
    async fn extract(&self, selector: Option<&str>) -> Result<Vec<ExtractedLink>, CrawlError> {
        // Dispatch (ADR-0009), checked in order. Every DOM row is the pre-Adaptive code path.
        if self.mode != HtmlProcessingMode::Adaptive {
            // `EagerDom`: today's behavior verbatim.
            return self.extract_dom(selector);
        }
        if selector.is_some() {
            // Custom selector: materialize and use scraper, preserving selector semantics and
            // invalid-selector diagnostics.
            return self.extract_dom(selector);
        }
        if self.html.is_parsed() {
            // The DOM already exists (handler touched `ctx.html` first): selecting from it is
            // far cheaper than another full streaming pass, and results are identical. Checked
            // before the UTF-8 scan so the DOM-reuse dispatch is O(1); both rows lead to the
            // same DOM path, so the order is unobservable.
            return self.extract_dom(selector);
        }
        if self.force_dom || std::str::from_utf8(self.html.source()).is_err() {
            // XHTML content type or non-UTF-8 body: statically ineligible for streaming (the
            // eager path's lossy conversion must be reproduced by the parser, not lol_html).
            return self.extract_dom(selector);
        }
        match stream::stream_links(self.html.source(), &self.document_url) {
            Ok(links) => Ok(links),
            Err(error) => {
                tracing::debug!(
                    url = %self.document_url,
                    %error,
                    "streaming link extraction routed to DOM path"
                );
                self.extract_dom(selector)
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn extractor(document: &str) -> HtmlLinkExtractor {
        HtmlLinkExtractor::new(
            #[allow(clippy::arc_with_non_send_sync)]
            Arc::new(scraper::Html::parse_document(document)),
            Url::parse("https://example.test/landing/page").expect("document URL must parse"),
        )
    }

    #[tokio::test]
    async fn extracts_raw_hrefs_against_the_first_valid_base() {
        let links = extractor(
            r#"<base href="/catalog/"><base href="/ignored/">
               <a href="item">default</a><a class="product" href="../other">other</a>"#,
        )
        .extract(None)
        .await
        .expect("default selector must extract");

        assert_eq!(links.len(), 2);
        assert_eq!(links[0].url, "item");
        assert_eq!(
            links[0].base.as_ref().map(Url::as_str),
            Some("https://example.test/catalog/")
        );
    }

    #[tokio::test]
    async fn missing_base_uses_document_url_for_every_link() {
        let links = extractor(r#"<a href="child">child</a>"#)
            .extract(None)
            .await
            .expect("default selector must extract");

        assert_eq!(links.len(), 1);
        assert_eq!(
            links[0].base.as_ref().map(Url::as_str),
            Some("https://example.test/landing/page")
        );
    }

    #[tokio::test]
    async fn invalid_first_base_falls_back_to_document_url_and_ignores_later_bases() {
        let links = extractor(
            r#"<base href="http://["><base href="/later-valid/">
               <a href="child">child</a>"#,
        )
        .extract(None)
        .await
        .expect("default selector must extract");

        assert_eq!(links.len(), 1);
        assert_eq!(
            links[0].base.as_ref().map(Url::as_str),
            Some("https://example.test/landing/page")
        );
    }

    #[tokio::test]
    async fn custom_selector_still_skips_elements_without_href() {
        let links =
            extractor(r#"<a class="product">missing</a><a class="product" href="kept">kept</a>"#)
                .extract(Some("a.product"))
                .await
                .expect("custom selector must extract");
        assert_eq!(links.len(), 1);
        assert_eq!(links[0].url, "kept");
    }

    #[tokio::test]
    async fn invalid_selector_reports_source_text() {
        let error = extractor("")
            .extract(Some("a["))
            .await
            .expect_err("invalid selector must fail");
        assert!(error.to_string().contains("a["));
    }
}

/// Dispatch-table tests for `HtmlProcessingMode::Adaptive` (ADR-0009).
///
/// Streaming-pass counts use the thread-local counter in `stream::test_support`, so every test
/// here runs on the default current-thread `#[tokio::test]` runtime: extraction then executes on
/// the test thread and parallel tests cannot interfere with each other's counts.
#[cfg(test)]
mod dispatch_tests {
    use bytes::Bytes;
    use millipede_core::link_extraction::LinkExtractor;

    use super::*;
    use crate::{HtmlProcessingMode, stream::test_support};

    const PAGE: &str = r#"<base href="/catalog/"><a href="item">i</a>
        <a href="/p?a=1&amp;b=2">e</a><a href="https://off.example/x">o</a>"#;

    fn adaptive(body: &[u8]) -> (Arc<SynchronizedHtml>, HtmlLinkExtractor) {
        let html = Arc::new(SynchronizedHtml::from_body(Bytes::copy_from_slice(body)));
        let extractor = HtmlLinkExtractor::for_kind(
            Arc::clone(&html),
            Url::parse("https://example.test/landing/page").expect("URL must parse"),
            HtmlProcessingMode::Adaptive,
            false,
        );
        (html, extractor)
    }

    fn eager_links(body: &[u8]) -> Vec<(String, Option<String>)> {
        let extractor = HtmlLinkExtractor::new(
            #[allow(clippy::arc_with_non_send_sync)]
            Arc::new(scraper::Html::parse_document(&String::from_utf8_lossy(
                body,
            ))),
            Url::parse("https://example.test/landing/page").expect("URL must parse"),
        );
        simplify(
            &futures_util::FutureExt::now_or_never(extractor.extract(None))
                .expect("no await points")
                .expect("must extract"),
        )
    }

    fn simplify(links: &[ExtractedLink]) -> Vec<(String, Option<String>)> {
        links
            .iter()
            .map(|link| (link.url.clone(), link.base.as_ref().map(Url::to_string)))
            .collect()
    }

    #[tokio::test]
    async fn adaptive_default_selector_streams_without_materializing() {
        let (html, extractor) = adaptive(PAGE.as_bytes());
        let before = test_support::passes_on_this_thread();
        let links = extractor.extract(None).await.expect("must extract");
        assert_eq!(test_support::passes_on_this_thread() - before, 1);
        assert!(!html.is_parsed(), "streaming must not materialize the DOM");
        assert_eq!(simplify(&links), eager_links(PAGE.as_bytes()));
    }

    #[tokio::test]
    async fn dom_first_extraction_reuses_the_dom_and_never_streams() {
        let (html, extractor) = adaptive(PAGE.as_bytes());
        html.with_html(|_| ()); // Handler touched `ctx.html` first: one parse.
        assert!(html.is_parsed());
        let before = test_support::passes_on_this_thread();
        let links = extractor.extract(None).await.expect("must extract");
        assert_eq!(
            test_support::passes_on_this_thread() - before,
            0,
            "materialized DOM must dispatch to the DOM path, not lol_html"
        );
        assert_eq!(simplify(&links), eager_links(PAGE.as_bytes()));
    }

    #[tokio::test]
    async fn enqueue_first_extraction_streams_once_then_later_dom_access_parses_once() {
        let (html, extractor) = adaptive(PAGE.as_bytes());
        let before = test_support::passes_on_this_thread();
        let _ = extractor.extract(None).await.expect("must extract");
        assert_eq!(test_support::passes_on_this_thread() - before, 1);
        assert!(!html.is_parsed());
        html.with_html(|_| ()); // The handler touches the DOM afterwards: one parse.
        assert!(html.is_parsed());
        // Any further default-selector extraction now reuses the DOM.
        let _ = extractor.extract(None).await.expect("must extract");
        assert_eq!(test_support::passes_on_this_thread() - before, 1);
    }

    #[tokio::test]
    async fn custom_selector_materializes_and_uses_scraper() {
        let (html, extractor) = adaptive(PAGE.as_bytes());
        let before = test_support::passes_on_this_thread();
        let links = extractor
            .extract(Some("a[href]"))
            .await
            .expect("must extract");
        assert_eq!(test_support::passes_on_this_thread() - before, 0);
        assert!(html.is_parsed(), "custom selectors require the DOM");
        assert_eq!(simplify(&links), eager_links(PAGE.as_bytes()));
    }

    #[tokio::test]
    async fn custom_selector_diagnostics_are_preserved_in_adaptive_mode() {
        let (_html, extractor) = adaptive(PAGE.as_bytes());
        let error = extractor
            .extract(Some("a["))
            .await
            .expect_err("invalid selector must fail");
        assert!(error.to_string().contains("a["));
    }

    #[tokio::test]
    async fn xhtml_content_type_routes_to_dom() {
        let html = Arc::new(SynchronizedHtml::from_body(Bytes::from_static(
            PAGE.as_bytes(),
        )));
        let extractor = HtmlLinkExtractor::for_kind(
            Arc::clone(&html),
            Url::parse("https://example.test/landing/page").expect("URL must parse"),
            HtmlProcessingMode::Adaptive,
            true, // application/xhtml+xml
        );
        let before = test_support::passes_on_this_thread();
        let links = extractor.extract(None).await.expect("must extract");
        assert_eq!(test_support::passes_on_this_thread() - before, 0);
        assert!(html.is_parsed());
        assert_eq!(simplify(&links), eager_links(PAGE.as_bytes()));
    }

    #[tokio::test]
    async fn non_utf8_body_routes_to_dom() {
        let body = b"<a href=\"/kept\">x</a>\xFF\xFE<a href=\"/also\">y</a>";
        let (html, extractor) = adaptive(body);
        let before = test_support::passes_on_this_thread();
        let links = extractor.extract(None).await.expect("must extract");
        assert_eq!(
            test_support::passes_on_this_thread() - before,
            0,
            "non-UTF-8 bodies are statically ineligible for streaming"
        );
        assert!(html.is_parsed());
        assert_eq!(simplify(&links), eager_links(body));
    }

    #[tokio::test]
    async fn streaming_ineligible_construct_falls_back_to_dom() {
        let body = r#"<select><a href="/dropped">x</a></select><a href="/kept">y</a>"#;
        let (html, extractor) = adaptive(body.as_bytes());
        let before = test_support::passes_on_this_thread();
        let links = extractor.extract(None).await.expect("must extract");
        // One streaming pass was attempted, aborted on `<select>`, and fell back to the DOM.
        assert_eq!(test_support::passes_on_this_thread() - before, 1);
        assert!(html.is_parsed());
        assert_eq!(simplify(&links), eager_links(body.as_bytes()));
    }

    #[tokio::test]
    async fn eager_mode_never_streams() {
        let html = Arc::new(SynchronizedHtml::from_html(scraper::Html::parse_document(
            PAGE,
        )));
        let extractor = HtmlLinkExtractor::from_synchronized(
            Arc::clone(&html),
            Url::parse("https://example.test/landing/page").expect("URL must parse"),
        );
        let before = test_support::passes_on_this_thread();
        let links = extractor.extract(None).await.expect("must extract");
        assert_eq!(test_support::passes_on_this_thread() - before, 0);
        assert_eq!(simplify(&links), eager_links(PAGE.as_bytes()));
    }
}
