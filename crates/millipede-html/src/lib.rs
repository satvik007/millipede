#![doc = include_str!("../README.md")]

mod extract;
mod kind;
mod selectors;
mod stream;

pub use extract::HtmlLinkExtractor;
pub use kind::{
    HtmlContext, HtmlCrawler, HtmlError, HtmlKind, HtmlKindBuilder, HtmlProcessingMode,
    SynchronizedHtml,
};
pub use scraper;

/// Commonly used items from this crate.
///
/// The [`selectors!`](crate::selectors) macro and [`scraper`] re-export live at
/// the crate root.
pub mod prelude {
    pub use crate::{
        HtmlContext, HtmlCrawler, HtmlError, HtmlKind, HtmlKindBuilder, HtmlLinkExtractor,
        HtmlProcessingMode, SynchronizedHtml,
    };
}

/// Unstable internals exposed only for this repository's Criterion benchmarks.
///
/// Everything in this module is exempt from semver and may change or vanish in any release; it
/// is hidden from documentation and from the public-API baseline. Do not use outside the
/// `millipede-html` benches.
#[doc(hidden)]
pub mod bench_internals {
    use std::sync::Arc;

    use url::Url;

    pub use crate::stream::{StreamError, stream_links};
    use crate::{HtmlLinkExtractor, HtmlProcessingMode, SynchronizedHtml};

    /// Builds a lazy `SynchronizedHtml` plus an `Adaptive`-mode extractor over it, mirroring what
    /// `HtmlKind::execute` wires up for a `text/html` response.
    pub fn adaptive_extractor(
        body: bytes::Bytes,
        document_url: Url,
    ) -> (Arc<SynchronizedHtml>, HtmlLinkExtractor) {
        let html = Arc::new(SynchronizedHtml::from_body(body));
        let extractor = HtmlLinkExtractor::for_kind(
            Arc::clone(&html),
            document_url,
            HtmlProcessingMode::Adaptive,
            false,
        );
        (html, extractor)
    }

    /// Forces DOM materialization, returning whether this call performed the parse.
    pub fn materialize(html: &SynchronizedHtml) -> bool {
        let already_parsed = html.is_parsed();
        html.with_html(|_| ());
        !already_parsed
    }
}
