//! HTML link extraction micro-benchmarks.
//!
//! The `link_extraction` group covers the public DOM extractor. The `adaptive_extraction/*`
//! groups measure ADR-0009's dispatch table at 4/32/256 KiB documents:
//!
//! - `streaming_cold`: one `lol_html` pass over the raw body (the `Adaptive` enqueue-only path).
//! - `dom_cold`: full parse + DOM select (what `EagerDom` pays per page).
//! - `dom_warm`: DOM select over an already-parsed document (the pre-ADR-0009 reference).
//! - `dom_then_enqueue_dom_first`: `Adaptive` dispatch when the handler touched the DOM before
//!   enqueueing — must sit within 5% of `dom_warm` (DOM reuse, zero streaming passes).
//! - `dom_then_enqueue_enqueue_first`: `Adaptive` worst case — stream first, DOM parse after —
//!   quantifying the documented double-work of enqueue-first handlers.
#![allow(missing_docs)]

use std::sync::Arc;

use bytes::Bytes;
use criterion::{BatchSize, Criterion, Throughput, black_box, criterion_group, criterion_main};
use millipede_core::link_extraction::LinkExtractor;
use millipede_html::{HtmlLinkExtractor, bench_internals};
use url::Url;

fn href(index: usize) -> String {
    match index % 3 {
        0 => format!("/relative/{index}"),
        1 => format!("https://example.com/same-domain/{index}"),
        _ => format!("https://off-domain.test/item/{index}"),
    }
}

fn document(link_count: usize) -> Arc<scraper::Html> {
    let mut html = String::from("<!doctype html><html><head></head><body>");
    for index in 0..link_count {
        html.push_str("<a href=\"");
        html.push_str(&href(index));
        html.push_str("\">link</a>");
    }
    html.push_str("</body></html>");
    #[allow(clippy::arc_with_non_send_sync)]
    Arc::new(scraper::Html::parse_document(&html))
}

/// A deterministic page of roughly `target_bytes`: one anchor per ~200 bytes of nested markup,
/// mirroring the shape of the spider-bench accounting pages (mostly non-link content).
fn sized_document(target_bytes: usize) -> String {
    let mut html = String::with_capacity(target_bytes + 256);
    html.push_str(
        "<!doctype html><html><head><meta charset=\"utf-8\"><title>bench</title></head><body>",
    );
    let closing = "</body></html>";
    let mut index = 0;
    while html.len() + closing.len() + 200 < target_bytes {
        html.push_str("<div class=\"row\"><span>item text ");
        html.push_str(&index.to_string());
        html.push_str(" filler filler filler filler filler filler filler</span><a href=\"");
        html.push_str(&href(index));
        html.push_str("\">link</a><p>more deterministic filler content for sizing</p></div>");
        index += 1;
    }
    html.push_str(closing);
    html
}

fn link_extraction(c: &mut Criterion) {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let document_url = Url::parse("https://example.com/catalog/page").unwrap();
    let full_document = document(1_000);
    let subset_document = document(20);
    let mut group = c.benchmark_group("link_extraction");

    group.throughput(Throughput::Elements(1_000));
    group.bench_function("full_1000_links", |b| {
        b.to_async(&runtime).iter_batched(
            || (Arc::clone(&full_document), document_url.clone()),
            |(document, document_url)| async move {
                let extractor = HtmlLinkExtractor::new(document, black_box(document_url));
                let links = black_box(extractor.extract(None).await.unwrap());
                (extractor, links)
            },
            BatchSize::SmallInput,
        );
    });

    group.throughput(Throughput::Elements(20));
    group.bench_function("subset_20_links", |b| {
        b.to_async(&runtime).iter_batched(
            || (Arc::clone(&subset_document), document_url.clone()),
            |(document, document_url)| async move {
                let extractor = HtmlLinkExtractor::new(document, black_box(document_url));
                let links = black_box(extractor.extract(None).await.unwrap());
                (extractor, links)
            },
            BatchSize::SmallInput,
        );
    });

    group.finish();
}

fn adaptive_extraction(c: &mut Criterion) {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let document_url = Url::parse("https://example.com/catalog/page").unwrap();

    for (name, target_bytes) in [
        ("4kib", 4 * 1024),
        ("32kib", 32 * 1024),
        ("256kib", 256 * 1024),
    ] {
        let text = sized_document(target_bytes);
        let body = Bytes::from(text.clone());
        let mut group = c.benchmark_group(format!("adaptive_extraction/{name}"));
        group.throughput(Throughput::Bytes(text.len() as u64));

        // One lol_html pass over the raw body: the Adaptive enqueue-only path.
        group.bench_function("streaming_cold", |b| {
            b.iter(|| {
                black_box(
                    bench_internals::stream_links(black_box(text.as_bytes()), &document_url)
                        .expect("bench document must stream"),
                )
            });
        });

        // Full parse plus DOM select: what EagerDom pays for every page.
        group.bench_function("dom_cold", |b| {
            b.to_async(&runtime).iter_batched(
                || bench_internals::adaptive_extractor(body.clone(), document_url.clone()),
                |(html, extractor)| async move {
                    bench_internals::materialize(&html);
                    let links = black_box(extractor.extract(None).await.unwrap());
                    (html, extractor, links)
                },
                BatchSize::SmallInput,
            );
        });

        // DOM select over an already-parsed document: the pre-ADR-0009 reference (d2).
        let warm_extractor = HtmlLinkExtractor::new(
            #[allow(clippy::arc_with_non_send_sync)]
            Arc::new(scraper::Html::parse_document(&text)),
            document_url.clone(),
        );
        group.bench_function("dom_warm", |b| {
            b.to_async(&runtime)
                .iter(|| async { black_box(warm_extractor.extract(None).await.unwrap()) });
        });

        // Adaptive dispatch with the DOM already materialized (handler touched ctx.html
        // first): must reuse the DOM and stay within 5% of dom_warm.
        let (dom_first_html, dom_first_extractor) =
            bench_internals::adaptive_extractor(body.clone(), document_url.clone());
        bench_internals::materialize(&dom_first_html);
        group.bench_function("dom_then_enqueue_dom_first", |b| {
            b.to_async(&runtime)
                .iter(|| async { black_box(dom_first_extractor.extract(None).await.unwrap()) });
        });

        // Adaptive worst case: enqueue-first handlers stream, then a later DOM access parses.
        group.bench_function("dom_then_enqueue_enqueue_first", |b| {
            b.to_async(&runtime).iter_batched(
                || bench_internals::adaptive_extractor(body.clone(), document_url.clone()),
                |(html, extractor)| async move {
                    let links = black_box(extractor.extract(None).await.unwrap());
                    bench_internals::materialize(&html);
                    (html, extractor, links)
                },
                BatchSize::SmallInput,
            );
        });

        group.finish();
    }
}

criterion_group!(benches, link_extraction, adaptive_extraction);
criterion_main!(benches);
