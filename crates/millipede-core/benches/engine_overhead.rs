//! Per-request crawler engine overhead benchmark.
#![allow(missing_docs)]

use std::sync::Arc;

use criterion::{BatchSize, Criterion, Throughput, black_box, criterion_group, criterion_main};
use millipede_core::{
    crawler::{BasicContext, BasicKind, Crawler},
    events::EventStream,
    request::Request,
};
use millipede_storage_memory::MemoryStorageClient;

const REQUEST_COUNT: usize = 200;

fn requests() -> Vec<Request> {
    (0..REQUEST_COUNT)
        .map(|index| {
            Request::get(format!("https://example.com/item/{index}"))
                .build()
                .unwrap()
        })
        .collect()
}

fn fresh_crawler(subscribe_to_events: bool) -> (Crawler<BasicKind>, Option<EventStream>) {
    let crawler = tokio::task::block_in_place(|| {
        tokio::runtime::Handle::current().block_on(async {
            Crawler::builder(BasicKind)
                .storage_client(Arc::new(MemoryStorageClient::new()))
                .request_handler(|_context: BasicContext| async { Ok(()) })
                .max_concurrency(4)
                .build()
                .await
                .unwrap()
        })
    });
    let events = subscribe_to_events.then(|| crawler.events());
    (crawler, events)
}

fn engine_overhead(c: &mut Criterion) {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let synthetic_requests = requests();
    let mut group = c.benchmark_group("engine_overhead");
    group.throughput(Throughput::Elements(REQUEST_COUNT as u64));

    for (name, subscribe_to_events) in [("sessions_off", false), ("sessions_on", true)] {
        group.bench_function(name, |b| {
            b.to_async(&runtime).iter_batched(
                || {
                    let (crawler, events) = fresh_crawler(subscribe_to_events);
                    (crawler, synthetic_requests.clone(), events)
                },
                |(crawler, requests, events)| async move {
                    let statistics = crawler.run(requests).await.unwrap();
                    black_box((crawler, statistics, events))
                },
                BatchSize::SmallInput,
            );
        });
    }

    group.finish();
}

criterion_group!(benches, engine_overhead);
criterion_main!(benches);
