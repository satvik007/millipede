//! End-to-end enqueue pipeline benchmarks.
#![allow(missing_docs)]

use std::sync::Arc;

use criterion::{BatchSize, Criterion, Throughput, black_box, criterion_group, criterion_main};
use millipede_core::{
    crawler::{BasicContext, BasicKind, Crawler},
    enqueue::EnqueueLinker,
    link_extraction::{EnqueueStrategy, TransformResult},
    request::Request,
};
use millipede_storage_memory::MemoryStorageClient;

const MIXED_CANDIDATES: usize = 512;
const DUP_HEAVY_CANDIDATES: usize = 2_048;

#[derive(Clone, Copy)]
enum BenchCase {
    NoTransform,
    Transform,
    DupHeavy,
}

impl BenchCase {
    fn candidate_count(self) -> usize {
        match self {
            Self::NoTransform | Self::Transform => MIXED_CANDIDATES,
            Self::DupHeavy => DUP_HEAVY_CANDIDATES,
        }
    }

    fn candidates(self) -> Vec<String> {
        match self {
            Self::NoTransform | Self::Transform => (0..MIXED_CANDIDATES)
                .map(|index| match index % 10 {
                    0..=5 => format!("/item/{index}"),
                    6 => format!("https://outside.test/item/{index}"),
                    7 => "::bad::".to_owned(),
                    _ => format!("/item/{}", index % 32),
                })
                .collect(),
            Self::DupHeavy => (0..DUP_HEAVY_CANDIDATES)
                .map(|index| {
                    if index % 5 == 0 {
                        format!("https://outside.test/item/{index}")
                    } else {
                        format!("/item/{}", index % 64)
                    }
                })
                .collect(),
        }
    }

    fn seeded_urls(self) -> Vec<String> {
        let count = match self {
            Self::NoTransform | Self::Transform => 8,
            Self::DupHeavy => 32,
        };
        (0..count).map(|index| format!("/item/{index}")).collect()
    }
}

fn setup(case: BenchCase) -> (Crawler<BasicKind>, Request, Vec<String>) {
    tokio::task::block_in_place(|| {
        tokio::runtime::Handle::current().block_on(async move {
            let crawler = Crawler::builder(BasicKind)
                .storage_client(Arc::new(MemoryStorageClient::new()))
                .request_handler(|_: BasicContext| async { Ok(()) })
                .build()
                .await
                .unwrap();
            let parent = Request::get("https://www.example.com/root")
                .build()
                .unwrap();
            let seeded = EnqueueLinker::new(crawler.handle(), &parent)
                .options()
                .raw_urls(case.seeded_urls())
                .strategy(EnqueueStrategy::SameHostname)
                .send()
                .await
                .unwrap();
            assert_eq!(seeded.added_count(), case.seeded_urls().len());
            (crawler, parent, case.candidates())
        })
    })
}

async fn run_case(
    case: BenchCase,
    crawler: Crawler<BasicKind>,
    parent: Request,
    candidates: Vec<String>,
) {
    let linker = EnqueueLinker::new(crawler.handle(), &parent);
    let options = linker
        .options()
        .raw_urls(candidates)
        .strategy(EnqueueStrategy::SameHostname);
    let result = match case {
        BenchCase::Transform => {
            options
                .transform(|request| {
                    Box::pin(async move {
                        request.label = Some("bench".to_owned());
                        TransformResult::Enqueue
                    })
                })
                .send()
                .await
        }
        BenchCase::NoTransform | BenchCase::DupHeavy => options.send().await,
    }
    .unwrap();
    let _ = black_box(result);
    black_box(crawler);
}

fn enqueue_pipeline(c: &mut Criterion) {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let mut group = c.benchmark_group("enqueue_pipeline");

    for (name, case) in [
        ("mixed_no_transform", BenchCase::NoTransform),
        ("mixed_transform", BenchCase::Transform),
        ("mesh_dup_heavy", BenchCase::DupHeavy),
    ] {
        group.throughput(Throughput::Elements(case.candidate_count() as u64));
        group.bench_function(name, |b| {
            b.to_async(&runtime).iter_batched(
                || setup(case),
                move |(crawler, parent, candidates)| async move {
                    run_case(case, crawler, parent, candidates).await;
                },
                BatchSize::SmallInput,
            );
        });
    }

    group.finish();
}

criterion_group!(benches, enqueue_pipeline);
criterion_main!(benches);
