//! Reqwest transport overhead micro-benchmarks.
#![allow(missing_docs)]

use std::{future::Future, hint::black_box, time::Instant};

use futures_util::TryStreamExt;
use millipede_core::http_client::{HttpClient, HttpRequest};
use millipede_http::ReqwestClient;
use url::Url;
use wiremock::{
    Mock, MockServer, ResponseTemplate,
    matchers::{any, method, path},
};

const ITERATIONS: u32 = 100;
const WARMUP_ITERATIONS: u32 = 10;

fn url(server: &MockServer, path: &str) -> Url {
    Url::parse(&format!("{}{path}", server.uri())).unwrap()
}

async fn measure<F, Fut, T>(name: &str, mut operation: F)
where
    F: FnMut() -> Fut,
    Fut: Future<Output = T>,
{
    for _ in 0..WARMUP_ITERATIONS {
        black_box(operation().await);
    }

    let started = Instant::now();
    for _ in 0..ITERATIONS {
        black_box(operation().await);
    }
    let elapsed = started.elapsed();
    let per_iteration = elapsed / ITERATIONS;
    println!("{name}: {per_iteration:?}/iteration ({elapsed:?} total)");
}

async fn mount_targets(server: &MockServer) {
    Mock::given(method("GET"))
        .and(path("/single"))
        .respond_with(ResponseTemplate::new(200).set_body_bytes(vec![b's'; 4 * 1024]))
        .mount(server)
        .await;

    Mock::given(method("GET"))
        .and(path("/redirect/0"))
        .respond_with(ResponseTemplate::new(302).insert_header("Location", "/redirect/1"))
        .mount(server)
        .await;
    Mock::given(method("GET"))
        .and(path("/redirect/1"))
        .respond_with(ResponseTemplate::new(302).insert_header("Location", "/redirect/2"))
        .mount(server)
        .await;
    Mock::given(method("GET"))
        .and(path("/redirect/2"))
        .respond_with(ResponseTemplate::new(302).insert_header("Location", "/redirect/final"))
        .mount(server)
        .await;
    Mock::given(method("GET"))
        .and(path("/redirect/final"))
        .respond_with(ResponseTemplate::new(200).set_body_string("redirected"))
        .mount(server)
        .await;

    Mock::given(method("GET"))
        .and(path("/body"))
        .respond_with(ResponseTemplate::new(200).set_body_bytes(vec![b'b'; 64 * 1024]))
        .mount(server)
        .await;

    let mut large_headers = ResponseTemplate::new(200).set_body_string("headers");
    let header_value = "h".repeat(256);
    for index in 0..128 {
        large_headers =
            large_headers.insert_header(format!("x-bench-header-{index}"), header_value.clone());
    }
    Mock::given(method("GET"))
        .and(path("/large-headers"))
        .respond_with(large_headers)
        .mount(server)
        .await;
}

async fn run_benchmarks() {
    let server = MockServer::start().await;
    mount_targets(&server).await;
    let proxy = MockServer::start().await;
    Mock::given(any())
        .respond_with(ResponseTemplate::new(200).set_body_string("proxied"))
        .mount(&proxy)
        .await;

    let client = ReqwestClient::new().unwrap();
    let single_url = url(&server, "/single");
    measure("no_proxy_single_hop_buffered", || {
        let client = &client;
        let request = HttpRequest::new(single_url.clone());
        async move {
            let response = client.send(request).await.unwrap();
            response.body.len()
        }
    })
    .await;

    let redirect_url = url(&server, "/redirect/0");
    measure("no_proxy_three_hop_redirect_chain", || {
        let client = &client;
        let request = HttpRequest::new(redirect_url.clone());
        async move {
            let response = client.send(request).await.unwrap();
            (response.redirect_chain.len(), response.body.len())
        }
    })
    .await;

    let body_url = url(&server, "/body");
    measure("buffered_response_64_kib", || {
        let client = &client;
        let request = HttpRequest::new(body_url.clone());
        async move {
            let response = client.send(request).await.unwrap();
            response.body.len()
        }
    })
    .await;
    measure("streaming_response_64_kib", || {
        let client = &client;
        let request = HttpRequest::new(body_url.clone());
        async move {
            client
                .stream(request)
                .await
                .unwrap()
                .body
                .try_fold(
                    0_usize,
                    |length, chunk| async move { Ok(length + chunk.len()) },
                )
                .await
                .unwrap()
        }
    })
    .await;

    let large_headers_url = url(&server, "/large-headers");
    measure("buffered_response_128_large_headers", || {
        let client = &client;
        let request = HttpRequest::new(large_headers_url.clone());
        async move {
            let response = client.send(request).await.unwrap();
            (response.headers.len(), response.body.len())
        }
    })
    .await;
    measure("streaming_response_128_large_headers", || {
        let client = &client;
        let request = HttpRequest::new(large_headers_url.clone());
        async move {
            let response = client.stream(request).await.unwrap();
            let header_count = response.headers.len();
            let body_bytes = response
                .body
                .try_fold(
                    0_usize,
                    |length, chunk| async move { Ok(length + chunk.len()) },
                )
                .await
                .unwrap();
            (header_count, body_bytes)
        }
    })
    .await;

    let proxy_url = Url::parse(&proxy.uri()).unwrap();
    let proxy_target = Url::parse("http://millipede-proxy-bench.invalid/").unwrap();
    measure("proxy_single_hop_control", || {
        let client = &client;
        let request = HttpRequest::new(proxy_target.clone()).proxy(proxy_url.clone());
        async move {
            let response = client.send(request).await.unwrap();
            response.body.len()
        }
    })
    .await;
}

fn main() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    runtime.block_on(run_benchmarks());
}
