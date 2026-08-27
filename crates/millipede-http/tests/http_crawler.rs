//! End-to-end tests for the HTTP crawler kind.

use std::{
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    time::{Duration, Instant},
};

use http::StatusCode;
use millipede_core::{
    antibot::{
        AntiBotDetector, AntiBotSignals, BlockAction, BlockDetection, BlockEvidence,
        BlockExecution, BlockKind, BlockPolicy, BlockPolicyInput, DefaultBlockPolicy,
        DetectionConfidence, FixedBlockPolicy,
    },
    config::Configuration,
    crawler::Crawler,
    errors::{AntiBotTech, BlockFailure, CrawlError},
    handler::FailedRequestContext,
    http_client::{HttpClient, HttpClientError, HttpRequest, HttpResponse, StreamingResponse},
    proxy::{
        ProxyBuckets, ProxyConfiguration, ProxyExhaustionPolicy, ProxyFeedbackResult, ProxyKind,
        ProxyRouteContext, ProxyStrategy, TieredProxyOptions,
    },
    request::Request,
    retry_strategy::{AttemptOutcome, RetryDirective, RetryStrategy},
    session::{SESSION_POOL_PERSIST_KEY, SessionPool, SessionPoolOptions},
    snapshot::ErrorSnapshotter,
    storage::StorageClient,
};
use millipede_http::{HttpContext, HttpKind};
use millipede_storage_memory::MemoryStorageClient;
use url::Url;
use wiremock::{
    Mock, MockServer, Respond, ResponseTemplate,
    matchers::{any, header, path},
};

fn url(server: &MockServer, path: &str) -> Url {
    Url::parse(&format!("{}{path}", server.uri())).expect("mock URL must parse")
}

#[derive(Clone)]
struct RetryOnceResponder {
    arrivals: Arc<Mutex<Vec<Instant>>>,
}

#[derive(Clone, Default)]
struct ChallengeOnceResponder {
    attempts: Arc<AtomicUsize>,
}

struct StaticOkClient;

#[derive(Debug)]
struct AlwaysBlockDetector;

impl AntiBotDetector for AlwaysBlockDetector {
    fn detect(&self, _signals: &AntiBotSignals<'_>) -> Option<AntiBotTech> {
        Some(AntiBotTech::Unknown)
    }
}

#[derive(Debug, Clone, Default)]
struct RecordingRouteAvailabilityPolicy {
    observations: Arc<Mutex<Vec<(bool, bool)>>>,
}

impl BlockPolicy for RecordingRouteAvailabilityPolicy {
    fn decide(&self, input: &BlockPolicyInput<'_>) -> BlockAction {
        self.observations
            .lock()
            .expect("policy observations mutex poisoned")
            .push((input.proxy_selection_available, input.proxy_info.is_some()));
        BlockAction::Fail
    }
}

#[derive(Clone, Default)]
struct StatusFeedbackClient {
    attempted_proxies: Arc<Mutex<Vec<Option<Url>>>>,
}

#[async_trait::async_trait]
impl HttpClient for StatusFeedbackClient {
    async fn send(&self, request: HttpRequest) -> Result<HttpResponse, HttpClientError> {
        self.attempted_proxies
            .lock()
            .expect("attempted proxies mutex poisoned")
            .push(request.proxy.clone());
        let status = if request.url.path() == "/blocked" {
            StatusCode::FORBIDDEN
        } else {
            StatusCode::OK
        };
        Ok(HttpResponse::new(
            request.url,
            status,
            http::HeaderMap::new(),
            bytes::Bytes::from_static(b"ok"),
        ))
    }

    async fn stream(&self, _request: HttpRequest) -> Result<StreamingResponse, HttpClientError> {
        Err(HttpClientError::other(anyhow::anyhow!(
            "streaming is not used by this test"
        )))
    }
}

#[derive(Clone)]
struct ProxyFailOnceClient {
    attempted_proxies: Arc<Mutex<Vec<Option<Url>>>>,
}

type RecordedRoute = (Url, Option<Url>);

#[derive(Clone, Default)]
struct RecordingRouteClient {
    routes: Arc<Mutex<Vec<RecordedRoute>>>,
}

#[async_trait::async_trait]
impl HttpClient for StaticOkClient {
    async fn send(&self, request: HttpRequest) -> Result<HttpResponse, HttpClientError> {
        Ok(HttpResponse::new(
            request.url,
            StatusCode::OK,
            http::HeaderMap::new(),
            bytes::Bytes::from_static(b"ok"),
        ))
    }

    async fn stream(&self, _request: HttpRequest) -> Result<StreamingResponse, HttpClientError> {
        Err(HttpClientError::other(anyhow::anyhow!(
            "streaming is not used by this test"
        )))
    }
}

#[async_trait::async_trait]
impl HttpClient for ProxyFailOnceClient {
    async fn send(&self, request: HttpRequest) -> Result<HttpResponse, HttpClientError> {
        let should_fail = {
            let mut attempted_proxies = self
                .attempted_proxies
                .lock()
                .expect("attempted proxies mutex poisoned");
            attempted_proxies.push(request.proxy.clone());
            attempted_proxies.len() == 1
        };

        if should_fail {
            return Err(HttpClientError::connect(anyhow::anyhow!(
                "deterministic proxy connection failure"
            )));
        }

        Ok(HttpResponse::new(
            request.url,
            StatusCode::OK,
            http::HeaderMap::new(),
            bytes::Bytes::from_static(b"ok"),
        ))
    }

    async fn stream(&self, _request: HttpRequest) -> Result<StreamingResponse, HttpClientError> {
        Err(HttpClientError::other(anyhow::anyhow!(
            "streaming is not used by this test"
        )))
    }
}

#[async_trait::async_trait]
impl HttpClient for RecordingRouteClient {
    async fn send(&self, request: HttpRequest) -> Result<HttpResponse, HttpClientError> {
        self.routes
            .lock()
            .expect("routes mutex poisoned")
            .push((request.url.clone(), request.proxy.clone()));
        Ok(HttpResponse::new(
            request.url,
            StatusCode::OK,
            http::HeaderMap::new(),
            bytes::Bytes::from_static(b"ok"),
        ))
    }

    async fn stream(&self, _request: HttpRequest) -> Result<StreamingResponse, HttpClientError> {
        Err(HttpClientError::other(anyhow::anyhow!(
            "streaming is not used by this test"
        )))
    }
}

impl Respond for RetryOnceResponder {
    fn respond(&self, _request: &wiremock::Request) -> ResponseTemplate {
        let mut arrivals = self.arrivals.lock().expect("arrivals mutex poisoned");
        arrivals.push(Instant::now());
        if arrivals.len() == 1 {
            ResponseTemplate::new(429).insert_header("Retry-After", "3")
        } else {
            ResponseTemplate::new(200)
        }
    }
}

impl Respond for ChallengeOnceResponder {
    fn respond(&self, _request: &wiremock::Request) -> ResponseTemplate {
        if self.attempts.fetch_add(1, Ordering::SeqCst) == 0 {
            ResponseTemplate::new(403)
                .set_body_raw("<html><title>Just a moment...</title></html>", "text/html")
        } else {
            ResponseTemplate::new(200).set_body_string("ok")
        }
    }
}

#[tokio::test]
async fn happy_path_observes_all_five_responses() -> Result<(), Box<dyn std::error::Error>> {
    let server = MockServer::start().await;
    let mut starts = Vec::new();
    for index in 0..5 {
        let page = format!("/page-{index}");
        Mock::given(path(page.clone()))
            .respond_with(ResponseTemplate::new(200))
            .mount(&server)
            .await;
        starts.push(url(&server, &page));
    }

    let seen = Arc::new(Mutex::new(Vec::new()));
    let crawler = Crawler::builder(HttpKind::builder().build()?)
        .request_handler({
            let seen = Arc::clone(&seen);
            move |ctx: HttpContext| {
                let seen = Arc::clone(&seen);
                async move {
                    seen.lock()
                        .expect("seen mutex poisoned")
                        .push((ctx.request.url.clone(), ctx.response.status));
                    Ok(())
                }
            }
        })
        .storage_client(Arc::new(MemoryStorageClient::new()))
        .build()
        .await?;
    let mut results = crawler.results();
    let stats = crawler.run(starts).await?;

    assert_eq!(stats.requests_finished, 5);
    assert_eq!(seen.lock().expect("seen mutex poisoned").len(), 5);
    assert!(
        seen.lock()
            .expect("seen mutex poisoned")
            .iter()
            .all(|(_, status)| *status == StatusCode::OK)
    );
    for _ in 0..5 {
        assert_eq!(results.recv().await?.response_status, Some(StatusCode::OK));
    }
    Ok(())
}

#[tokio::test]
async fn roadmap_status_matrix() -> Result<(), Box<dyn std::error::Error>> {
    let flaky = MockServer::start().await;
    Mock::given(path("/flaky"))
        .respond_with(ResponseTemplate::new(429))
        .up_to_n_times(1)
        .mount(&flaky)
        .await;
    Mock::given(path("/flaky"))
        .respond_with(ResponseTemplate::new(200))
        .mount(&flaky)
        .await;
    let crawler = Crawler::builder(HttpKind::builder().build()?)
        .request_handler(|_: HttpContext| async { Ok(()) })
        .storage_client(Arc::new(MemoryStorageClient::new()))
        .build()
        .await?;
    let stats = crawler.run([url(&flaky, "/flaky")]).await?;
    assert_eq!(stats.requests_finished, 1);
    assert!(stats.requests_retries >= 1);

    let missing = MockServer::start().await;
    Mock::given(path("/missing"))
        .respond_with(ResponseTemplate::new(404))
        .expect(1)
        .mount(&missing)
        .await;
    let failures = Arc::new(Mutex::new(0_u32));
    let crawler = Crawler::builder(HttpKind::builder().build()?)
        .request_handler(|_: HttpContext| async { Ok(()) })
        .failed_request_handler({
            let failures = Arc::clone(&failures);
            move |_: FailedRequestContext| {
                let failures = Arc::clone(&failures);
                async move {
                    *failures.lock().expect("failure mutex poisoned") += 1;
                    Ok(())
                }
            }
        })
        .storage_client(Arc::new(MemoryStorageClient::new()))
        .build()
        .await?;
    let stats = crawler.run([url(&missing, "/missing")]).await?;
    assert_eq!(stats.requests_failed, 1);
    assert_eq!(*failures.lock().expect("failure mutex poisoned"), 1);
    missing.verify().await;

    let forbidden = MockServer::start().await;
    Mock::given(path("/forbidden"))
        .respond_with(ResponseTemplate::new(403))
        .up_to_n_times(1)
        .mount(&forbidden)
        .await;
    Mock::given(path("/forbidden"))
        .respond_with(ResponseTemplate::new(200))
        .mount(&forbidden)
        .await;
    let crawler = Crawler::builder(HttpKind::builder().build()?)
        .request_handler(|_: HttpContext| async { Ok(()) })
        .storage_client(Arc::new(MemoryStorageClient::new()))
        .build()
        .await?;
    let mut results = crawler.results();
    let stats = crawler.run([url(&forbidden, "/forbidden")]).await?;
    let terminal = results.recv().await?;
    assert_eq!(stats.requests_finished, 1);
    assert_eq!(terminal.request.session_rotation_count, 1);
    assert_eq!(terminal.request.retry_count, 0);
    Ok(())
}

#[tokio::test]
async fn session_status_is_terminal_when_sessions_are_disabled()
-> Result<(), Box<dyn std::error::Error>> {
    let server = MockServer::start().await;
    Mock::given(path("/forbidden"))
        .respond_with(ResponseTemplate::new(403))
        .expect(1)
        .mount(&server)
        .await;
    let crawler = Crawler::builder(HttpKind::builder().disable_sessions().build()?)
        .max_request_retries(3)
        .max_session_rotations(3)
        .request_handler(|_: HttpContext| async { Ok(()) })
        .storage_client(Arc::new(MemoryStorageClient::new()))
        .build()
        .await?;

    let stats = crawler.run([url(&server, "/forbidden")]).await?;

    assert_eq!(stats.requests_failed, 1);
    assert_eq!(stats.requests_retries, 0);
    server.verify().await;
    Ok(())
}

#[tokio::test]
async fn retry_after_reaches_failed_request_handler() -> Result<(), Box<dyn std::error::Error>> {
    let server = MockServer::start().await;
    Mock::given(path("/limited"))
        .respond_with(ResponseTemplate::new(429).insert_header("Retry-After", "3"))
        .mount(&server)
        .await;
    let captured = Arc::new(Mutex::new(None));
    let crawler = Crawler::builder(HttpKind::builder().build()?)
        .max_request_retries(0)
        .request_handler(|_: HttpContext| async { Ok(()) })
        .failed_request_handler({
            let captured = Arc::clone(&captured);
            move |ctx: FailedRequestContext| {
                let captured = Arc::clone(&captured);
                async move {
                    *captured.lock().expect("captured mutex poisoned") = ctx.error.retry_after();
                    Ok(())
                }
            }
        })
        .storage_client(Arc::new(MemoryStorageClient::new()))
        .build()
        .await?;

    let stats = crawler.run([url(&server, "/limited")]).await?;

    assert_eq!(
        *captured.lock().expect("captured mutex poisoned"),
        Some(Duration::from_secs(3))
    );
    assert_eq!(stats.requests_failed, 1);
    Ok(())
}

#[tokio::test]
async fn typed_retry_after_delays_the_retry_end_to_end() -> Result<(), Box<dyn std::error::Error>> {
    let server = MockServer::start().await;
    let arrivals = Arc::new(Mutex::new(Vec::new()));
    Mock::given(path("/limited"))
        .respond_with(RetryOnceResponder {
            arrivals: Arc::clone(&arrivals),
        })
        .mount(&server)
        .await;
    let crawler = Crawler::builder(HttpKind::builder().detect_anti_bot_default().build()?)
        .max_request_retries(2)
        .request_handler(|_: HttpContext| async { Ok(()) })
        .storage_client(Arc::new(MemoryStorageClient::new()))
        .build()
        .await?;

    let stats = crawler.run([url(&server, "/limited")]).await?;

    let arrivals = arrivals.lock().expect("arrivals mutex poisoned");
    assert_eq!(arrivals.len(), 2);
    assert!(arrivals[1].duration_since(arrivals[0]) >= Duration::from_secs(3));
    assert_eq!(stats.requests_finished, 1);
    Ok(())
}

#[tokio::test]
async fn redirect_cookie_is_reused_by_enqueued_request() -> Result<(), Box<dyn std::error::Error>> {
    let server = MockServer::start().await;
    Mock::given(path("/set-cookie"))
        .respond_with(
            ResponseTemplate::new(302)
                .insert_header("Location", "/landing")
                .insert_header("Set-Cookie", "tok=42; Path=/"),
        )
        .mount(&server)
        .await;
    Mock::given(path("/landing"))
        .respond_with(ResponseTemplate::new(200).set_body_string("redirect-complete"))
        .expect(1)
        .mount(&server)
        .await;
    Mock::given(path("/needs-cookie"))
        .and(header("cookie", "tok=42"))
        .respond_with(ResponseTemplate::new(200))
        .expect(1)
        .mount(&server)
        .await;
    Mock::given(any())
        .respond_with(ResponseTemplate::new(500))
        .mount(&server)
        .await;

    let needs_cookie = url(&server, "/needs-cookie");
    let crawler = Crawler::builder(
        HttpKind::builder()
            .session_pool(SessionPoolOptions::default().with_max_pool_size(1))
            .build()?,
    )
    .request_handler(move |ctx: HttpContext| {
        let needs_cookie = needs_cookie.clone();
        async move {
            if ctx.response.url.path() == "/landing"
                && ctx.response.body.as_ref() == b"redirect-complete"
            {
                let _ = ctx.enqueue.urls([needs_cookie]).await?;
            }
            Ok(())
        }
    })
    .storage_client(Arc::new(MemoryStorageClient::new()))
    .build()
    .await?;
    let stats = crawler.run([url(&server, "/set-cookie")]).await?;
    assert_eq!(stats.requests_finished, 2);
    assert_eq!(stats.requests_failed, 0);
    server.verify().await;
    Ok(())
}

struct SwapUserAgent;

impl RetryStrategy for SwapUserAgent {
    fn max_retries(&self) -> u32 {
        1
    }

    fn on_retry(&self, _: &AttemptOutcome<'_>) -> RetryDirective {
        RetryDirective::retry().user_agent_profile("Alt-UA/1.0")
    }
}

#[tokio::test]
async fn retry_strategy_swaps_user_agent() -> Result<(), Box<dyn std::error::Error>> {
    let server = MockServer::start().await;
    Mock::given(path("/ua"))
        .and(header("user-agent", "Alt-UA/1.0"))
        .respond_with(ResponseTemplate::new(200))
        .expect(1)
        .mount(&server)
        .await;
    Mock::given(path("/ua"))
        .respond_with(ResponseTemplate::new(500))
        .expect(1)
        .mount(&server)
        .await;
    let crawler = Crawler::builder(HttpKind::builder().build()?)
        .retry_strategy(SwapUserAgent)
        .request_handler(|_: HttpContext| async { Ok(()) })
        .storage_client(Arc::new(MemoryStorageClient::new()))
        .build()
        .await?;
    let stats = crawler.run([url(&server, "/ua")]).await?;
    assert_eq!(stats.requests_finished, 1);
    assert_eq!(stats.requests_retries, 1);
    server.verify().await;
    Ok(())
}

struct MediaStrategy;

impl ProxyStrategy for MediaStrategy {
    fn route(&self, context: &ProxyRouteContext<'_>) -> ProxyKind {
        if context.request.url.path().ends_with(".jpg") {
            ProxyKind::MediaAsset
        } else {
            ProxyKind::Default
        }
    }
}

#[tokio::test]
async fn proxy_strategy_routes_only_media_bucket() -> Result<(), Box<dyn std::error::Error>> {
    let site = MockServer::start().await;
    Mock::given(path("/page"))
        .respond_with(ResponseTemplate::new(200).set_body_string("direct"))
        .expect(1)
        .mount(&site)
        .await;
    let proxy = MockServer::start().await;
    Mock::given(any())
        .respond_with(ResponseTemplate::new(200).set_body_string("via-media"))
        .expect(1)
        .mount(&proxy)
        .await;
    let buckets = ProxyBuckets::new()
        .with_media(ProxyConfiguration::round_robin([Url::parse(&proxy.uri())?]));
    let crawler = Crawler::builder(
        HttpKind::builder()
            .proxy_buckets(buckets)
            .proxy_strategy(MediaStrategy)
            .build()?,
    )
    .request_handler(|_: HttpContext| async { Ok(()) })
    .storage_client(Arc::new(MemoryStorageClient::new()))
    .build()
    .await?;
    let stats = crawler
        .run([
            url(&site, "/page"),
            Url::parse("http://media-probe.invalid/x.jpg")?,
        ])
        .await?;
    assert_eq!(stats.requests_finished, 2);
    site.verify().await;
    proxy.verify().await;
    Ok(())
}

#[tokio::test]
async fn stop_persists_default_session_pool() -> Result<(), Box<dyn std::error::Error>> {
    let server = MockServer::start().await;
    Mock::given(path("/page"))
        .respond_with(ResponseTemplate::new(200))
        .mount(&server)
        .await;
    let configuration = Configuration::builder().build()?;
    let default_kvs_id = configuration.default_key_value_store_id().to_owned();
    let storage = Arc::new(MemoryStorageClient::new());
    let crawler = Crawler::builder(HttpKind::builder().build()?)
        .request_handler(|_: HttpContext| async { Ok(()) })
        .configuration(configuration)
        .storage_client(storage.clone())
        .build()
        .await?;
    let _ = crawler.run([url(&server, "/page")]).await?;

    let kvs = storage.open_key_value_store(Some(&default_kvs_id)).await?;
    let persisted = kvs
        .get_bytes(SESSION_POOL_PERSIST_KEY)
        .await?
        .expect("stop must persist the session pool to the configured default KVS");
    let state: serde_json::Value = serde_json::from_slice(&persisted.value)?;
    assert_eq!(state["sessions"].as_array().map(Vec::len), Some(1));
    assert_eq!(state["sessions"][0]["usage_count"], 1);
    Ok(())
}

#[tokio::test]
async fn shared_session_pool_is_used_but_not_persisted() -> Result<(), Box<dyn std::error::Error>> {
    let server = MockServer::start().await;
    Mock::given(path("/page"))
        .respond_with(ResponseTemplate::new(200).insert_header("Set-Cookie", "shared=1; Path=/"))
        .mount(&server)
        .await;
    let configuration = Configuration::builder().build()?;
    let default_kvs_id = configuration.default_key_value_store_id().to_owned();
    let storage = Arc::new(MemoryStorageClient::new());
    let pool = Arc::new(SessionPool::new(
        SessionPoolOptions::default().with_max_pool_size(1),
    ));
    let crawler = Crawler::builder(
        HttpKind::builder()
            .shared_session_pool(pool.clone())
            .build()?,
    )
    .request_handler(|_: HttpContext| async { Ok(()) })
    .configuration(configuration)
    .storage_client(storage.clone())
    .build()
    .await?;

    let _ = crawler.run([url(&server, "/page")]).await?;

    let session = pool.session(None).await;
    assert!(session.cookie_jar().cookie_count() > 0);
    let kvs = storage.open_key_value_store(Some(&default_kvs_id)).await?;
    assert!(kvs.get_bytes(SESSION_POOL_PERSIST_KEY).await?.is_none());
    Ok(())
}

#[tokio::test]
async fn sessions_can_be_disabled() -> Result<(), Box<dyn std::error::Error>> {
    let server = MockServer::start().await;
    Mock::given(path("/page"))
        .respond_with(ResponseTemplate::new(200))
        .mount(&server)
        .await;
    let saw_none = Arc::new(Mutex::new(false));
    let crawler = Crawler::builder(HttpKind::builder().disable_sessions().build()?)
        .request_handler({
            let saw_none = Arc::clone(&saw_none);
            move |ctx: HttpContext| {
                let saw_none = Arc::clone(&saw_none);
                async move {
                    *saw_none.lock().expect("session mutex poisoned") = ctx.session.is_none();
                    Ok(())
                }
            }
        })
        .storage_client(Arc::new(MemoryStorageClient::new()))
        .build()
        .await?;
    let stats = crawler.run([url(&server, "/page")]).await?;
    assert_eq!(stats.requests_finished, 1);
    assert!(*saw_none.lock().expect("session mutex poisoned"));
    Ok(())
}

#[tokio::test]
async fn coalescing_is_an_opt_in_smoke_test() -> Result<(), Box<dyn std::error::Error>> {
    let server = MockServer::start().await;
    Mock::given(path("/page"))
        .respond_with(ResponseTemplate::new(200))
        .mount(&server)
        .await;
    let crawler = Crawler::builder(HttpKind::builder().coalesce_in_flight(true).build()?)
        .request_handler(|_: HttpContext| async { Ok(()) })
        .storage_client(Arc::new(MemoryStorageClient::new()))
        .build()
        .await?;
    let stats = crawler
        .run([Request::get(url(&server, "/page")).build()?])
        .await?;
    assert_eq!(stats.requests_finished, 1);
    Ok(())
}

#[tokio::test]
async fn anti_bot_challenge_reported_as_crawl_error_blocked()
-> Result<(), Box<dyn std::error::Error>> {
    let server = MockServer::start().await;
    Mock::given(path("/challenge"))
        .respond_with(
            ResponseTemplate::new(403)
                .set_body_raw("<html><title>Just a moment...</title></html>", "text/html"),
        )
        .mount(&server)
        .await;
    let terminal_block = Arc::new(Mutex::new(None::<BlockFailure>));
    let crawler = Crawler::builder(HttpKind::builder().detect_anti_bot_default().build()?)
        .max_request_retries(0)
        .max_session_rotations(0)
        .request_handler(|_: HttpContext| async { Ok(()) })
        .failed_request_handler({
            let terminal_block = Arc::clone(&terminal_block);
            move |ctx: FailedRequestContext| {
                let terminal_block = Arc::clone(&terminal_block);
                async move {
                    *terminal_block.lock().expect("block mutex poisoned") = match ctx.error.as_ref()
                    {
                        CrawlError::Blocked(failure) => Some(failure.as_ref().clone()),
                        _ => None,
                    };
                    Ok(())
                }
            }
        })
        .storage_client(Arc::new(MemoryStorageClient::new()))
        .build()
        .await?;

    let stats = crawler.run([url(&server, "/challenge")]).await?;

    assert_eq!(stats.requests_failed, 1);
    let terminal_block = terminal_block.lock().expect("block mutex poisoned");
    let failure = terminal_block
        .as_ref()
        .expect("challenge should reach the handler as CrawlError::Blocked");
    assert_eq!(failure.action, BlockAction::RotateIdentity);
    assert_eq!(failure.detection.technology, Some(AntiBotTech::Cloudflare));
    Ok(())
}

#[tokio::test]
async fn fixed_retry_reuses_session_and_increments_retry_count()
-> Result<(), Box<dyn std::error::Error>> {
    let server = MockServer::start().await;
    Mock::given(path("/challenge"))
        .respond_with(ChallengeOnceResponder::default())
        .expect(2)
        .mount(&server)
        .await;
    let attempt_sessions = Arc::new(Mutex::new(Vec::new()));
    let kind = HttpKind::builder()
        .detect_anti_bot_default()
        .pre_navigation_hook({
            let attempt_sessions = Arc::clone(&attempt_sessions);
            move |ctx| {
                let attempt_sessions = Arc::clone(&attempt_sessions);
                let session_id = ctx
                    .session
                    .expect("sessions are enabled for this test")
                    .id()
                    .clone();
                Box::pin(async move {
                    attempt_sessions
                        .lock()
                        .expect("sessions mutex poisoned")
                        .push(session_id);
                    Ok(())
                })
            }
        })
        .build()?;
    let crawler = Crawler::builder(kind)
        .block_policy(FixedBlockPolicy::new(BlockAction::Retry))
        .max_request_retries(1)
        .request_handler(|_: HttpContext| async { Ok(()) })
        .storage_client(Arc::new(MemoryStorageClient::new()))
        .build()
        .await?;
    let mut results = crawler.results();

    let stats = crawler.run([url(&server, "/challenge")]).await?;
    let terminal = results.recv().await?;

    let attempt_sessions = attempt_sessions
        .lock()
        .expect("sessions mutex poisoned")
        .clone();
    assert_eq!(attempt_sessions.len(), 2);
    assert_eq!(attempt_sessions[0], attempt_sessions[1]);
    assert_eq!(stats.requests_finished, 1);
    assert_eq!(stats.requests_retries, 1);
    assert_eq!(terminal.request.retry_count, 1);
    assert_eq!(terminal.request.session_rotation_count, 0);
    server.verify().await;
    Ok(())
}

#[tokio::test]
async fn fixed_rotate_identity_changes_session_and_increments_rotation_count()
-> Result<(), Box<dyn std::error::Error>> {
    let server = MockServer::start().await;
    Mock::given(path("/challenge"))
        .respond_with(ChallengeOnceResponder::default())
        .expect(2)
        .mount(&server)
        .await;
    let attempt_sessions = Arc::new(Mutex::new(Vec::new()));
    let kind = HttpKind::builder()
        .detect_anti_bot_default()
        .pre_navigation_hook({
            let attempt_sessions = Arc::clone(&attempt_sessions);
            move |ctx| {
                let attempt_sessions = Arc::clone(&attempt_sessions);
                let session_id = ctx
                    .session
                    .expect("sessions are enabled for this test")
                    .id()
                    .clone();
                Box::pin(async move {
                    attempt_sessions
                        .lock()
                        .expect("sessions mutex poisoned")
                        .push(session_id);
                    Ok(())
                })
            }
        })
        .build()?;
    let crawler = Crawler::builder(kind)
        .block_policy(FixedBlockPolicy::new(BlockAction::RotateIdentity))
        .max_session_rotations(1)
        .request_handler(|_: HttpContext| async { Ok(()) })
        .storage_client(Arc::new(MemoryStorageClient::new()))
        .build()
        .await?;
    let mut results = crawler.results();

    let stats = crawler.run([url(&server, "/challenge")]).await?;
    let terminal = results.recv().await?;

    let attempt_sessions = attempt_sessions
        .lock()
        .expect("sessions mutex poisoned")
        .clone();
    assert_eq!(attempt_sessions.len(), 2);
    assert_ne!(attempt_sessions[0], attempt_sessions[1]);
    assert_eq!(stats.requests_finished, 1);
    assert_eq!(stats.requests_retries, 1);
    assert_eq!(terminal.request.retry_count, 0);
    assert_eq!(terminal.request.session_rotation_count, 1);
    server.verify().await;
    Ok(())
}

#[tokio::test]
async fn fixed_rotate_proxy_changes_endpoint_without_changing_session()
-> Result<(), Box<dyn std::error::Error>> {
    let first_proxy = MockServer::start().await;
    let second_proxy = MockServer::start().await;
    let responder = ChallengeOnceResponder::default();
    Mock::given(any())
        .respond_with(responder.clone())
        .mount(&first_proxy)
        .await;
    Mock::given(any())
        .respond_with(responder)
        .mount(&second_proxy)
        .await;
    let attempt_sessions = Arc::new(Mutex::new(Vec::new()));
    let kind = HttpKind::builder()
        .proxy(ProxyConfiguration::round_robin([
            Url::parse(&first_proxy.uri())?,
            Url::parse(&second_proxy.uri())?,
        ]))
        .detect_anti_bot_default()
        .pre_navigation_hook({
            let attempt_sessions = Arc::clone(&attempt_sessions);
            move |ctx| {
                let attempt_sessions = Arc::clone(&attempt_sessions);
                let session_id = ctx
                    .session
                    .expect("sessions are enabled for this test")
                    .id()
                    .clone();
                Box::pin(async move {
                    attempt_sessions
                        .lock()
                        .expect("sessions mutex poisoned")
                        .push(session_id);
                    Ok(())
                })
            }
        })
        .build()?;
    let crawler = Crawler::builder(kind)
        .block_policy(FixedBlockPolicy::new(BlockAction::RotateProxy))
        .max_request_retries(1)
        .request_handler(|_: HttpContext| async { Ok(()) })
        .storage_client(Arc::new(MemoryStorageClient::new()))
        .build()
        .await?;
    let mut results = crawler.results();

    let stats = crawler.run(["http://origin.invalid/rotate-proxy"]).await?;
    let terminal = results.recv().await?;

    let attempt_sessions = attempt_sessions
        .lock()
        .expect("sessions mutex poisoned")
        .clone();
    assert_eq!(attempt_sessions.len(), 2);
    assert_eq!(attempt_sessions[0], attempt_sessions[1]);
    assert_eq!(
        first_proxy
            .received_requests()
            .await
            .expect("request recording is enabled")
            .len(),
        1
    );
    assert_eq!(
        second_proxy
            .received_requests()
            .await
            .expect("request recording is enabled")
            .len(),
        1
    );
    assert_eq!(stats.requests_finished, 1);
    assert_eq!(terminal.request.retry_count, 1);
    assert_eq!(terminal.request.session_rotation_count, 0);
    Ok(())
}

#[tokio::test]
async fn handler_feedback_escalates_without_false_probe_recovery()
-> Result<(), Box<dyn std::error::Error>> {
    let low_tier = Url::parse("http://tier-zero.invalid:4101")?;
    let high_tier = Url::parse("http://tier-one.invalid:4102")?;
    let handler_attempt = Arc::new(AtomicUsize::new(0));
    let selected_proxies = Arc::new(Mutex::new(Vec::new()));
    let kind = HttpKind::builder()
        .http_client(Arc::new(StaticOkClient))
        .disable_sessions()
        .proxy(ProxyConfiguration::tiered_with_options(
            vec![vec![Some(low_tier.clone())], vec![Some(high_tier.clone())]],
            TieredProxyOptions::new().probe_after_successes(1),
        ))
        .build()?;
    let crawler = Crawler::builder(kind)
        .max_concurrency(1)
        .max_request_retries(0)
        .request_handler({
            let handler_attempt = Arc::clone(&handler_attempt);
            let selected_proxies = Arc::clone(&selected_proxies);
            move |ctx: HttpContext| {
                let handler_attempt = Arc::clone(&handler_attempt);
                let selected_proxies = Arc::clone(&selected_proxies);
                async move {
                    let attempt = handler_attempt.fetch_add(1, Ordering::SeqCst);
                    let proxy_info = ctx
                        .proxy_info
                        .clone()
                        .expect("each tier contains one proxy");
                    selected_proxies
                        .lock()
                        .expect("selected proxies mutex poisoned")
                        .push(proxy_info.url.clone());

                    let action = match attempt {
                        0 | 4 => Some(BlockAction::RotateProxy),
                        2 => Some(BlockAction::Fail),
                        _ => None,
                    };
                    if let Some(action) = action {
                        let detection = BlockDetection::new(
                            BlockKind::Custom("handler challenge".into()),
                            Some(AntiBotTech::Custom("handler detector".into())),
                        );
                        return Err(CrawlError::blocked(
                            BlockFailure::new(detection, action, BlockExecution::Http)
                                .with_status(ctx.response.status)
                                .with_proxy_info(proxy_info),
                        ));
                    }
                    Ok(())
                }
            }
        })
        .storage_client(Arc::new(MemoryStorageClient::new()))
        .build()
        .await?;

    let stats = crawler
        .run([
            "http://origin.invalid/step-1",
            "http://origin.invalid/step-2",
            "http://origin.invalid/step-3",
            "http://origin.invalid/step-4",
            "http://origin.invalid/step-5",
            "http://origin.invalid/step-6",
        ])
        .await?;

    assert_eq!(stats.requests_finished, 3);
    assert_eq!(stats.requests_failed, 3);
    assert_eq!(stats.requests_retries, 0);
    assert_eq!(handler_attempt.load(Ordering::SeqCst), 6);
    assert_eq!(
        *selected_proxies
            .lock()
            .expect("selected proxies mutex poisoned"),
        vec![
            low_tier.clone(),
            high_tier.clone(),
            low_tier.clone(),
            high_tier.clone(),
            low_tier,
            high_tier,
        ]
    );
    Ok(())
}

#[tokio::test]
async fn unavailable_handler_proxy_mitigation_preserves_terminal_block_failure()
-> Result<(), Box<dyn std::error::Error>> {
    let only_proxy = Url::parse("http://only-tier.invalid:4101")?;
    let handler_attempts = Arc::new(AtomicUsize::new(0));
    let terminal_failure = Arc::new(Mutex::new(None::<BlockFailure>));
    let kind = HttpKind::builder()
        .http_client(Arc::new(StaticOkClient))
        .disable_sessions()
        .proxy(ProxyConfiguration::tiered_with_options(
            vec![vec![Some(only_proxy)]],
            TieredProxyOptions::new().exhaustion_policy(ProxyExhaustionPolicy::MarkExhausted),
        ))
        .build()?;
    let crawler = Crawler::builder(kind)
        .max_request_retries(3)
        .request_handler({
            let handler_attempts = Arc::clone(&handler_attempts);
            move |ctx: HttpContext| {
                let handler_attempts = Arc::clone(&handler_attempts);
                async move {
                    handler_attempts.fetch_add(1, Ordering::SeqCst);
                    Err(CrawlError::blocked(
                        BlockFailure::new(
                            BlockDetection::new(
                                BlockKind::Custom("handler challenge".into()),
                                None,
                            ),
                            BlockAction::RotateProxy,
                            BlockExecution::Http,
                        )
                        .with_status(ctx.response.status)
                        .with_proxy_info(
                            ctx.proxy_info
                                .expect("the configured proxy should be selected"),
                        ),
                    ))
                }
            }
        })
        .failed_request_handler({
            let terminal_failure = Arc::clone(&terminal_failure);
            move |ctx: FailedRequestContext| {
                let terminal_failure = Arc::clone(&terminal_failure);
                async move {
                    *terminal_failure
                        .lock()
                        .expect("terminal failure mutex poisoned") =
                        ctx.error.block_failure().cloned();
                    Ok(())
                }
            }
        })
        .storage_client(Arc::new(MemoryStorageClient::new()))
        .build()
        .await?;

    let stats = crawler.run(["http://origin.invalid/unavailable"]).await?;

    assert_eq!(handler_attempts.load(Ordering::SeqCst), 1);
    assert_eq!(stats.requests_failed, 1);
    assert_eq!(stats.requests_retries, 0);
    let terminal_failure = terminal_failure
        .lock()
        .expect("terminal failure mutex poisoned");
    let terminal_failure = terminal_failure
        .as_ref()
        .expect("typed block failure should remain terminal");
    assert_eq!(terminal_failure.action, BlockAction::RotateProxy);
    assert!(terminal_failure.mitigation_exhausted());
    Ok(())
}

#[tokio::test]
async fn default_policy_rotates_proxy_after_proxy_transport_failure()
-> Result<(), Box<dyn std::error::Error>> {
    let first_proxy = Url::parse("http://proxy-one.invalid:4101")?;
    let second_proxy = Url::parse("http://proxy-two.invalid:4102")?;
    let attempted_proxies = Arc::new(Mutex::new(Vec::new()));
    let attempt_sessions = Arc::new(Mutex::new(Vec::new()));
    let kind = HttpKind::builder()
        .http_client(Arc::new(ProxyFailOnceClient {
            attempted_proxies: Arc::clone(&attempted_proxies),
        }))
        .proxy(ProxyConfiguration::round_robin([
            first_proxy.clone(),
            second_proxy.clone(),
        ]))
        .pre_navigation_hook({
            let attempt_sessions = Arc::clone(&attempt_sessions);
            move |ctx| {
                let attempt_sessions = Arc::clone(&attempt_sessions);
                let session_id = ctx
                    .session
                    .expect("sessions are enabled for this test")
                    .id()
                    .clone();
                Box::pin(async move {
                    attempt_sessions
                        .lock()
                        .expect("sessions mutex poisoned")
                        .push(session_id);
                    Ok(())
                })
            }
        })
        .build()?;
    let crawler = Crawler::builder(kind)
        .block_policy(DefaultBlockPolicy)
        .max_request_retries(1)
        .request_handler(|_: HttpContext| async { Ok(()) })
        .storage_client(Arc::new(MemoryStorageClient::new()))
        .build()
        .await?;
    let mut results = crawler.results();

    let stats = crawler.run(["http://origin.invalid/proxy-failure"]).await?;
    let terminal = results.recv().await?;

    let attempt_sessions = attempt_sessions
        .lock()
        .expect("sessions mutex poisoned")
        .clone();
    let attempted_proxies = attempted_proxies
        .lock()
        .expect("attempted proxies mutex poisoned")
        .clone();
    assert_eq!(attempt_sessions.len(), 2);
    assert_eq!(attempt_sessions[0], attempt_sessions[1]);
    assert_eq!(attempted_proxies.len(), 2);
    assert_ne!(attempted_proxies[0], attempted_proxies[1]);
    assert!(attempted_proxies.iter().all(Option::is_some));
    assert!(
        attempted_proxies
            .iter()
            .flatten()
            .all(|proxy| proxy == &first_proxy || proxy == &second_proxy)
    );
    assert_eq!(stats.requests_finished, 1);
    assert_eq!(stats.requests_retries, 1);
    assert_eq!(terminal.request.retry_count, 1);
    assert_eq!(terminal.request.session_rotation_count, 0);
    Ok(())
}

#[tokio::test]
async fn proxy_transport_block_evidence_preserves_client_diagnostic()
-> Result<(), Box<dyn std::error::Error>> {
    let proxy = Url::parse("http://proxy.invalid:4101")?;
    let attempted_proxies = Arc::new(Mutex::new(Vec::new()));
    let terminal_failure = Arc::new(Mutex::new(None::<BlockFailure>));
    let kind = HttpKind::builder()
        .http_client(Arc::new(ProxyFailOnceClient {
            attempted_proxies: Arc::clone(&attempted_proxies),
        }))
        .disable_sessions()
        .proxy(ProxyConfiguration::round_robin([proxy]))
        .build()?;
    let crawler = Crawler::builder(kind)
        .block_policy(DefaultBlockPolicy)
        .max_request_retries(0)
        .request_handler(|_: HttpContext| async { Ok(()) })
        .failed_request_handler({
            let terminal_failure = Arc::clone(&terminal_failure);
            move |ctx: FailedRequestContext| {
                let terminal_failure = Arc::clone(&terminal_failure);
                async move {
                    *terminal_failure
                        .lock()
                        .expect("terminal failure mutex poisoned") =
                        ctx.error.block_failure().cloned();
                    Ok(())
                }
            }
        })
        .storage_client(Arc::new(MemoryStorageClient::new()))
        .build()
        .await?;

    let stats = crawler.run(["http://origin.invalid/transport"]).await?;

    assert_eq!(stats.requests_failed, 1);
    assert_eq!(stats.requests_retries, 0);
    let terminal_failure = terminal_failure
        .lock()
        .expect("terminal failure mutex poisoned");
    let terminal_failure = terminal_failure
        .as_ref()
        .expect("managed transport failure should remain typed");
    assert!(terminal_failure.detection.evidence.iter().any(|evidence| {
        matches!(evidence, BlockEvidence::Custom(message) if message.contains("deterministic proxy connection failure"))
    }));
    Ok(())
}

#[tokio::test]
async fn fixed_fail_preserves_block_metadata_without_retry()
-> Result<(), Box<dyn std::error::Error>> {
    const CHALLENGE_BODY: &str = "<html><title>Just a moment...</title></html>";

    let server = MockServer::start().await;
    Mock::given(path("/challenge"))
        .respond_with(ResponseTemplate::new(403).set_body_raw(CHALLENGE_BODY, "text/html"))
        .expect(1)
        .mount(&server)
        .await;
    let captured = Arc::new(Mutex::new(None::<(BlockFailure, u32, u32)>));
    let crawler = Crawler::builder(HttpKind::builder().detect_anti_bot_default().build()?)
        .block_policy(FixedBlockPolicy::new(BlockAction::Fail))
        .request_handler(|_: HttpContext| async { Ok(()) })
        .failed_request_handler({
            let captured = Arc::clone(&captured);
            move |ctx: FailedRequestContext| {
                let captured = Arc::clone(&captured);
                async move {
                    if let Some(failure) = ctx.error.block_failure() {
                        *captured.lock().expect("captured mutex poisoned") = Some((
                            failure.clone(),
                            ctx.request.retry_count,
                            ctx.request.session_rotation_count,
                        ));
                    }
                    Ok(())
                }
            }
        })
        .storage_client(Arc::new(MemoryStorageClient::new()))
        .build()
        .await?;

    let stats = crawler.run([url(&server, "/challenge")]).await?;

    let (failure, retry_count, rotation_count) = captured
        .lock()
        .expect("captured mutex poisoned")
        .clone()
        .expect("CrawlError::Blocked should reach the failed-request handler");
    assert_eq!(failure.action, BlockAction::Fail);
    assert_eq!(failure.status, Some(StatusCode::FORBIDDEN));
    assert!(failure.session_id.is_some());
    assert!(failure.proxy_info.is_none());
    assert_eq!(failure.response_bytes, Some(CHALLENGE_BODY.len()));
    assert_eq!(failure.execution, BlockExecution::Http);
    assert_eq!(failure.detection.kind, BlockKind::Challenge);
    assert_eq!(failure.detection.technology, Some(AntiBotTech::Cloudflare));
    assert_eq!(failure.detection.confidence, DetectionConfidence::Strong);
    assert!(failure.detection.evidence.iter().any(|evidence| {
        matches!(evidence, BlockEvidence::BodyMarker(marker) if marker == "just a moment")
    }));
    assert_eq!(retry_count, 0);
    assert_eq!(rotation_count, 0);
    assert_eq!(stats.requests_failed, 1);
    assert_eq!(stats.requests_retries, 0);
    server.verify().await;
    Ok(())
}

#[tokio::test]
async fn generated_headers_use_browser_user_agent_and_companion_headers()
-> Result<(), Box<dyn std::error::Error>> {
    let server = MockServer::start().await;
    Mock::given(path("/headers"))
        .respond_with(ResponseTemplate::new(200))
        .expect(1)
        .mount(&server)
        .await;
    let crawler = Crawler::builder(HttpKind::builder().header_generator(true).build()?)
        .request_handler(|_: HttpContext| async { Ok(()) })
        .storage_client(Arc::new(MemoryStorageClient::new()))
        .build()
        .await?;

    let stats = crawler.run([url(&server, "/headers")]).await?;

    assert_eq!(stats.requests_finished, 1);
    let requests = server
        .received_requests()
        .await
        .expect("wiremock should retain received requests");
    let request = requests
        .iter()
        .find(|request| request.url.path() == "/headers")
        .expect("header probe should reach the server");
    let user_agent = request
        .headers
        .get(http::header::USER_AGENT)
        .expect("generated profile must include User-Agent")
        .to_str()?;
    assert!(user_agent.starts_with("Mozilla/5.0"));
    assert!(!user_agent.to_ascii_lowercase().contains("millipede"));
    for name in [
        "accept-language",
        "sec-fetch-dest",
        "sec-fetch-mode",
        "upgrade-insecure-requests",
    ] {
        assert!(
            request.headers.contains_key(name),
            "generated browser profile should include {name}"
        );
    }
    server.verify().await;
    Ok(())
}

#[tokio::test]
async fn default_off_leaves_challenge_to_status_classification()
-> Result<(), Box<dyn std::error::Error>> {
    let server = MockServer::start().await;
    Mock::given(path("/challenge"))
        .respond_with(
            ResponseTemplate::new(403)
                .set_body_raw("<html><title>Just a moment...</title></html>", "text/html"),
        )
        .mount(&server)
        .await;
    let terminal_error = Arc::new(Mutex::new(String::new()));
    let crawler = Crawler::builder(HttpKind::builder().build()?)
        .max_request_retries(0)
        .max_session_rotations(0)
        .request_handler(|_: HttpContext| async { Ok(()) })
        .failed_request_handler({
            let terminal_error = Arc::clone(&terminal_error);
            move |ctx: FailedRequestContext| {
                let terminal_error = Arc::clone(&terminal_error);
                async move {
                    *terminal_error.lock().expect("error mutex poisoned") = ctx.error.to_string();
                    Ok(())
                }
            }
        })
        .storage_client(Arc::new(MemoryStorageClient::new()))
        .build()
        .await?;

    let stats = crawler.run([url(&server, "/challenge")]).await?;

    assert_eq!(stats.requests_failed, 1);
    assert!(
        !terminal_error
            .lock()
            .expect("error mutex poisoned")
            .contains("anti-bot detected")
    );
    Ok(())
}

#[tokio::test]
async fn ordinary_body_not_flagged() -> Result<(), Box<dyn std::error::Error>> {
    let server = MockServer::start().await;
    Mock::given(path("/ordinary"))
        .respond_with(ResponseTemplate::new(200).set_body_raw("<html>hello</html>", "text/html"))
        .mount(&server)
        .await;
    let crawler = Crawler::builder(HttpKind::builder().detect_anti_bot_default().build()?)
        .request_handler(|_: HttpContext| async { Ok(()) })
        .storage_client(Arc::new(MemoryStorageClient::new()))
        .build()
        .await?;

    let stats = crawler.run([url(&server, "/ordinary")]).await?;

    assert_eq!(stats.requests_finished, 1);
    assert_eq!(stats.requests_failed, 0);
    Ok(())
}

#[tokio::test]
async fn pre_navigation_hook_mutates_headers() -> Result<(), Box<dyn std::error::Error>> {
    let server = MockServer::start().await;
    Mock::given(path("/hook"))
        .and(header("x-millipede-hook", "pre"))
        .respond_with(ResponseTemplate::new(200))
        .expect(1)
        .mount(&server)
        .await;
    let kind = HttpKind::builder()
        .pre_navigation_hook(|ctx| {
            ctx.http_request.headers.insert(
                http::HeaderName::from_static("x-millipede-hook"),
                http::HeaderValue::from_static("pre"),
            );
            Box::pin(async { Ok(()) })
        })
        .build()?;
    let crawler = Crawler::builder(kind)
        .request_handler(|_: HttpContext| async { Ok(()) })
        .storage_client(Arc::new(MemoryStorageClient::new()))
        .build()
        .await?;

    let stats = crawler.run([url(&server, "/hook")]).await?;

    assert_eq!(stats.requests_finished, 1);
    server.verify().await;
    Ok(())
}

#[tokio::test]
async fn http_context_proxy_feedback_is_one_shot() -> Result<(), Box<dyn std::error::Error>> {
    let feedback = Arc::new(Mutex::new(None));
    let kind = HttpKind::builder()
        .http_client(Arc::new(StaticOkClient))
        .disable_sessions()
        .proxy(ProxyConfiguration::round_robin([Url::parse(
            "http://managed-proxy.invalid:4101",
        )?]))
        .build()?;
    let crawler = Crawler::builder(kind)
        .request_handler({
            let feedback = Arc::clone(&feedback);
            move |ctx: HttpContext| {
                let feedback = Arc::clone(&feedback);
                async move {
                    let first = ctx.abandon_proxy_selection();
                    let second =
                        ctx.report_proxy_outcome(millipede_core::proxy::ProxyOutcome::Success);
                    *feedback.lock().expect("feedback mutex poisoned") = Some((first, second));
                    Ok(())
                }
            }
        })
        .storage_client(Arc::new(MemoryStorageClient::new()))
        .build()
        .await?;

    let stats = crawler.run(["http://origin.invalid/one-shot"]).await?;

    assert_eq!(stats.requests_finished, 1);
    assert_eq!(
        *feedback.lock().expect("feedback mutex poisoned"),
        Some((
            Some(ProxyFeedbackResult::Recorded),
            Some(ProxyFeedbackResult::Duplicate),
        ))
    );
    Ok(())
}

#[tokio::test]
async fn rotate_proxy_without_a_managed_route_is_terminal() -> Result<(), Box<dyn std::error::Error>>
{
    let handler_attempts = Arc::new(AtomicUsize::new(0));
    let terminal = Arc::new(Mutex::new(false));
    let kind = HttpKind::builder()
        .http_client(Arc::new(StaticOkClient))
        .disable_sessions()
        .build()?;
    let crawler = Crawler::builder(kind)
        .max_request_retries(3)
        .request_handler({
            let handler_attempts = Arc::clone(&handler_attempts);
            move |_: HttpContext| {
                let handler_attempts = Arc::clone(&handler_attempts);
                async move {
                    handler_attempts.fetch_add(1, Ordering::SeqCst);
                    Err(CrawlError::blocked(BlockFailure::new(
                        BlockDetection::new(BlockKind::Challenge, None),
                        BlockAction::RotateProxy,
                        BlockExecution::Http,
                    )))
                }
            }
        })
        .failed_request_handler({
            let terminal = Arc::clone(&terminal);
            move |ctx: FailedRequestContext| {
                let terminal = Arc::clone(&terminal);
                async move {
                    *terminal.lock().expect("terminal mutex poisoned") = ctx
                        .error
                        .block_failure()
                        .is_some_and(BlockFailure::mitigation_exhausted);
                    Ok(())
                }
            }
        })
        .storage_client(Arc::new(MemoryStorageClient::new()))
        .build()
        .await?;

    let stats = crawler.run(["http://origin.invalid/no-route"]).await?;

    assert_eq!(handler_attempts.load(Ordering::SeqCst), 1);
    assert_eq!(stats.requests_retries, 0);
    assert_eq!(stats.requests_failed, 1);
    assert!(*terminal.lock().expect("terminal mutex poisoned"));
    Ok(())
}

#[tokio::test]
async fn pre_navigation_rotate_proxy_without_a_managed_route_is_terminal()
-> Result<(), Box<dyn std::error::Error>> {
    let hook_attempts = Arc::new(AtomicUsize::new(0));
    let terminal = Arc::new(Mutex::new(false));
    let client = RecordingRouteClient::default();
    let kind = HttpKind::builder()
        .http_client(Arc::new(client.clone()))
        .disable_sessions()
        .pre_navigation_hook({
            let hook_attempts = Arc::clone(&hook_attempts);
            move |_| {
                hook_attempts.fetch_add(1, Ordering::SeqCst);
                Box::pin(async {
                    Err(CrawlError::blocked(BlockFailure::new(
                        BlockDetection::new(BlockKind::Challenge, None),
                        BlockAction::RotateProxy,
                        BlockExecution::Http,
                    )))
                })
            }
        })
        .build()?;
    let crawler = Crawler::builder(kind)
        .max_request_retries(3)
        .request_handler(|_: HttpContext| async { Ok(()) })
        .failed_request_handler({
            let terminal = Arc::clone(&terminal);
            move |ctx: FailedRequestContext| {
                let terminal = Arc::clone(&terminal);
                async move {
                    *terminal.lock().expect("terminal mutex poisoned") = ctx
                        .error
                        .block_failure()
                        .is_some_and(BlockFailure::mitigation_exhausted);
                    Ok(())
                }
            }
        })
        .storage_client(Arc::new(MemoryStorageClient::new()))
        .build()
        .await?;

    let stats = crawler.run(["http://origin.invalid/pre-hook"]).await?;

    assert_eq!(hook_attempts.load(Ordering::SeqCst), 1);
    assert_eq!(stats.requests_retries, 0);
    assert_eq!(stats.requests_failed, 1);
    assert!(
        client
            .routes
            .lock()
            .expect("routes mutex poisoned")
            .is_empty()
    );
    assert!(*terminal.lock().expect("terminal mutex poisoned"));
    Ok(())
}

#[tokio::test]
async fn pre_navigation_rotate_identity_retires_the_exact_http_session()
-> Result<(), Box<dyn std::error::Error>> {
    let sessions = Arc::new(Mutex::new(Vec::new()));
    let kind = HttpKind::builder()
        .http_client(Arc::new(StaticOkClient))
        .session_pool(SessionPoolOptions::default().with_max_pool_size(1))
        .pre_navigation_hook({
            let sessions = Arc::clone(&sessions);
            move |ctx| {
                let session_id = ctx.session.expect("sessions are enabled").id().clone();
                let first = {
                    let mut sessions = sessions.lock().expect("sessions mutex poisoned");
                    sessions.push(session_id);
                    sessions.len() == 1
                };
                Box::pin(async move {
                    if first {
                        Err(CrawlError::blocked(BlockFailure::new(
                            BlockDetection::new(BlockKind::Challenge, None),
                            BlockAction::RotateIdentity,
                            BlockExecution::Http,
                        )))
                    } else {
                        Ok(())
                    }
                })
            }
        })
        .build()?;
    let crawler = Crawler::builder(kind)
        .max_session_rotations(1)
        .request_handler(|_: HttpContext| async { Ok(()) })
        .storage_client(Arc::new(MemoryStorageClient::new()))
        .build()
        .await?;

    let stats = crawler
        .run(["http://origin.invalid/pre-hook-identity"])
        .await?;

    let sessions = sessions.lock().expect("sessions mutex poisoned");
    assert_eq!(sessions.len(), 2);
    assert_ne!(sessions[0], sessions[1]);
    assert_eq!(stats.requests_retries, 1);
    assert_eq!(stats.requests_finished, 1);
    Ok(())
}

#[tokio::test]
async fn handler_rotate_identity_uses_observed_http_session_when_failure_metadata_is_bare()
-> Result<(), Box<dyn std::error::Error>> {
    let sessions = Arc::new(Mutex::new(Vec::new()));
    let kind = HttpKind::builder()
        .http_client(Arc::new(StaticOkClient))
        .session_pool(SessionPoolOptions::default().with_max_pool_size(1))
        .build()?;
    let crawler = Crawler::builder(kind)
        .max_session_rotations(1)
        .request_handler({
            let sessions = Arc::clone(&sessions);
            move |ctx: HttpContext| {
                let sessions = Arc::clone(&sessions);
                async move {
                    let first = {
                        let mut sessions = sessions.lock().expect("sessions mutex poisoned");
                        sessions.push(
                            ctx.session
                                .as_ref()
                                .expect("sessions are enabled")
                                .id()
                                .clone(),
                        );
                        sessions.len() == 1
                    };
                    if first {
                        Err(CrawlError::blocked(BlockFailure::new(
                            BlockDetection::new(BlockKind::Challenge, None),
                            BlockAction::RotateIdentity,
                            BlockExecution::Http,
                        )))
                    } else {
                        Ok(())
                    }
                }
            }
        })
        .storage_client(Arc::new(MemoryStorageClient::new()))
        .build()
        .await?;

    let stats = crawler
        .run(["http://origin.invalid/handler-identity"])
        .await?;

    let sessions = sessions.lock().expect("sessions mutex poisoned");
    assert_eq!(sessions.len(), 2);
    assert_ne!(sessions[0], sessions[1]);
    assert_eq!(stats.requests_retries, 1);
    assert_eq!(stats.requests_finished, 1);
    Ok(())
}

#[tokio::test]
async fn managed_proxy_selection_rejects_hook_route_mutation_but_unmanaged_routes_remain_mutable()
-> Result<(), Box<dyn std::error::Error>> {
    let managed_proxy = Url::parse("http://managed-proxy.invalid:4101")?;
    for mutate_proxy in [false, true] {
        let client = RecordingRouteClient::default();
        let kind = HttpKind::builder()
            .http_client(Arc::new(client.clone()))
            .disable_sessions()
            .proxy(ProxyConfiguration::round_robin([managed_proxy.clone()]))
            .pre_navigation_hook(move |ctx| {
                if mutate_proxy {
                    ctx.http_request.proxy = Some(
                        Url::parse("http://hook-proxy.invalid:4201")
                            .expect("hook proxy URL must parse"),
                    );
                } else {
                    ctx.http_request.url = Url::parse("http://other-origin.invalid/rewritten")
                        .expect("hook target URL must parse");
                }
                Box::pin(async { Ok(()) })
            })
            .build()?;
        let crawler = Crawler::builder(kind)
            .max_request_retries(0)
            .request_handler(|_: HttpContext| async { Ok(()) })
            .storage_client(Arc::new(MemoryStorageClient::new()))
            .build()
            .await?;

        let stats = crawler.run(["http://origin.invalid/managed-route"]).await?;
        assert_eq!(stats.requests_failed, 1);
        assert!(
            client
                .routes
                .lock()
                .expect("routes mutex poisoned")
                .is_empty()
        );
    }

    let unmanaged = RecordingRouteClient::default();
    let rewritten_url = Url::parse("http://other-origin.invalid/rewritten")?;
    let hook_proxy = Url::parse("http://hook-proxy.invalid:4201")?;
    let kind = HttpKind::builder()
        .http_client(Arc::new(unmanaged.clone()))
        .disable_sessions()
        .pre_navigation_hook({
            let rewritten_url = rewritten_url.clone();
            let hook_proxy = hook_proxy.clone();
            move |ctx| {
                ctx.http_request.url = rewritten_url.clone();
                ctx.http_request.proxy = Some(hook_proxy.clone());
                Box::pin(async { Ok(()) })
            }
        })
        .build()?;
    let crawler = Crawler::builder(kind)
        .request_handler(|_: HttpContext| async { Ok(()) })
        .storage_client(Arc::new(MemoryStorageClient::new()))
        .build()
        .await?;

    let stats = crawler
        .run(["http://origin.invalid/unmanaged-route"])
        .await?;
    assert_eq!(stats.requests_finished, 1);
    assert_eq!(
        *unmanaged.routes.lock().expect("routes mutex poisoned"),
        vec![(rewritten_url, Some(hook_proxy))]
    );
    Ok(())
}

#[tokio::test]
async fn navigation_hooks_run_in_order_and_errors_short_circuit() -> anyhow::Result<()> {
    let calls = Arc::new(Mutex::new(Vec::new()));
    let kind = HttpKind::builder()
        .http_client(Arc::new(StaticOkClient))
        .pre_navigation_hook({
            let calls = Arc::clone(&calls);
            move |_| {
                let calls = Arc::clone(&calls);
                Box::pin(async move {
                    calls.lock().expect("calls mutex poisoned").push("pre-1");
                    Ok(())
                })
            }
        })
        .pre_navigation_hook({
            let calls = Arc::clone(&calls);
            move |_| {
                let calls = Arc::clone(&calls);
                Box::pin(async move {
                    calls.lock().expect("calls mutex poisoned").push("pre-2");
                    Ok(())
                })
            }
        })
        .post_navigation_hook({
            let calls = Arc::clone(&calls);
            move |_| {
                let calls = Arc::clone(&calls);
                Box::pin(async move {
                    calls.lock().expect("calls mutex poisoned").push("post-1");
                    Ok(())
                })
            }
        })
        .post_navigation_hook({
            let calls = Arc::clone(&calls);
            move |_| {
                let calls = Arc::clone(&calls);
                Box::pin(async move {
                    calls.lock().expect("calls mutex poisoned").push("post-2");
                    Err(CrawlError::non_retryable(anyhow::anyhow!(
                        "stop navigation hooks"
                    )))
                })
            }
        })
        .post_navigation_hook({
            let calls = Arc::clone(&calls);
            move |_| {
                let calls = Arc::clone(&calls);
                Box::pin(async move {
                    calls.lock().expect("calls mutex poisoned").push("post-3");
                    Ok(())
                })
            }
        })
        .build()?;
    let crawler = Crawler::builder(kind)
        .max_request_retries(0)
        .request_handler({
            let calls = Arc::clone(&calls);
            move |_: HttpContext| {
                let calls = Arc::clone(&calls);
                async move {
                    calls.lock().expect("calls mutex poisoned").push("handler");
                    Ok(())
                }
            }
        })
        .storage_client(Arc::new(MemoryStorageClient::new()))
        .build()
        .await?;

    let stats = crawler.run(["https://example.test/hooks"]).await?;

    assert_eq!(stats.requests_failed, 1);
    assert_eq!(
        *calls.lock().expect("calls mutex poisoned"),
        vec!["pre-1", "pre-2", "post-1", "post-2"]
    );
    Ok(())
}

#[tokio::test]
async fn post_navigation_hook_error_short_circuits() -> Result<(), Box<dyn std::error::Error>> {
    let server = MockServer::start().await;
    Mock::given(path("/hook"))
        .respond_with(ResponseTemplate::new(200))
        .mount(&server)
        .await;
    let failed = Arc::new(Mutex::new(false));
    let kind = HttpKind::builder()
        .post_navigation_hook(|_| {
            Box::pin(async { Err(CrawlError::non_retryable(anyhow::anyhow!("post hook"))) })
        })
        .build()?;
    let crawler = Crawler::builder(kind)
        .max_request_retries(0)
        .request_handler(|_: HttpContext| async { Ok(()) })
        .failed_request_handler({
            let failed = Arc::clone(&failed);
            move |_: FailedRequestContext| {
                let failed = Arc::clone(&failed);
                async move {
                    *failed.lock().expect("failed mutex poisoned") = true;
                    Ok(())
                }
            }
        })
        .storage_client(Arc::new(MemoryStorageClient::new()))
        .build()
        .await?;

    let stats = crawler.run([url(&server, "/hook")]).await?;

    assert_eq!(stats.requests_failed, 1);
    assert!(*failed.lock().expect("failed mutex poisoned"));
    Ok(())
}

#[tokio::test]
async fn typed_post_navigation_block_reports_exact_proxy_feedback()
-> Result<(), Box<dyn std::error::Error>> {
    let low_tier = Url::parse("http://post-hook-tier-zero.invalid:4101")?;
    let high_tier = Url::parse("http://post-hook-tier-one.invalid:4102")?;
    let hook_attempt = Arc::new(AtomicUsize::new(0));
    let selected_proxies = Arc::new(Mutex::new(Vec::new()));
    let kind = HttpKind::builder()
        .http_client(Arc::new(StaticOkClient))
        .disable_sessions()
        .proxy(ProxyConfiguration::tiered(vec![
            vec![Some(low_tier.clone())],
            vec![Some(high_tier.clone())],
        ]))
        .post_navigation_hook({
            let hook_attempt = Arc::clone(&hook_attempt);
            let selected_proxies = Arc::clone(&selected_proxies);
            move |ctx| {
                let attempt = hook_attempt.fetch_add(1, Ordering::SeqCst);
                let proxy_info = ctx.proxy.cloned().expect("each tier contains one proxy");
                selected_proxies
                    .lock()
                    .expect("selected proxies mutex poisoned")
                    .push(proxy_info.url.clone());
                Box::pin(async move {
                    if attempt == 0 {
                        return Err(CrawlError::blocked(
                            BlockFailure::new(
                                BlockDetection::new(
                                    BlockKind::Custom("post-hook challenge".into()),
                                    None,
                                ),
                                BlockAction::RotateProxy,
                                BlockExecution::Http,
                            )
                            .with_proxy_info(proxy_info),
                        ));
                    }
                    Ok(())
                })
            }
        })
        .build()?;
    let crawler = Crawler::builder(kind)
        .max_concurrency(1)
        .max_request_retries(0)
        .request_handler(|_: HttpContext| async { Ok(()) })
        .storage_client(Arc::new(MemoryStorageClient::new()))
        .build()
        .await?;

    let stats = crawler
        .run([
            "http://origin.invalid/post-hook-1",
            "http://origin.invalid/post-hook-2",
        ])
        .await?;

    assert_eq!(stats.requests_failed, 1);
    assert_eq!(stats.requests_finished, 1);
    assert_eq!(stats.requests_retries, 0);
    assert_eq!(
        *selected_proxies
            .lock()
            .expect("selected proxies mutex poisoned"),
        vec![low_tier, high_tier]
    );
    Ok(())
}

#[tokio::test]
async fn typed_post_navigation_rotate_identity_retires_attempt_session()
-> Result<(), Box<dyn std::error::Error>> {
    let hook_attempt = Arc::new(AtomicUsize::new(0));
    let attempt_sessions = Arc::new(Mutex::new(Vec::new()));
    let kind = HttpKind::builder()
        .http_client(Arc::new(StaticOkClient))
        .post_navigation_hook({
            let hook_attempt = Arc::clone(&hook_attempt);
            let attempt_sessions = Arc::clone(&attempt_sessions);
            move |ctx| {
                let attempt = hook_attempt.fetch_add(1, Ordering::SeqCst);
                let session_id = ctx
                    .session
                    .expect("sessions are enabled for this test")
                    .id()
                    .clone();
                attempt_sessions
                    .lock()
                    .expect("attempt sessions mutex poisoned")
                    .push(session_id);
                Box::pin(async move {
                    if attempt == 0 {
                        return Err(CrawlError::blocked(BlockFailure::new(
                            BlockDetection::new(
                                BlockKind::Custom("post-hook identity challenge".into()),
                                None,
                            ),
                            BlockAction::RotateIdentity,
                            BlockExecution::Http,
                        )));
                    }
                    Ok(())
                })
            }
        })
        .build()?;
    let crawler = Crawler::builder(kind)
        .max_concurrency(1)
        .max_session_rotations(0)
        .request_handler(|_: HttpContext| async { Ok(()) })
        .storage_client(Arc::new(MemoryStorageClient::new()))
        .build()
        .await?;

    let stats = crawler
        .run([
            "http://origin.invalid/post-hook-identity-1",
            "http://origin.invalid/post-hook-identity-2",
        ])
        .await?;

    assert_eq!(stats.requests_failed, 1);
    assert_eq!(stats.requests_finished, 1);
    let attempt_sessions = attempt_sessions
        .lock()
        .expect("attempt sessions mutex poisoned");
    assert_eq!(attempt_sessions.len(), 2);
    assert_ne!(attempt_sessions[0], attempt_sessions[1]);
    Ok(())
}

#[tokio::test]
async fn block_policy_distinguishes_managed_direct_from_unmanaged_http_routes()
-> Result<(), Box<dyn std::error::Error>> {
    let policy = RecordingRouteAvailabilityPolicy::default();

    for managed_direct in [true, false] {
        let builder = HttpKind::builder()
            .http_client(Arc::new(StaticOkClient))
            .disable_sessions()
            .detect_anti_bot(Arc::new(AlwaysBlockDetector));
        let kind = if managed_direct {
            builder
                .proxy(ProxyConfiguration::tiered(vec![vec![None]]))
                .build()?
        } else {
            builder.build()?
        };
        let crawler = Crawler::builder(kind)
            .block_policy(policy.clone())
            .max_request_retries(0)
            .request_handler(|_: HttpContext| async { Ok(()) })
            .storage_client(Arc::new(MemoryStorageClient::new()))
            .build()
            .await?;

        let stats = crawler
            .run([format!(
                "http://origin.invalid/{}",
                if managed_direct {
                    "managed"
                } else {
                    "unmanaged"
                }
            )])
            .await?;
        assert_eq!(stats.requests_failed, 1);
    }

    assert_eq!(
        *policy
            .observations
            .lock()
            .expect("policy observations mutex poisoned"),
        vec![(true, false), (false, false)]
    );
    Ok(())
}

#[tokio::test]
async fn factual_status_feedback_resets_http_recovery_without_escalating_tier()
-> Result<(), Box<dyn std::error::Error>> {
    let low = Url::parse("http://status-low.invalid:4101")?;
    let high = Url::parse("http://status-high.invalid:4102")?;
    let client = StatusFeedbackClient::default();
    let kind = HttpKind::builder()
        .http_client(Arc::new(client.clone()))
        .disable_sessions()
        .proxy(ProxyConfiguration::tiered_with_options(
            vec![vec![Some(low.clone())], vec![Some(high.clone())]],
            TieredProxyOptions::new().probe_after_successes(2),
        ))
        .build()?;
    let crawler = Crawler::builder(kind)
        .max_concurrency(1)
        .max_request_retries(0)
        .request_handler(|ctx: HttpContext| async move {
            if ctx.request.url.path() == "/seed" {
                return Err(CrawlError::blocked(BlockFailure::new(
                    BlockDetection::new(BlockKind::Challenge, None),
                    BlockAction::RotateProxy,
                    BlockExecution::Http,
                )));
            }
            Ok(())
        })
        .storage_client(Arc::new(MemoryStorageClient::new()))
        .build()
        .await?;

    let stats = crawler
        .run([
            "http://origin.invalid/seed",
            "http://origin.invalid/success-1",
            "http://origin.invalid/blocked",
            "http://origin.invalid/success-2",
            "http://origin.invalid/verify",
        ])
        .await?;

    assert_eq!(stats.requests_failed, 2);
    assert_eq!(stats.requests_finished, 3);
    assert_eq!(
        *client
            .attempted_proxies
            .lock()
            .expect("attempted proxies mutex poisoned"),
        vec![
            Some(low),
            Some(high.clone()),
            Some(high.clone()),
            Some(high.clone()),
            Some(high),
        ]
    );
    Ok(())
}

#[tokio::test]
async fn snapshot_errors_persists_body() -> Result<(), Box<dyn std::error::Error>> {
    let server = MockServer::start().await;
    Mock::given(path("/gone"))
        .respond_with(ResponseTemplate::new(200).set_body_raw("gone", "text/html"))
        .mount(&server)
        .await;
    let configuration = Configuration::builder().build()?;
    let default_kvs_id = configuration.default_key_value_store_id().to_owned();
    let storage = Arc::new(MemoryStorageClient::new());
    let request = Request::get(url(&server, "/gone")).build()?;
    let snapshot_key = format!("{}.body", ErrorSnapshotter::base_key(&request));
    let crawler = Crawler::builder(
        HttpKind::builder()
            .snapshot_errors_on_failure(true)
            .build()?,
    )
    .max_request_retries(0)
    .request_handler(|_: HttpContext| async {
        Err(CrawlError::non_retryable(anyhow::anyhow!("handler failed")))
    })
    .configuration(configuration)
    .storage_client(storage.clone())
    .build()
    .await?;

    let stats = crawler.run([request]).await?;
    assert_eq!(stats.requests_failed, 1);

    let kvs = storage.open_key_value_store(Some(&default_kvs_id)).await?;
    let snapshot = ErrorSnapshotter::new(kvs)
        .load(&snapshot_key)
        .await?
        .expect("body snapshot should exist");
    assert_eq!(snapshot.bytes.as_ref(), b"gone");
    assert_eq!(snapshot.content_type, "text/html");
    Ok(())
}
