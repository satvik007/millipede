#![allow(missing_docs)]

use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
    time::Duration,
};

use millipede_browser::{
    BrowserError, BrowserPage, BrowserProvider, BrowserResponse, DefaultPromotionDetector,
    GotoOptions, LaunchContext, ScreenshotOptions, SmartContext, SmartKind,
};
use millipede_core::{
    antibot::{
        BlockAction, BlockDetection, BlockExecution, BlockKind, BlockPolicy, BlockPolicyInput,
    },
    cookies::Cookie,
    crawler::Crawler,
    errors::{BlockFailure, CrawlError},
    http_client::{HttpClient, HttpClientError, HttpRequest, HttpResponse, StreamingResponse},
    proxy::{ProxyConfiguration, TieredProxyOptions},
    session::{SessionConfig, SessionPoolOptions},
    storage::StorageClient,
};
use millipede_html::HtmlKind;
use millipede_storage_memory::MemoryStorageClient;
use wiremock::{
    Mock, MockServer, ResponseTemplate,
    matchers::{method, path},
};

const STATIC_HTML: &str = "<html><body><p>This is a long contentful static page with substantially more than forty visible characters.</p></body></html>";
const SHELL_HTML: &str = "<html><body><script src=\"/app.js\"></script></body></html>";

#[derive(Default)]
struct FakeStats {
    launches: usize,
    pages_created: u64,
    gotos: Vec<(u64, String)>,
    set_cookie_calls: Vec<(u64, Vec<Cookie>)>,
    fail_navigation: bool,
}

#[derive(Clone, Default)]
struct FakeProvider {
    stats: Arc<Mutex<FakeStats>>,
}

struct FakeBrowser;

struct ShellCookieClient;

#[derive(Clone, Default)]
struct TierFeedbackClient {
    proxies: Arc<Mutex<Vec<Option<url::Url>>>>,
}

#[derive(Debug, Clone)]
struct RecordingPromotionPolicy {
    http_session: Arc<Mutex<Option<millipede_core::session::SessionId>>>,
}

#[derive(Debug, Clone, Copy)]
struct FixedBlockPolicy(BlockAction);

impl BlockPolicy for FixedBlockPolicy {
    fn decide(&self, _input: &BlockPolicyInput<'_>) -> BlockAction {
        self.0
    }
}

impl BlockPolicy for RecordingPromotionPolicy {
    fn decide(&self, input: &BlockPolicyInput<'_>) -> BlockAction {
        *self
            .http_session
            .lock()
            .unwrap_or_else(|error| error.into_inner()) = input.session_id.cloned();
        BlockAction::PromoteBrowser
    }
}

#[async_trait::async_trait]
impl HttpClient for ShellCookieClient {
    async fn send(&self, request: HttpRequest) -> Result<HttpResponse, HttpClientError> {
        let mut headers = http::HeaderMap::new();
        headers.insert(
            http::header::CONTENT_TYPE,
            http::HeaderValue::from_static("text/html"),
        );
        headers.insert(
            http::header::SET_COOKIE,
            http::HeaderValue::from_static("s=1; Path=/"),
        );
        if let Some(cookie_jar) = &request.cookie_jar {
            cookie_jar.store_response_cookies(&request.url, &headers);
        }
        Ok(HttpResponse::new(
            request.url,
            http::StatusCode::OK,
            headers,
            bytes::Bytes::from_static(SHELL_HTML.as_bytes()),
        ))
    }

    async fn stream(&self, _request: HttpRequest) -> Result<StreamingResponse, HttpClientError> {
        Err(HttpClientError::other(anyhow::anyhow!(
            "streaming is not used by this test"
        )))
    }
}

#[async_trait::async_trait]
impl HttpClient for TierFeedbackClient {
    async fn send(&self, request: HttpRequest) -> Result<HttpResponse, HttpClientError> {
        self.proxies
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .push(request.proxy.clone());
        let body = if request.url.path() == "/shell" {
            SHELL_HTML
        } else {
            STATIC_HTML
        };
        let mut headers = http::HeaderMap::new();
        headers.insert(
            http::header::CONTENT_TYPE,
            http::HeaderValue::from_static("text/html"),
        );
        Ok(HttpResponse::new(
            request.url,
            http::StatusCode::OK,
            headers,
            bytes::Bytes::from_static(body.as_bytes()),
        ))
    }

    async fn stream(&self, _request: HttpRequest) -> Result<StreamingResponse, HttpClientError> {
        Err(HttpClientError::other(anyhow::anyhow!(
            "streaming is not used by this test"
        )))
    }
}

#[derive(Clone)]
struct FakePage {
    serial: u64,
    stats: Arc<Mutex<FakeStats>>,
}

#[async_trait::async_trait]
impl BrowserPage for FakePage {
    async fn goto(
        &self,
        url: &url::Url,
        _opts: GotoOptions,
    ) -> Result<Option<BrowserResponse>, BrowserError> {
        self.stats
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .gotos
            .push((self.serial, url.to_string()));
        if self
            .stats
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .fail_navigation
        {
            return Err(BrowserError::Navigation {
                url: url.clone(),
                source: anyhow::anyhow!("injected navigation failure"),
            });
        }
        let mut response = BrowserResponse::default();
        response.status = Some(http::StatusCode::OK);
        response.url = Some(url.clone());
        Ok(Some(response))
    }

    async fn content(&self) -> Result<String, BrowserError> {
        Ok("<html><body></body></html>".to_owned())
    }

    async fn evaluate_js(&self, _script: &str) -> Result<serde_json::Value, BrowserError> {
        Ok(serde_json::Value::Null)
    }

    async fn evaluate_anchors(
        &self,
        _selector: Option<&str>,
    ) -> Result<Vec<url::Url>, BrowserError> {
        Ok(Vec::new())
    }

    async fn cookies(&self) -> Result<Vec<Cookie>, BrowserError> {
        Ok(Vec::new())
    }

    async fn set_cookies(&self, cookies: &[Cookie]) -> Result<(), BrowserError> {
        self.stats
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .set_cookie_calls
            .push((self.serial, cookies.to_vec()));
        Ok(())
    }

    async fn set_extra_headers(&self, _headers: &http::HeaderMap) -> Result<(), BrowserError> {
        Ok(())
    }

    async fn wait_for_selector(
        &self,
        _selector: &str,
        _timeout: Duration,
    ) -> Result<(), BrowserError> {
        Ok(())
    }

    async fn click(&self, _selector: &str) -> Result<(), BrowserError> {
        Ok(())
    }

    async fn screenshot(&self, _opts: ScreenshotOptions) -> Result<bytes::Bytes, BrowserError> {
        Ok(bytes::Bytes::new())
    }
}

#[async_trait::async_trait]
impl BrowserProvider for FakeProvider {
    type Browser = FakeBrowser;
    type Page = FakePage;
    type LaunchOptions = ();

    async fn launch(
        &self,
        _opts: Self::LaunchOptions,
        _ctx: &LaunchContext,
    ) -> Result<Self::Browser, BrowserError> {
        self.stats
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .launches += 1;
        Ok(FakeBrowser)
    }

    async fn new_page(&self, _browser: &Self::Browser) -> Result<Self::Page, BrowserError> {
        let serial = {
            let mut stats = self.stats.lock().unwrap_or_else(|error| error.into_inner());
            stats.pages_created += 1;
            stats.pages_created
        };
        Ok(FakePage {
            serial,
            stats: Arc::clone(&self.stats),
        })
    }

    async fn close_page(&self, _page: Self::Page) -> Result<(), BrowserError> {
        Ok(())
    }

    async fn close_browser(&self, _browser: Self::Browser) -> Result<(), BrowserError> {
        Ok(())
    }
}

fn storage() -> Arc<dyn StorageClient> {
    Arc::new(MemoryStorageClient::new())
}

async fn mount_static(server: &MockServer) {
    Mock::given(method("GET"))
        .and(path("/static"))
        .respond_with(ResponseTemplate::new(200).set_body_raw(STATIC_HTML, "text/html"))
        .mount(server)
        .await;
}

async fn mount_shell(server: &MockServer) {
    Mock::given(method("GET"))
        .and(path("/shell"))
        .respond_with(ResponseTemplate::new(200).set_body_raw(SHELL_HTML, "text/html"))
        .mount(server)
        .await;
}

async fn mount_challenge(server: &MockServer) {
    Mock::given(method("GET"))
        .and(path("/challenge"))
        .respond_with(
            ResponseTemplate::new(403)
                .set_body_raw("<html><body>Just a moment...</body></html>", "text/html"),
        )
        .mount(server)
        .await;
}

fn url(server: &MockServer, route: &str) -> String {
    format!("{}{route}", server.uri())
}

#[tokio::test]
async fn smart_shell_promotion_reports_http_success_and_allows_a_recovery_probe() {
    tokio::time::timeout(Duration::from_secs(30), async {
        let low = url::Url::parse("http://low-proxy.invalid:4101").unwrap();
        let high = url::Url::parse("http://high-proxy.invalid:4102").unwrap();
        let client = TierFeedbackClient::default();
        let html = HtmlKind::builder()
            .http_client(Arc::new(client.clone()))
            .proxy(ProxyConfiguration::tiered_with_options(
                vec![vec![Some(low.clone())], vec![Some(high.clone())]],
                TieredProxyOptions::new().probe_after_successes(1),
            ));
        let provider = FakeProvider::default();
        let kind = SmartKind::builder(provider.clone())
            .html_kind(html)
            .disable_sessions()
            .sticky_promotion(false)
            .build()
            .unwrap();
        let crawler = Crawler::builder(kind)
            .storage_client(storage())
            .max_concurrency(1)
            .max_request_retries(0)
            .request_handler(|ctx: SmartContext| async move {
                if ctx.request().url.path() == "/seed" {
                    return Err(CrawlError::blocked(BlockFailure::new(
                        BlockDetection::new(BlockKind::Challenge, None),
                        BlockAction::RotateProxy,
                        BlockExecution::Http,
                    )));
                }
                Ok(())
            })
            .build()
            .await
            .unwrap();

        let stats = crawler
            .run([
                "http://origin.invalid/seed",
                "http://origin.invalid/shell",
                "http://origin.invalid/after",
            ])
            .await
            .unwrap();

        assert_eq!(stats.requests_failed, 1);
        assert_eq!(stats.requests_finished, 2);
        assert_eq!(provider.stats.lock().unwrap().gotos.len(), 1);
        assert_eq!(
            *client.proxies.lock().unwrap(),
            vec![Some(low.clone()), Some(high), Some(low)]
        );
    })
    .await
    .expect("test timed out");
}

#[tokio::test]
async fn static_page_stays_http() {
    tokio::time::timeout(Duration::from_secs(30), async {
        let server = MockServer::start().await;
        mount_static(&server).await;
        let provider = FakeProvider::default();
        let paths = Arc::new(Mutex::new(HashMap::new()));
        let handler_paths = Arc::clone(&paths);
        let crawler = Crawler::builder(SmartKind::builder(provider.clone()).build().unwrap())
            .storage_client(storage())
            .max_concurrency(1)
            .max_request_retries(0)
            .request_handler(move |ctx: SmartContext| {
                let handler_paths = Arc::clone(&handler_paths);
                async move {
                    handler_paths
                        .lock()
                        .unwrap_or_else(|error| error.into_inner())
                        .insert(ctx.request().url.to_string(), ctx.is_browser());
                    Ok(())
                }
            })
            .build()
            .await
            .unwrap();
        let target = url(&server, "/static");
        let stats = crawler.run([target.clone()]).await.unwrap();
        assert_eq!(stats.requests_finished, 1);
        assert_eq!(paths.lock().unwrap().get(&target), Some(&false));
        assert_eq!(provider.stats.lock().unwrap().launches, 0);
    })
    .await
    .expect("test timed out");
}

#[tokio::test]
async fn js_shell_promotes_to_browser() {
    tokio::time::timeout(Duration::from_secs(30), async {
        let server = MockServer::start().await;
        mount_shell(&server).await;
        let provider = FakeProvider::default();
        let paths = Arc::new(Mutex::new(HashMap::new()));
        let handler_paths = Arc::clone(&paths);
        let crawler = Crawler::builder(SmartKind::builder(provider.clone()).build().unwrap())
            .storage_client(storage())
            .max_concurrency(1)
            .max_request_retries(0)
            .request_handler(move |ctx: SmartContext| {
                let handler_paths = Arc::clone(&handler_paths);
                async move {
                    handler_paths
                        .lock()
                        .unwrap()
                        .insert(ctx.request().url.to_string(), ctx.is_browser());
                    Ok(())
                }
            })
            .build()
            .await
            .unwrap();
        let target = url(&server, "/shell");
        let stats = crawler.run([target.clone()]).await.unwrap();
        assert_eq!(stats.requests_finished, 1);
        assert_eq!(paths.lock().unwrap().get(&target), Some(&true));
        assert_eq!(provider.stats.lock().unwrap().gotos, vec![(1, target)]);
    })
    .await
    .expect("test timed out");
}

#[tokio::test]
async fn challenge_status_promotes_via_error_path() {
    tokio::time::timeout(Duration::from_secs(30), async {
        let server = MockServer::start().await;
        mount_challenge(&server).await;
        let provider = FakeProvider::default();
        let crawler = Crawler::builder(SmartKind::builder(provider.clone()).build().unwrap())
            .storage_client(storage())
            .max_concurrency(1)
            .max_request_retries(0)
            .request_handler(|ctx: SmartContext| async move {
                assert!(ctx.is_browser());
                Ok(())
            })
            .build()
            .await
            .unwrap();
        let stats = crawler.run([url(&server, "/challenge")]).await.unwrap();
        assert_eq!(stats.requests_finished, 1);
        let hits = server
            .received_requests()
            .await
            .unwrap()
            .into_iter()
            .filter(|request| request.url.path() == "/challenge")
            .count();
        assert_eq!(hits, 1);
        assert_eq!(provider.stats.lock().unwrap().gotos.len(), 1);
    })
    .await
    .expect("test timed out");
}

#[tokio::test]
async fn legacy_status_promotion_preserves_the_exact_session_and_cookies() {
    tokio::time::timeout(Duration::from_secs(30), async {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/legacy-challenge"))
            .respond_with(
                ResponseTemplate::new(403)
                    .insert_header("Set-Cookie", "legacy=1; Path=/")
                    .set_body_raw("blocked", "text/html"),
            )
            .expect(1)
            .mount(&server)
            .await;
        let provider = FakeProvider::default();
        let http_session = Arc::new(Mutex::new(None));
        let browser_sessions = Arc::new(Mutex::new(Vec::new()));
        let html = HtmlKind::builder().pre_navigation_hook({
            let http_session = Arc::clone(&http_session);
            move |ctx| {
                *http_session
                    .lock()
                    .unwrap_or_else(|error| error.into_inner()) =
                    ctx.session.map(|session| session.id().clone());
                Box::pin(async { Ok(()) })
            }
        });
        let kind = SmartKind::builder(provider.clone())
            .html_kind(html)
            .session_pool(
                SessionPoolOptions::default()
                    .with_max_pool_size(1)
                    .with_session_config(SessionConfig::default().with_max_usage_count(2)),
            )
            .build()
            .unwrap();
        let crawler = Crawler::builder(kind)
            .storage_client(storage())
            .max_concurrency(1)
            .max_request_retries(0)
            .max_session_rotations(0)
            .request_handler({
                let browser_sessions = Arc::clone(&browser_sessions);
                move |ctx: SmartContext| {
                    let browser_sessions = Arc::clone(&browser_sessions);
                    async move {
                        let SmartContext::Browser(ctx) = ctx else {
                            panic!(
                                "status promotion and sticky follow-up must use the browser path"
                            );
                        };
                        browser_sessions
                            .lock()
                            .unwrap_or_else(|error| error.into_inner())
                            .push(
                                ctx.session
                                    .as_ref()
                                    .expect("smart sessions are enabled")
                                    .id()
                                    .clone(),
                            );
                        Ok(())
                    }
                }
            })
            .build()
            .await
            .unwrap();

        let stats = crawler
            .run([
                url(&server, "/legacy-challenge"),
                url(&server, "/browser-first"),
            ])
            .await
            .unwrap();

        assert_eq!(stats.requests_finished, 2);
        let http_session = http_session
            .lock()
            .unwrap()
            .clone()
            .expect("HTTP attempt must use a session");
        let browser_sessions = browser_sessions.lock().unwrap().clone();
        assert_eq!(browser_sessions, vec![http_session.clone(), http_session]);
        let provider_stats = provider.stats.lock().unwrap();
        assert_eq!(provider_stats.gotos.len(), 2);
        assert!(
            provider_stats
                .set_cookie_calls
                .iter()
                .any(|(serial, cookies)| {
                    *serial == 2
                        && cookies
                            .iter()
                            .any(|cookie| cookie.name == "legacy" && cookie.value == "1")
                })
        );
    })
    .await
    .expect("test timed out");
}

#[tokio::test]
async fn typed_block_policy_promotes_with_the_same_session_identity() {
    tokio::time::timeout(Duration::from_secs(30), async {
        let server = MockServer::start().await;
        mount_challenge(&server).await;
        let provider = FakeProvider::default();
        let http_session = Arc::new(Mutex::new(None));
        let browser_session = Arc::new(Mutex::new(None));
        let kind = SmartKind::builder(provider.clone())
            .detect_anti_bot_default()
            .promote_status_codes([])
            .session_pool(
                SessionPoolOptions::default()
                    .with_session_config(SessionConfig::default().with_max_usage_count(1)),
            )
            .build()
            .unwrap();
        let crawler = Crawler::builder(kind)
            .block_policy(RecordingPromotionPolicy {
                http_session: Arc::clone(&http_session),
            })
            .storage_client(storage())
            .max_concurrency(1)
            .request_handler({
                let browser_session = Arc::clone(&browser_session);
                move |ctx: SmartContext| {
                    let browser_session = Arc::clone(&browser_session);
                    async move {
                        let SmartContext::Browser(ctx) = ctx else {
                            panic!("typed promotion must use the browser path");
                        };
                        *browser_session
                            .lock()
                            .unwrap_or_else(|error| error.into_inner()) =
                            ctx.session.as_ref().map(|session| session.id().clone());
                        Ok(())
                    }
                }
            })
            .build()
            .await
            .unwrap();

        let stats = crawler.run([url(&server, "/challenge")]).await.unwrap();

        assert_eq!(stats.requests_finished, 1);
        assert_eq!(
            *http_session.lock().unwrap(),
            *browser_session.lock().unwrap()
        );
        assert!(http_session.lock().unwrap().is_some());
        assert_eq!(provider.stats.lock().unwrap().gotos.len(), 1);
    })
    .await
    .expect("test timed out");
}

#[tokio::test]
async fn typed_non_promotion_actions_override_configured_status_fallback() {
    for action in [BlockAction::Fail, BlockAction::RotateIdentity] {
        let server = MockServer::start().await;
        mount_challenge(&server).await;
        let provider = FakeProvider::default();
        let kind = SmartKind::builder(provider.clone())
            .detect_anti_bot_default()
            .session_pool(SessionPoolOptions::default())
            .build()
            .unwrap();
        let crawler = Crawler::builder(kind)
            .block_policy(FixedBlockPolicy(action))
            .storage_client(storage())
            .max_concurrency(1)
            .max_request_retries(0)
            .max_session_rotations(1)
            .request_handler(|_ctx: SmartContext| async move { Ok(()) })
            .build()
            .await
            .unwrap();

        let stats = crawler.run([url(&server, "/challenge")]).await.unwrap();

        assert_eq!(stats.requests_failed, 1);
        assert!(provider.stats.lock().unwrap().gotos.is_empty());
        assert_eq!(
            stats.requests_retries,
            u64::from(action == BlockAction::RotateIdentity)
        );
    }
}

#[tokio::test]
async fn failed_legacy_promotion_keeps_session_rotation_semantics() {
    let server = MockServer::start().await;
    mount_challenge(&server).await;
    let provider = FakeProvider::default();
    provider.stats.lock().unwrap().fail_navigation = true;
    let kind = SmartKind::builder(provider.clone())
        .session_pool(SessionPoolOptions::default())
        .build()
        .unwrap();
    let crawler = Crawler::builder(kind)
        .storage_client(storage())
        .max_concurrency(1)
        .max_request_retries(0)
        .max_session_rotations(1)
        .request_handler(|_ctx: SmartContext| async move { Ok(()) })
        .build()
        .await
        .unwrap();
    let mut results = crawler.results();

    let stats = crawler.run([url(&server, "/challenge")]).await.unwrap();
    let result = results.recv().await.unwrap();

    assert_eq!(stats.requests_failed, 1);
    assert_eq!(stats.requests_retries, 1);
    assert_eq!(result.request.session_rotation_count, 1);
}

#[tokio::test]
async fn bare_403_does_not_promote_when_status_not_configured() {
    tokio::time::timeout(Duration::from_secs(30), async {
        let server = MockServer::start().await;
        mount_challenge(&server).await;
        let provider = FakeProvider::default();
        let http_sessions = Arc::new(Mutex::new(Vec::new()));
        let html = HtmlKind::builder().pre_navigation_hook({
            let http_sessions = Arc::clone(&http_sessions);
            move |ctx| {
                http_sessions
                    .lock()
                    .unwrap_or_else(|error| error.into_inner())
                    .push(
                        ctx.session
                            .expect("smart sessions are enabled")
                            .id()
                            .clone(),
                    );
                Box::pin(async { Ok(()) })
            }
        });
        let kind = SmartKind::builder(provider.clone())
            .html_kind(html)
            .promote_status_codes([])
            .session_pool(SessionPoolOptions::default().with_max_pool_size(1))
            .build()
            .unwrap();
        let crawler = Crawler::builder(kind)
            .storage_client(storage())
            .max_concurrency(1)
            .max_request_retries(0)
            .max_session_rotations(1)
            .request_handler(|_ctx: SmartContext| async move { Ok(()) })
            .build()
            .await
            .unwrap();
        let stats = crawler.run([url(&server, "/challenge")]).await.unwrap();
        assert_eq!(stats.requests_failed, 1);
        assert_eq!(stats.requests_retries, 1);
        let http_sessions = http_sessions.lock().unwrap();
        assert_eq!(http_sessions.len(), 2);
        assert_ne!(http_sessions[0], http_sessions[1]);
        assert!(provider.stats.lock().unwrap().gotos.is_empty());
    })
    .await
    .expect("test timed out");
}

#[tokio::test]
async fn sticky_promotion_skips_http_on_second_request() {
    tokio::time::timeout(Duration::from_secs(30), async {
        let server = MockServer::start().await;
        mount_shell(&server).await;
        mount_static(&server).await;
        let provider = FakeProvider::default();
        let crawler = Crawler::builder(SmartKind::builder(provider.clone()).build().unwrap())
            .storage_client(storage())
            .max_concurrency(1)
            .max_request_retries(0)
            .request_handler(|ctx: SmartContext| async move {
                assert!(ctx.is_browser());
                Ok(())
            })
            .build()
            .await
            .unwrap();
        let _ = crawler
            .run([url(&server, "/shell"), url(&server, "/shell?p=2")])
            .await
            .unwrap();
        let shell_hits = server
            .received_requests()
            .await
            .unwrap()
            .into_iter()
            .filter(|request| request.url.path() == "/shell")
            .count();
        assert_eq!(shell_hits, 1);
        assert_eq!(provider.stats.lock().unwrap().gotos.len(), 2);

        let provider = FakeProvider::default();
        let variants = Arc::new(Mutex::new(Vec::new()));
        let handler_variants = Arc::clone(&variants);
        let kind = SmartKind::builder(provider)
            .sticky_promotion(false)
            .build()
            .unwrap();
        let crawler = Crawler::builder(kind)
            .storage_client(storage())
            .max_concurrency(1)
            .max_request_retries(0)
            .request_handler(move |ctx: SmartContext| {
                let handler_variants = Arc::clone(&handler_variants);
                async move {
                    handler_variants.lock().unwrap().push(ctx.is_browser());
                    Ok(())
                }
            })
            .build()
            .await
            .unwrap();
        let _ = crawler
            .run([url(&server, "/shell?nonsticky=1"), url(&server, "/static")])
            .await
            .unwrap();
        assert_eq!(*variants.lock().unwrap(), vec![true, false]);
        let static_hits = server
            .received_requests()
            .await
            .unwrap()
            .into_iter()
            .filter(|request| request.url.path() == "/static")
            .count();
        assert_eq!(static_hits, 1);
    })
    .await
    .expect("test timed out");
}

#[tokio::test]
async fn custom_detector_required_selector() {
    tokio::time::timeout(Duration::from_secs(30), async {
        let server = MockServer::start().await;
        mount_static(&server).await;
        let provider = FakeProvider::default();
        let kind = SmartKind::builder(provider.clone())
            .detector(DefaultPromotionDetector::new().with_required_selector("#app-root"))
            .build()
            .unwrap();
        let crawler = Crawler::builder(kind)
            .storage_client(storage())
            .max_concurrency(1)
            .max_request_retries(0)
            .request_handler(|ctx: SmartContext| async move {
                assert!(ctx.is_browser());
                Ok(())
            })
            .build()
            .await
            .unwrap();
        let _ = crawler.run([url(&server, "/static")]).await.unwrap();
        assert_eq!(provider.stats.lock().unwrap().gotos.len(), 1);
    })
    .await
    .expect("test timed out");
}

#[tokio::test]
async fn shared_cookie_state_across_paths() {
    tokio::time::timeout(Duration::from_secs(30), async {
        let provider = FakeProvider::default();
        let kind = SmartKind::builder(provider.clone())
            .html_kind(millipede_html::HtmlKind::builder().http_client(Arc::new(ShellCookieClient)))
            .build()
            .unwrap();
        let crawler = Crawler::builder(kind)
            .storage_client(storage())
            .max_concurrency(1)
            .max_request_retries(0)
            .request_handler(|_ctx: SmartContext| async move { Ok(()) })
            .build()
            .await
            .unwrap();
        let target = "https://example.com/shell";
        let crawl_stats = crawler.run([target]).await.unwrap();
        assert_eq!(crawl_stats.requests_finished, 1);
        assert_eq!(
            provider.stats.lock().unwrap().gotos,
            vec![(1, target.to_owned())]
        );
        let stats = provider.stats.lock().unwrap();
        assert!(stats.set_cookie_calls.iter().any(|(_, cookies)| {
            cookies
                .iter()
                .any(|cookie| cookie.name == "s" && cookie.value == "1")
        }));
    })
    .await
    .expect("test timed out");
}
