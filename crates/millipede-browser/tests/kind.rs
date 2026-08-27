#![allow(missing_docs)]

use std::{
    collections::HashMap,
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use millipede_browser::{
    BrowserContext, BrowserError, BrowserHooks, BrowserKind, BrowserPage, BrowserPoolOptions,
    BrowserProfileInputs, BrowserProvider, BrowserResponse, GotoOptions, LaunchContext,
    ScreenshotOptions,
};
use millipede_core::{
    antibot::{
        AntiBotDetector, AntiBotSignals, BlockAction, BlockDetection, BlockEvidence,
        BlockExecution, BlockKind, BlockPolicy, BlockPolicyInput, FixedBlockPolicy,
    },
    autoscale::AutoscaledPoolOptions,
    cookies::Cookie,
    crawler::Crawler,
    errors::{AntiBotTech, BlockFailure, CrawlError},
    handler::FailedRequestContext,
    proxy::{ProxyConfiguration, ProxyExhaustionPolicy, TieredProxyOptions},
    request::Request,
    session::{SESSION_POOL_PERSIST_KEY, Session, SessionConfig, SessionPool, SessionPoolOptions},
    snapshot::ErrorSnapshotter,
    storage::{KeyValueStoreExt, StorageClient},
};
use millipede_storage_memory::MemoryStorageClient;

#[derive(Clone, Default)]
struct FakeBehavior {
    status: Option<u16>,
    anchors: Vec<String>,
    surface_cookies: Vec<Cookie>,
    hang: bool,
    navigation_failures: usize,
    no_response: bool,
    content_failure: bool,
    protocol_failure: bool,
}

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
            .unwrap_or_else(|error| error.into_inner())
            .push((input.proxy_selection_available, input.proxy_info.is_some()));
        BlockAction::Fail
    }
}

#[derive(Default)]
struct FakeStats {
    browsers_launched: usize,
    pages_created: usize,
    pages_closed: usize,
    browsers_closed: usize,
    page_browser_ids: Vec<u64>,
    closed_browser_ids: Vec<u64>,
    open_pages: i64,
    gotos: Vec<String>,
    launch_proxies: Vec<Option<String>>,
    set_cookie_calls: Vec<(u64, Vec<Cookie>)>,
    set_header_calls: Vec<(u64, http::HeaderMap)>,
    identity_profiles: Vec<(u64, BrowserProfileInputs)>,
}

#[derive(Clone)]
struct FakeProvider {
    stats: Arc<Mutex<FakeStats>>,
    behaviors: Arc<HashMap<String, FakeBehavior>>,
}

impl FakeProvider {
    fn new(behaviors: HashMap<String, FakeBehavior>) -> Self {
        Self {
            stats: Arc::new(Mutex::new(FakeStats::default())),
            behaviors: Arc::new(behaviors),
        }
    }
}

struct FakeBrowser {
    id: u64,
}

#[derive(Clone)]
struct FakePage {
    serial: u64,
    stats: Arc<Mutex<FakeStats>>,
    behaviors: Arc<HashMap<String, FakeBehavior>>,
    behavior: Arc<Mutex<FakeBehavior>>,
}

#[async_trait::async_trait]
impl BrowserPage for FakePage {
    async fn goto(
        &self,
        url: &url::Url,
        _opts: GotoOptions,
    ) -> Result<Option<BrowserResponse>, BrowserError> {
        let behavior = self
            .behaviors
            .get(url.as_str())
            .cloned()
            .unwrap_or_default();
        let attempt = {
            let mut stats = self.stats.lock().unwrap_or_else(|error| error.into_inner());
            stats.gotos.push(url.to_string());
            stats
                .gotos
                .iter()
                .filter(|seen| seen.as_str() == url.as_str())
                .count()
        };
        *self
            .behavior
            .lock()
            .unwrap_or_else(|error| error.into_inner()) = behavior.clone();
        if behavior.hang {
            futures_util::future::pending::<()>().await;
        }
        if behavior.protocol_failure {
            return Err(BrowserError::Protocol(anyhow::anyhow!(
                "injected protocol failure"
            )));
        }
        if attempt <= behavior.navigation_failures {
            return Err(BrowserError::Navigation {
                url: url.clone(),
                source: anyhow::anyhow!("injected navigation failure"),
            });
        }
        if behavior.no_response {
            return Ok(None);
        }
        let mut response = BrowserResponse::default();
        response.status = behavior.status.map(|status| {
            http::StatusCode::from_u16(status).expect("fake status code must be valid")
        });
        response.url = Some(url.clone());
        Ok(Some(response))
    }

    async fn content(&self) -> Result<String, BrowserError> {
        if self
            .behavior
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .content_failure
        {
            return Err(BrowserError::Evaluation(anyhow::anyhow!(
                "injected content failure"
            )));
        }
        Ok("<html></html>".to_owned())
    }

    async fn evaluate_js(&self, _script: &str) -> Result<serde_json::Value, BrowserError> {
        Ok(serde_json::Value::Null)
    }

    async fn evaluate_anchors(
        &self,
        _selector: Option<&str>,
    ) -> Result<Vec<url::Url>, BrowserError> {
        self.behavior
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .anchors
            .iter()
            .map(|anchor| {
                url::Url::parse(anchor).map_err(|error| BrowserError::Evaluation(error.into()))
            })
            .collect()
    }

    async fn cookies(&self) -> Result<Vec<Cookie>, BrowserError> {
        Ok(self
            .behavior
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .surface_cookies
            .clone())
    }

    async fn set_cookies(&self, cookies: &[Cookie]) -> Result<(), BrowserError> {
        self.stats
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .set_cookie_calls
            .push((self.serial, cookies.to_vec()));
        Ok(())
    }

    async fn set_extra_headers(&self, headers: &http::HeaderMap) -> Result<(), BrowserError> {
        self.stats
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .set_header_calls
            .push((self.serial, headers.clone()));
        Ok(())
    }

    async fn apply_identity_profile(
        &self,
        profile: &BrowserProfileInputs,
    ) -> Result<(), BrowserError> {
        self.stats
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .identity_profiles
            .push((self.serial, profile.clone()));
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
        ctx: &LaunchContext,
    ) -> Result<Self::Browser, BrowserError> {
        let id = {
            let mut stats = self.stats.lock().unwrap_or_else(|error| error.into_inner());
            stats.browsers_launched += 1;
            stats.launch_proxies.push(
                ctx.proxy
                    .as_ref()
                    .map(|proxy| proxy.url.as_str().to_owned()),
            );
            stats.browsers_launched as u64
        };
        Ok(FakeBrowser { id })
    }

    async fn new_page(&self, browser: &Self::Browser) -> Result<Self::Page, BrowserError> {
        let serial = {
            let mut stats = self.stats.lock().unwrap_or_else(|error| error.into_inner());
            stats.pages_created += 1;
            stats.open_pages += 1;
            stats.page_browser_ids.push(browser.id);
            stats.pages_created as u64
        };
        Ok(FakePage {
            serial,
            stats: Arc::clone(&self.stats),
            behaviors: Arc::clone(&self.behaviors),
            behavior: Arc::new(Mutex::new(FakeBehavior::default())),
        })
    }

    async fn close_page(&self, _page: Self::Page) -> Result<(), BrowserError> {
        let mut stats = self.stats.lock().unwrap_or_else(|error| error.into_inner());
        stats.pages_closed += 1;
        stats.open_pages -= 1;
        Ok(())
    }

    async fn close_browser(&self, browser: Self::Browser) -> Result<(), BrowserError> {
        let mut stats = self.stats.lock().unwrap_or_else(|error| error.into_inner());
        stats.browsers_closed += 1;
        stats.closed_browser_ids.push(browser.id);
        Ok(())
    }
}

fn storage() -> Arc<dyn StorageClient> {
    Arc::new(MemoryStorageClient::new())
}

fn kind(provider: FakeProvider) -> BrowserKind<FakeProvider> {
    BrowserKind::builder(provider).build().unwrap()
}

async fn wait_for_closed_pages(provider: &FakeProvider, expected: usize) -> bool {
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if provider
                .stats
                .lock()
                .unwrap_or_else(|error| error.into_inner())
                .pages_closed
                == expected
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .is_ok()
}

#[tokio::test]
async fn browser_crawler_crawls_and_enqueues_dom_links() {
    tokio::time::timeout(Duration::from_secs(30), async {
        let root = "https://example.com/";
        let provider = FakeProvider::new(HashMap::from([(
            root.to_owned(),
            FakeBehavior {
                anchors: vec![
                    "https://example.com/a".to_owned(),
                    "https://example.com/b".to_owned(),
                ],
                ..FakeBehavior::default()
            },
        )]));
        let crawler = Crawler::builder(kind(provider.clone()))
            .storage_client(storage())
            .request_handler(|ctx: BrowserContext| async move {
                let _ = ctx.enqueue.all().await?;
                Ok(())
            })
            .build()
            .await
            .unwrap();

        let stats = crawler.run([root]).await.unwrap();
        assert_eq!(stats.requests_finished, 3);
        let fake = provider
            .stats
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        assert_eq!(fake.gotos.len(), 3);
        assert_eq!(fake.pages_closed, 3);
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn engine_retires_browser_after_configured_page_count() {
    tokio::time::timeout(Duration::from_secs(30), async {
        let provider = FakeProvider::new(HashMap::new());
        let browser_kind = BrowserKind::builder(provider.clone())
            .max_open_pages_per_browser(1)
            .retire_browser_after_page_count(2)
            .disable_sessions()
            .build()
            .unwrap();
        let crawler = Crawler::builder(browser_kind)
            .storage_client(storage())
            .max_concurrency(1)
            .request_handler(|_ctx: BrowserContext| async { Ok(()) })
            .build()
            .await
            .unwrap();

        let stats = crawler
            .run([
                "https://example.com/1",
                "https://example.com/2",
                "https://example.com/3",
                "https://example.com/4",
                "https://example.com/5",
            ])
            .await
            .unwrap();

        assert_eq!(stats.requests_finished, 5);
        let fake = provider
            .stats
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        assert_eq!(fake.browsers_launched, 3);
        assert_eq!(fake.page_browser_ids, vec![1, 1, 2, 2, 3]);
        assert_eq!(fake.closed_browser_ids, vec![1, 2, 3]);
        assert_eq!(fake.pages_closed, 5);
        assert_eq!(fake.open_pages, 0);
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn cookie_persistence_across_page_recycles() {
    tokio::time::timeout(Duration::from_secs(30), async {
        let first = "https://example.com/1";
        let second = "https://example.com/2";
        let provider = FakeProvider::new(HashMap::from([(
            first.to_owned(),
            FakeBehavior {
                surface_cookies: vec![Cookie::new("k", "v", "example.com")],
                ..FakeBehavior::default()
            },
        )]));
        let browser_kind = BrowserKind::builder(provider.clone())
            .max_open_pages_per_browser(1)
            .session_pool(SessionPoolOptions::default().with_max_pool_size(1))
            .build()
            .unwrap();
        let crawler = Crawler::builder(browser_kind)
            .storage_client(storage())
            .max_concurrency(1)
            .request_handler(|_ctx: BrowserContext| async { Ok(()) })
            .build()
            .await
            .unwrap();

        let stats = crawler.run([first, second]).await.unwrap();
        assert_eq!(stats.requests_finished, 2);
        let fake = provider
            .stats
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        assert!(fake.set_cookie_calls.iter().any(|(serial, cookies)| {
            *serial == 2
                && cookies
                    .iter()
                    .any(|cookie| cookie.name == "k" && cookie.value == "v")
        }));
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn fingerprint_hook_installs_headers() {
    tokio::time::timeout(Duration::from_secs(30), async {
        let provider = FakeProvider::new(HashMap::new());
        let hooks = BrowserHooks::defaults()
            .push_pre_page_create(|opts| {
                opts.extra_headers.insert(
                    http::HeaderName::from_static("x-caller-header"),
                    http::HeaderValue::from_static("preserved"),
                );
                opts.extra_headers.insert(
                    http::header::USER_AGENT,
                    http::HeaderValue::from_static("caller-agent-would-be-incoherent"),
                );
            })
            .with_fingerprint(Arc::new(
                millipede_fingerprint::BrowserFingerprintGenerator::new(),
            ));
        let browser_kind = BrowserKind::builder(provider.clone())
            .pool_options(BrowserPoolOptions::default().with_hooks(hooks))
            .build()
            .unwrap();
        let crawler = Crawler::builder(browser_kind)
            .storage_client(storage())
            .request_handler(|_ctx: BrowserContext| async { Ok(()) })
            .build()
            .await
            .unwrap();

        let _ = crawler
            .run(["https://example.com/fingerprint"])
            .await
            .unwrap();

        let fake = provider
            .stats
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        assert!(!fake.set_header_calls.is_empty());
        assert_eq!(fake.identity_profiles.len(), 1);
        assert!(fake.identity_profiles[0].1.viewport.width > 0);
        assert!(!fake.identity_profiles[0].1.locale.is_empty());
        assert!(!fake.identity_profiles[0].1.timezone.is_empty());
        assert!(fake.set_header_calls.iter().any(|(_, headers)| {
            headers.get(http::header::USER_AGENT).is_some_and(|value| {
                value
                    .to_str()
                    .is_ok_and(|value| value == fake.identity_profiles[0].1.user_agent)
            }) && headers.get("x-caller-header")
                == Some(&http::HeaderValue::from_static("preserved"))
        }));
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn pre_navigation_hook_runs() {
    tokio::time::timeout(Duration::from_secs(30), async {
        let provider = FakeProvider::new(HashMap::new());
        let calls = Arc::new(Mutex::new(Vec::<&'static str>::new()));
        let observed = Arc::clone(&calls);
        let browser_kind = BrowserKind::builder(provider)
            .pre_navigation_hook(move |_ctx| {
                let observed = Arc::clone(&observed);
                Box::pin(async move {
                    observed
                        .lock()
                        .unwrap_or_else(|error| error.into_inner())
                        .push("pre");
                    Ok(())
                })
            })
            .build()
            .unwrap();
        let crawler = Crawler::builder(browser_kind)
            .storage_client(storage())
            .request_handler(|_ctx: BrowserContext| async { Ok(()) })
            .build()
            .await
            .unwrap();

        let _ = crawler.run(["https://example.com/pre-hook"]).await.unwrap();

        assert_eq!(
            *calls.lock().unwrap_or_else(|error| error.into_inner()),
            vec!["pre"]
        );
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn browser_pre_navigation_rotate_proxy_without_a_managed_route_is_terminal() {
    tokio::time::timeout(Duration::from_secs(30), async {
        let provider = FakeProvider::new(HashMap::new());
        let hook_attempts = Arc::new(AtomicUsize::new(0));
        let terminal = Arc::new(Mutex::new(false));
        let browser_kind = BrowserKind::builder(provider.clone())
            .disable_sessions()
            .pre_navigation_hook({
                let hook_attempts = Arc::clone(&hook_attempts);
                move |_| {
                    hook_attempts.fetch_add(1, Ordering::SeqCst);
                    Box::pin(async {
                        Err(CrawlError::blocked(BlockFailure::new(
                            BlockDetection::new(BlockKind::Challenge, None),
                            BlockAction::RotateProxy,
                            BlockExecution::Browser,
                        )))
                    })
                }
            })
            .build()
            .unwrap();
        let crawler = Crawler::builder(browser_kind)
            .storage_client(storage())
            .max_request_retries(3)
            .request_handler(|_ctx: BrowserContext| async { Ok(()) })
            .failed_request_handler({
                let terminal = Arc::clone(&terminal);
                move |ctx: FailedRequestContext| {
                    let terminal = Arc::clone(&terminal);
                    async move {
                        *terminal.lock().unwrap_or_else(|error| error.into_inner()) = ctx
                            .error
                            .block_failure()
                            .is_some_and(BlockFailure::mitigation_exhausted);
                        Ok(())
                    }
                }
            })
            .build()
            .await
            .unwrap();

        let stats = crawler
            .run(["https://example.com/pre-hook-no-route"])
            .await
            .unwrap();

        assert_eq!(hook_attempts.load(Ordering::SeqCst), 1);
        assert_eq!(stats.requests_retries, 0);
        assert_eq!(stats.requests_failed, 1);
        assert!(provider.stats.lock().unwrap().gotos.is_empty());
        assert!(*terminal.lock().unwrap());
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn browser_pre_navigation_rotate_identity_retires_the_exact_session() {
    tokio::time::timeout(Duration::from_secs(30), async {
        let provider = FakeProvider::new(HashMap::new());
        let sessions = Arc::new(Mutex::new(Vec::new()));
        let browser_kind = BrowserKind::builder(provider.clone())
            .session_pool(SessionPoolOptions::default().with_max_pool_size(1))
            .pre_navigation_hook({
                let sessions = Arc::clone(&sessions);
                move |ctx| {
                    let session_id = ctx.session.expect("sessions are enabled").id().clone();
                    let first = {
                        let mut sessions =
                            sessions.lock().unwrap_or_else(|error| error.into_inner());
                        sessions.push(session_id);
                        sessions.len() == 1
                    };
                    Box::pin(async move {
                        if first {
                            Err(CrawlError::blocked(BlockFailure::new(
                                BlockDetection::new(BlockKind::Challenge, None),
                                BlockAction::RotateIdentity,
                                BlockExecution::Browser,
                            )))
                        } else {
                            Ok(())
                        }
                    })
                }
            })
            .build()
            .unwrap();
        let crawler = Crawler::builder(browser_kind)
            .storage_client(storage())
            .max_session_rotations(1)
            .request_handler(|_ctx: BrowserContext| async { Ok(()) })
            .build()
            .await
            .unwrap();

        let stats = crawler
            .run(["https://example.com/pre-hook-identity"])
            .await
            .unwrap();

        let sessions = sessions.lock().unwrap();
        assert_eq!(sessions.len(), 2);
        assert_ne!(sessions[0], sessions[1]);
        assert_eq!(stats.requests_retries, 1);
        assert_eq!(stats.requests_finished, 1);
        assert_eq!(provider.stats.lock().unwrap().gotos.len(), 1);
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn handler_rotate_identity_uses_observed_browser_session_when_failure_metadata_is_bare() {
    tokio::time::timeout(Duration::from_secs(30), async {
        let provider = FakeProvider::new(HashMap::new());
        let sessions = Arc::new(Mutex::new(Vec::new()));
        let browser_kind = BrowserKind::builder(provider.clone())
            .session_pool(SessionPoolOptions::default().with_max_pool_size(1))
            .build()
            .unwrap();
        let crawler = Crawler::builder(browser_kind)
            .storage_client(storage())
            .max_session_rotations(1)
            .request_handler({
                let sessions = Arc::clone(&sessions);
                move |ctx: BrowserContext| {
                    let sessions = Arc::clone(&sessions);
                    async move {
                        let first = {
                            let mut sessions =
                                sessions.lock().unwrap_or_else(|error| error.into_inner());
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
                                BlockExecution::Browser,
                            )))
                        } else {
                            Ok(())
                        }
                    }
                }
            })
            .build()
            .await
            .unwrap();

        let stats = crawler
            .run(["https://example.com/handler-identity"])
            .await
            .unwrap();

        let sessions = sessions.lock().unwrap();
        assert_eq!(sessions.len(), 2);
        assert_ne!(sessions[0], sessions[1]);
        assert_eq!(stats.requests_retries, 1);
        assert_eq!(stats.requests_finished, 1);
        assert_eq!(provider.stats.lock().unwrap().gotos.len(), 2);
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn navigation_hooks_run_in_order_and_errors_short_circuit() {
    tokio::time::timeout(Duration::from_secs(30), async {
        let calls = Arc::new(Mutex::new(Vec::new()));
        let provider = FakeProvider::new(HashMap::new());
        let browser_kind = BrowserKind::builder(provider)
            .pre_navigation_hook({
                let calls = Arc::clone(&calls);
                move |_| {
                    let calls = Arc::clone(&calls);
                    Box::pin(async move {
                        calls
                            .lock()
                            .unwrap_or_else(|error| error.into_inner())
                            .push("pre-1");
                        Ok(())
                    })
                }
            })
            .pre_navigation_hook({
                let calls = Arc::clone(&calls);
                move |_| {
                    let calls = Arc::clone(&calls);
                    Box::pin(async move {
                        calls
                            .lock()
                            .unwrap_or_else(|error| error.into_inner())
                            .push("pre-2");
                        Ok(())
                    })
                }
            })
            .post_navigation_hook({
                let calls = Arc::clone(&calls);
                move |_| {
                    let calls = Arc::clone(&calls);
                    Box::pin(async move {
                        calls
                            .lock()
                            .unwrap_or_else(|error| error.into_inner())
                            .push("post-1");
                        Ok(())
                    })
                }
            })
            .post_navigation_hook({
                let calls = Arc::clone(&calls);
                move |_| {
                    let calls = Arc::clone(&calls);
                    Box::pin(async move {
                        calls
                            .lock()
                            .unwrap_or_else(|error| error.into_inner())
                            .push("post-2");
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
                        calls
                            .lock()
                            .unwrap_or_else(|error| error.into_inner())
                            .push("post-3");
                        Ok(())
                    })
                }
            })
            .build()
            .unwrap();
        let crawler = Crawler::builder(browser_kind)
            .storage_client(storage())
            .max_request_retries(0)
            .request_handler({
                let calls = Arc::clone(&calls);
                move |_ctx: BrowserContext| {
                    let calls = Arc::clone(&calls);
                    async move {
                        calls
                            .lock()
                            .unwrap_or_else(|error| error.into_inner())
                            .push("handler");
                        Ok(())
                    }
                }
            })
            .build()
            .await
            .unwrap();

        let stats = crawler
            .run(["https://example.com/ordered-hooks"])
            .await
            .unwrap();

        assert_eq!(stats.requests_failed, 1);
        assert_eq!(
            *calls.lock().unwrap_or_else(|error| error.into_inner()),
            vec!["pre-1", "pre-2", "post-1", "post-2"]
        );
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn post_navigation_hook_error_closes_page_and_fails() {
    tokio::time::timeout(Duration::from_secs(30), async {
        let provider = FakeProvider::new(HashMap::new());
        let failed = Arc::new(Mutex::new(false));
        let observed = Arc::clone(&failed);
        let browser_kind = BrowserKind::builder(provider.clone())
            .post_navigation_hook(|_ctx| {
                Box::pin(async { Err(CrawlError::non_retryable(anyhow::anyhow!("blocked"))) })
            })
            .build()
            .unwrap();
        let crawler = Crawler::builder(browser_kind)
            .storage_client(storage())
            .request_handler(|_ctx: BrowserContext| async { Ok(()) })
            .failed_request_handler(move |_ctx: FailedRequestContext| {
                let observed = Arc::clone(&observed);
                async move {
                    *observed.lock().unwrap_or_else(|error| error.into_inner()) = true;
                    Ok(())
                }
            })
            .build()
            .await
            .unwrap();

        let stats = crawler
            .run(["https://example.com/post-hook"])
            .await
            .unwrap();

        assert_eq!(stats.requests_failed, 1);
        assert!(*failed.lock().unwrap_or_else(|error| error.into_inner()));
        assert!(
            provider
                .stats
                .lock()
                .unwrap_or_else(|error| error.into_inner())
                .pages_closed
                > 0
        );
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn snapshot_errors_persists_html_and_png() {
    tokio::time::timeout(Duration::from_secs(30), async {
        let storage = storage();
        let request = Request::get("https://example.com/snapshot")
            .build()
            .unwrap();
        let base_key = ErrorSnapshotter::base_key(&request);
        let browser_kind = BrowserKind::builder(FakeProvider::new(HashMap::new()))
            .snapshot_errors_on_failure(true)
            .build()
            .unwrap();
        let crawler = Crawler::builder(browser_kind)
            .storage_client(Arc::clone(&storage))
            .max_request_retries(0)
            .request_handler(|_ctx: BrowserContext| async {
                Err(CrawlError::non_retryable(anyhow::anyhow!("handler failed")))
            })
            .build()
            .await
            .unwrap();

        let stats = crawler.run([request]).await.unwrap();
        assert_eq!(stats.requests_failed, 1);

        let kvs = storage.open_key_value_store(Some("default")).await.unwrap();
        let snapshotter = ErrorSnapshotter::new(kvs);
        let html = snapshotter
            .load(&format!("{base_key}.html"))
            .await
            .unwrap()
            .expect("HTML snapshot should exist");
        let png = snapshotter
            .load(&format!("{base_key}.png"))
            .await
            .unwrap()
            .expect("PNG snapshot should exist");
        assert_eq!(html.bytes, bytes::Bytes::from_static(b"<html></html>"));
        assert_eq!(html.content_type, "text/html");
        assert_eq!(png.bytes, bytes::Bytes::new());
        assert_eq!(png.content_type, "image/png");
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn session_status_code_rotates_session() {
    tokio::time::timeout(Duration::from_secs(30), async {
        let blocked = "https://example.com/blocked";
        let provider = FakeProvider::new(HashMap::from([(
            blocked.to_owned(),
            FakeBehavior {
                status: Some(403),
                ..FakeBehavior::default()
            },
        )]));
        let saw_session_error = Arc::new(Mutex::new(false));
        let page_closed_before_stop = Arc::new(Mutex::new(false));
        let observed = Arc::clone(&saw_session_error);
        let observed_page_closed = Arc::clone(&page_closed_before_stop);
        let observed_provider = provider.clone();
        let crawler = Crawler::builder(kind(provider.clone()))
            .storage_client(storage())
            .max_session_rotations(0)
            .request_handler(|_ctx: BrowserContext| async { Ok(()) })
            .failed_request_handler(move |ctx: FailedRequestContext| {
                let observed = Arc::clone(&observed);
                let observed_page_closed = Arc::clone(&observed_page_closed);
                let provider = observed_provider.clone();
                async move {
                    let page_closed = wait_for_closed_pages(&provider, 1).await;
                    *observed.lock().unwrap_or_else(|error| error.into_inner()) =
                        ctx.error.rotates_session()
                            && ctx.error.http_status() == Some(http::StatusCode::FORBIDDEN);
                    *observed_page_closed
                        .lock()
                        .unwrap_or_else(|error| error.into_inner()) = page_closed;
                    Ok(())
                }
            })
            .build()
            .await
            .unwrap();

        let stats = crawler.run([blocked]).await.unwrap();
        assert_eq!(stats.requests_failed, 1);
        assert!(
            *saw_session_error
                .lock()
                .unwrap_or_else(|error| error.into_inner())
        );
        assert!(
            *page_closed_before_stop
                .lock()
                .unwrap_or_else(|error| error.into_inner())
        );
        let fake = provider
            .stats
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        assert_eq!(fake.pages_closed, fake.pages_created);
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn session_status_without_sessions_is_terminal_on_the_first_attempt() {
    tokio::time::timeout(Duration::from_secs(30), async {
        let blocked = "https://example.com/no-session-blocked";
        let provider = FakeProvider::new(HashMap::from([(
            blocked.to_owned(),
            FakeBehavior {
                status: Some(403),
                ..FakeBehavior::default()
            },
        )]));
        let observed = Arc::new(Mutex::new(false));
        let saw_error = Arc::clone(&observed);
        let browser_kind = BrowserKind::builder(provider.clone())
            .disable_sessions()
            .build()
            .unwrap();
        let crawler = Crawler::builder(browser_kind)
            .storage_client(storage())
            .max_session_rotations(3)
            .request_handler(|_ctx: BrowserContext| async { Ok(()) })
            .failed_request_handler(move |ctx: FailedRequestContext| {
                let saw_error = Arc::clone(&saw_error);
                async move {
                    *saw_error.lock().unwrap_or_else(|error| error.into_inner()) =
                        !ctx.error.rotates_session()
                            && ctx.error.http_status() == Some(http::StatusCode::FORBIDDEN);
                    Ok(())
                }
            })
            .build()
            .await
            .unwrap();

        let stats = crawler.run([blocked]).await.unwrap();
        assert_eq!(stats.requests_failed, 1);
        assert_eq!(
            provider
                .stats
                .lock()
                .unwrap_or_else(|error| error.into_inner())
                .gotos
                .len(),
            1
        );
        assert!(*observed.lock().unwrap_or_else(|error| error.into_inner()));
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn managed_direct_tier_navigation_failure_falls_back_to_proxy_tier() {
    tokio::time::timeout(Duration::from_secs(30), async {
        let target = "https://example.com/direct-fallback";
        let fallback = url::Url::parse("http://fallback-proxy.example:8080").unwrap();
        let provider = FakeProvider::new(HashMap::from([(
            target.to_owned(),
            FakeBehavior {
                navigation_failures: 1,
                ..FakeBehavior::default()
            },
        )]));
        let browser_kind = BrowserKind::builder(provider.clone())
            .proxy(ProxyConfiguration::tiered(vec![
                vec![None],
                vec![Some(fallback.clone())],
            ]))
            .disable_sessions()
            .build()
            .unwrap();
        let crawler = Crawler::builder(browser_kind)
            .storage_client(storage())
            .max_concurrency(1)
            .max_request_retries(1)
            .request_handler(|_ctx: BrowserContext| async { Ok(()) })
            .build()
            .await
            .unwrap();

        let stats = crawler.run([target]).await.unwrap();
        assert_eq!(stats.requests_finished, 1);
        let stats = provider
            .stats
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        assert_eq!(stats.gotos.len(), 2);
        assert_eq!(
            stats.launch_proxies,
            vec![None, Some(fallback.as_str().to_owned())]
        );
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn managed_protocol_failure_is_not_misclassified_as_a_proxy_failure() {
    tokio::time::timeout(Duration::from_secs(30), async {
        let broken = "https://example.com/protocol-failure";
        let healthy = "https://example.com/after-protocol-failure";
        let low = url::Url::parse("http://low-proxy.example:8080").unwrap();
        let high = url::Url::parse("http://high-proxy.example:8080").unwrap();
        let provider = FakeProvider::new(HashMap::from([(
            broken.to_owned(),
            FakeBehavior {
                protocol_failure: true,
                ..FakeBehavior::default()
            },
        )]));
        let saw_plain_error = Arc::new(Mutex::new(false));
        let browser_kind = BrowserKind::builder(provider.clone())
            .proxy(ProxyConfiguration::tiered(vec![
                vec![Some(low.clone())],
                vec![Some(high)],
            ]))
            .disable_sessions()
            .build()
            .unwrap();
        let crawler = Crawler::builder(browser_kind)
            .storage_client(storage())
            .max_concurrency(1)
            .max_request_retries(0)
            .request_handler(|_ctx: BrowserContext| async { Ok(()) })
            .failed_request_handler({
                let saw_plain_error = Arc::clone(&saw_plain_error);
                move |ctx: FailedRequestContext| {
                    let saw_plain_error = Arc::clone(&saw_plain_error);
                    async move {
                        *saw_plain_error
                            .lock()
                            .unwrap_or_else(|error| error.into_inner()) =
                            ctx.error.block_failure().is_none()
                                && ctx.error.to_string().contains("injected protocol failure");
                        Ok(())
                    }
                }
            })
            .build()
            .await
            .unwrap();

        let stats = crawler.run([broken, healthy]).await.unwrap();

        assert_eq!(stats.requests_failed, 1);
        assert_eq!(stats.requests_finished, 1);
        assert!(*saw_plain_error.lock().unwrap());
        assert_eq!(
            provider.stats.lock().unwrap().launch_proxies,
            vec![Some(low.as_str().to_owned())]
        );
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn terminal_proxy_feedback_preserves_typed_failure_metadata_without_retrying() {
    tokio::time::timeout(Duration::from_secs(30), async {
        let target = "https://example.com/terminal-proxy";
        let only_proxy = url::Url::parse("http://only-proxy.example:8080").unwrap();
        let provider = FakeProvider::new(HashMap::from([(
            target.to_owned(),
            FakeBehavior {
                navigation_failures: usize::MAX,
                ..FakeBehavior::default()
            },
        )]));
        let observed = Arc::new(Mutex::new(false));
        let saw_failure = Arc::clone(&observed);
        let browser_kind = BrowserKind::builder(provider.clone())
            .proxy(ProxyConfiguration::tiered_with_options(
                vec![vec![Some(only_proxy.clone())]],
                TieredProxyOptions::new().exhaustion_policy(ProxyExhaustionPolicy::MarkExhausted),
            ))
            .disable_sessions()
            .build()
            .unwrap();
        let crawler = Crawler::builder(browser_kind)
            .storage_client(storage())
            .max_request_retries(3)
            .request_handler(|_ctx: BrowserContext| async { Ok(()) })
            .failed_request_handler(move |ctx: FailedRequestContext| {
                let saw_failure = Arc::clone(&saw_failure);
                let only_proxy = only_proxy.clone();
                async move {
                    *saw_failure
                        .lock()
                        .unwrap_or_else(|error| error.into_inner()) =
                        ctx.error.block_failure().is_some_and(|failure| {
                            matches!(failure.action, BlockAction::RotateProxy)
                                && failure.mitigation_exhausted()
                                && failure.proxy_info.as_ref().map(|proxy| &proxy.url)
                                    == Some(&only_proxy)
                                && failure.detection.evidence.iter().any(|evidence| {
                                    matches!(evidence, BlockEvidence::Custom(message) if message.contains("injected navigation failure"))
                                })
                        });
                    Ok(())
                }
            })
            .build()
            .await
            .unwrap();

        let stats = crawler.run([target]).await.unwrap();
        assert_eq!(stats.requests_failed, 1);
        assert_eq!(
            provider
                .stats
                .lock()
                .unwrap_or_else(|error| error.into_inner())
                .gotos
                .len(),
            1
        );
        assert!(*observed.lock().unwrap_or_else(|error| error.into_inner()));
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn handler_rotate_proxy_without_a_managed_route_is_terminal() {
    tokio::time::timeout(Duration::from_secs(30), async {
        let target = "https://example.com/no-managed-handler-route";
        let provider = FakeProvider::new(HashMap::new());
        let attempts = Arc::new(AtomicUsize::new(0));
        let terminal = Arc::new(Mutex::new(false));
        let browser_kind = BrowserKind::builder(provider.clone())
            .disable_sessions()
            .build()
            .unwrap();
        let crawler = Crawler::builder(browser_kind)
            .storage_client(storage())
            .max_request_retries(3)
            .request_handler({
                let attempts = Arc::clone(&attempts);
                move |_ctx: BrowserContext| {
                    let attempts = Arc::clone(&attempts);
                    async move {
                        attempts.fetch_add(1, Ordering::SeqCst);
                        Err(CrawlError::blocked(BlockFailure::new(
                            BlockDetection::new(BlockKind::Challenge, None),
                            BlockAction::RotateProxy,
                            BlockExecution::Browser,
                        )))
                    }
                }
            })
            .failed_request_handler({
                let terminal = Arc::clone(&terminal);
                move |ctx: FailedRequestContext| {
                    let terminal = Arc::clone(&terminal);
                    async move {
                        *terminal.lock().unwrap_or_else(|error| error.into_inner()) = ctx
                            .error
                            .block_failure()
                            .is_some_and(BlockFailure::mitigation_exhausted);
                        Ok(())
                    }
                }
            })
            .build()
            .await
            .unwrap();

        let stats = crawler.run([target]).await.unwrap();

        assert_eq!(attempts.load(Ordering::SeqCst), 1);
        assert_eq!(stats.requests_retries, 0);
        assert_eq!(stats.requests_failed, 1);
        assert_eq!(provider.stats.lock().unwrap().gotos.len(), 1);
        assert!(*terminal.lock().unwrap());
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn detector_preserves_only_observed_browser_metadata_and_cannot_rotate_a_missing_route() {
    tokio::time::timeout(Duration::from_secs(30), async {
        let cases = [
            (
                "https://example.com/no-provider-response",
                FakeBehavior {
                    no_response: true,
                    ..FakeBehavior::default()
                },
                None,
                Some("<html></html>".len()),
            ),
            (
                "https://example.com/no-provider-content",
                FakeBehavior {
                    status: Some(200),
                    content_failure: true,
                    ..FakeBehavior::default()
                },
                Some(http::StatusCode::OK),
                None,
            ),
        ];

        for (target, behavior, expected_status, expected_bytes) in cases {
            let provider = FakeProvider::new(HashMap::from([(target.to_owned(), behavior)]));
            let observed = Arc::new(Mutex::new(None));
            let browser_kind = BrowserKind::builder(provider.clone())
                .disable_sessions()
                .detect_anti_bot(Arc::new(AlwaysBlockDetector))
                .build()
                .unwrap();
            let crawler = Crawler::builder(browser_kind)
                .storage_client(storage())
                .block_policy(FixedBlockPolicy::new(BlockAction::RotateProxy))
                .max_request_retries(3)
                .request_handler(|_ctx: BrowserContext| async { Ok(()) })
                .failed_request_handler({
                    let observed = Arc::clone(&observed);
                    move |ctx: FailedRequestContext| {
                        let observed = Arc::clone(&observed);
                        async move {
                            *observed.lock().unwrap_or_else(|error| error.into_inner()) =
                                ctx.error.block_failure().map(|failure| {
                                    (
                                        failure.status,
                                        failure.response_bytes,
                                        failure.mitigation_exhausted(),
                                    )
                                });
                            Ok(())
                        }
                    }
                })
                .build()
                .await
                .unwrap();

            let stats = crawler.run([target]).await.unwrap();

            assert_eq!(stats.requests_retries, 0);
            assert_eq!(stats.requests_failed, 1);
            assert_eq!(provider.stats.lock().unwrap().gotos.len(), 1);
            assert_eq!(
                *observed.lock().unwrap(),
                Some((expected_status, expected_bytes, true))
            );
        }
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn block_policy_distinguishes_managed_direct_from_unmanaged_browser_routes() {
    tokio::time::timeout(Duration::from_secs(30), async {
        let policy = RecordingRouteAvailabilityPolicy::default();

        for managed_direct in [true, false] {
            let target = if managed_direct {
                "https://example.com/managed-direct-policy"
            } else {
                "https://example.com/unmanaged-policy"
            };
            let provider = FakeProvider::new(HashMap::new());
            let builder = BrowserKind::builder(provider)
                .disable_sessions()
                .detect_anti_bot(Arc::new(AlwaysBlockDetector));
            let browser_kind = if managed_direct {
                builder
                    .proxy(ProxyConfiguration::tiered(vec![vec![None]]))
                    .build()
                    .unwrap()
            } else {
                builder.build().unwrap()
            };
            let crawler = Crawler::builder(browser_kind)
                .storage_client(storage())
                .block_policy(policy.clone())
                .max_request_retries(0)
                .request_handler(|_ctx: BrowserContext| async { Ok(()) })
                .build()
                .await
                .unwrap();

            let stats = crawler.run([target]).await.unwrap();
            assert_eq!(stats.requests_failed, 1);
        }

        assert_eq!(
            *policy
                .observations
                .lock()
                .unwrap_or_else(|error| error.into_inner()),
            vec![(true, false), (false, false)]
        );
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn factual_status_feedback_resets_browser_recovery_without_escalating_tier() {
    tokio::time::timeout(Duration::from_secs(30), async {
        let seed = "https://example.com/status-seed";
        let success_one = "https://example.com/status-success-1";
        let blocked = "https://example.com/status-blocked";
        let success_two = "https://example.com/status-success-2";
        let verify = "https://example.com/status-verify";
        let low = url::Url::parse("http://status-low.example:8080").unwrap();
        let high = url::Url::parse("http://status-high.example:8080").unwrap();
        let provider = FakeProvider::new(HashMap::from([
            (
                seed.to_owned(),
                FakeBehavior {
                    status: Some(200),
                    ..FakeBehavior::default()
                },
            ),
            (
                success_one.to_owned(),
                FakeBehavior {
                    status: Some(200),
                    ..FakeBehavior::default()
                },
            ),
            (
                blocked.to_owned(),
                FakeBehavior {
                    status: Some(403),
                    ..FakeBehavior::default()
                },
            ),
            (
                success_two.to_owned(),
                FakeBehavior {
                    status: Some(200),
                    ..FakeBehavior::default()
                },
            ),
            (
                verify.to_owned(),
                FakeBehavior {
                    status: Some(200),
                    ..FakeBehavior::default()
                },
            ),
        ]));
        let browser_kind = BrowserKind::builder(provider.clone())
            .proxy(ProxyConfiguration::tiered_with_options(
                vec![vec![Some(low.clone())], vec![Some(high.clone())]],
                TieredProxyOptions::new().probe_after_successes(2),
            ))
            .disable_sessions()
            .build()
            .unwrap();
        let crawler = Crawler::builder(browser_kind)
            .storage_client(storage())
            .max_concurrency(1)
            .max_request_retries(0)
            .request_handler(|ctx: BrowserContext| async move {
                if ctx.request.url.path() == "/status-seed" {
                    return Err(CrawlError::blocked(BlockFailure::new(
                        BlockDetection::new(BlockKind::Challenge, None),
                        BlockAction::RotateProxy,
                        BlockExecution::Browser,
                    )));
                }
                Ok(())
            })
            .build()
            .await
            .unwrap();

        let stats = crawler
            .run([seed, success_one, blocked, success_two, verify])
            .await
            .unwrap();

        assert_eq!(stats.requests_failed, 2);
        assert_eq!(stats.requests_finished, 3);
        assert_eq!(
            provider
                .stats
                .lock()
                .unwrap_or_else(|error| error.into_inner())
                .launch_proxies,
            vec![
                Some(low.as_str().to_owned()),
                Some(high.as_str().to_owned()),
            ]
        );
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn handler_block_retry_records_fact_without_escalating_proxy_tier() {
    tokio::time::timeout(Duration::from_secs(30), async {
        let target = "https://example.com/handler-block";
        let low = url::Url::parse("http://low-proxy.example:8080").unwrap();
        let high = url::Url::parse("http://high-proxy.example:8080").unwrap();
        let provider = FakeProvider::new(HashMap::new());
        let browser_kind = BrowserKind::builder(provider)
            .proxy(ProxyConfiguration::tiered(vec![
                vec![Some(low.clone())],
                vec![Some(high)],
            ]))
            .disable_sessions()
            .build()
            .unwrap();
        let attempts = Arc::new(AtomicUsize::new(0));
        let seen_proxies = Arc::new(Mutex::new(Vec::new()));
        let handler_attempts = Arc::clone(&attempts);
        let handler_proxies = Arc::clone(&seen_proxies);
        let crawler = Crawler::builder(browser_kind)
            .storage_client(storage())
            .max_concurrency(1)
            .max_request_retries(1)
            .request_handler(move |ctx: BrowserContext| {
                let handler_attempts = Arc::clone(&handler_attempts);
                let handler_proxies = Arc::clone(&handler_proxies);
                async move {
                    handler_proxies
                        .lock()
                        .unwrap_or_else(|error| error.into_inner())
                        .push(ctx.proxy_info.as_ref().map(|proxy| proxy.url.clone()));
                    if handler_attempts.fetch_add(1, Ordering::SeqCst) == 0 {
                        let detection = BlockDetection::new(BlockKind::Challenge, None);
                        return Err(CrawlError::blocked(BlockFailure::new(
                            detection,
                            BlockAction::Retry,
                            BlockExecution::Browser,
                        )));
                    }
                    Ok(())
                }
            })
            .build()
            .await
            .unwrap();

        let stats = crawler.run([target]).await.unwrap();
        assert_eq!(stats.requests_finished, 1);
        assert_eq!(attempts.load(Ordering::SeqCst), 2);
        assert_eq!(
            *seen_proxies
                .lock()
                .unwrap_or_else(|error| error.into_inner()),
            vec![Some(low.clone()), Some(low)]
        );
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn handler_error_closes_page_and_rotates_on_session_error() {
    tokio::time::timeout(Duration::from_secs(30), async {
        let provider = FakeProvider::new(HashMap::new());
        let captured_session = Arc::new(tokio::sync::Mutex::new(None::<Arc<Session>>));
        let page_closed_before_stop = Arc::new(Mutex::new(false));
        let captured = Arc::clone(&captured_session);
        let observed_page_closed = Arc::clone(&page_closed_before_stop);
        let observed_provider = provider.clone();
        let session_options = SessionPoolOptions::default()
            .with_session_config(SessionConfig::default().with_max_error_score_scaled(1_000));
        let browser_kind = BrowserKind::builder(provider.clone())
            .session_pool(session_options)
            .build()
            .unwrap();
        let crawler = Crawler::builder(browser_kind)
            .storage_client(storage())
            .max_session_rotations(0)
            .request_handler(move |ctx: BrowserContext| {
                let captured = Arc::clone(&captured);
                async move {
                    *captured.lock().await = ctx.session.clone();
                    Err(CrawlError::session(anyhow::anyhow!("rotate")))
                }
            })
            .failed_request_handler(move |_ctx: FailedRequestContext| {
                let observed_page_closed = Arc::clone(&observed_page_closed);
                let provider = observed_provider.clone();
                async move {
                    let page_closed = wait_for_closed_pages(&provider, 1).await;
                    *observed_page_closed
                        .lock()
                        .unwrap_or_else(|error| error.into_inner()) = page_closed;
                    Ok(())
                }
            })
            .build()
            .await
            .unwrap();

        let stats = crawler
            .run(["https://example.com/handler-error"])
            .await
            .unwrap();
        assert_eq!(stats.requests_failed, 1);
        let session = captured_session.lock().await.clone().unwrap();
        assert!(!session.is_usable().await);
        assert!(
            *page_closed_before_stop
                .lock()
                .unwrap_or_else(|error| error.into_inner())
        );
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn task_timeout_cancellation_recovers_page_via_guard() {
    tokio::time::timeout(Duration::from_secs(30), async {
        let hanging = "https://example.com/hang";
        let provider = FakeProvider::new(HashMap::from([(
            hanging.to_owned(),
            FakeBehavior {
                hang: true,
                ..FakeBehavior::default()
            },
        )]));
        let mut options = AutoscaledPoolOptions::default();
        options.fixed_concurrency = Some(1);
        options.task_timeout = Some(Duration::from_millis(200));
        let page_closed_before_stop = Arc::new(Mutex::new(false));
        let observed_page_closed = Arc::clone(&page_closed_before_stop);
        let observed_provider = provider.clone();
        let crawler = Crawler::builder(kind(provider.clone()))
            .storage_client(storage())
            .autoscaled_pool_options(options)
            .max_request_retries(0)
            .request_handler(|_ctx: BrowserContext| async { Ok(()) })
            .failed_request_handler(move |_ctx: FailedRequestContext| {
                let observed_page_closed = Arc::clone(&observed_page_closed);
                let provider = observed_provider.clone();
                async move {
                    let page_closed = wait_for_closed_pages(&provider, 1).await;
                    *observed_page_closed
                        .lock()
                        .unwrap_or_else(|error| error.into_inner()) = page_closed;
                    Ok(())
                }
            })
            .build()
            .await
            .unwrap();

        let stats = crawler.run([hanging]).await.unwrap();
        assert_eq!(stats.requests_failed, 1);
        assert!(
            *page_closed_before_stop
                .lock()
                .unwrap_or_else(|error| error.into_inner())
        );
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn stop_shuts_down_pool() {
    tokio::time::timeout(Duration::from_secs(30), async {
        let provider = FakeProvider::new(HashMap::new());
        let crawler = Crawler::builder(kind(provider.clone()))
            .storage_client(storage())
            .request_handler(|_ctx: BrowserContext| async { Ok(()) })
            .build()
            .await
            .unwrap();

        let _ = crawler.run(["https://example.com/"]).await.unwrap();
        let fake = provider
            .stats
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        assert!(fake.browsers_closed >= 1);
        assert_eq!(fake.open_pages, 0);
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn owned_sessions_persist_but_shared_do_not() {
    tokio::time::timeout(Duration::from_secs(30), async {
        let owned_storage = storage();
        let owned = Crawler::builder(kind(FakeProvider::new(HashMap::new())))
            .storage_client(Arc::clone(&owned_storage))
            .request_handler(|_ctx: BrowserContext| async { Ok(()) })
            .build()
            .await
            .unwrap();
        let _ = owned.run(["https://example.com/owned"]).await.unwrap();
        let owned_kvs = owned_storage
            .open_key_value_store(Some("default"))
            .await
            .unwrap();
        assert!(
            owned_kvs
                .get::<serde_json::Value>(SESSION_POOL_PERSIST_KEY)
                .await
                .unwrap()
                .is_some()
        );

        let shared_storage = storage();
        let shared_kvs = shared_storage
            .open_key_value_store(Some("default"))
            .await
            .unwrap();
        let shared_pool = Arc::new(SessionPool::new(SessionPoolOptions::default()));
        shared_pool.attach_persistence(Arc::clone(&shared_kvs));
        let shared_kind = BrowserKind::builder(FakeProvider::new(HashMap::new()))
            .shared_session_pool(shared_pool)
            .build()
            .unwrap();
        let shared = Crawler::builder(shared_kind)
            .storage_client(Arc::clone(&shared_storage))
            .request_handler(|_ctx: BrowserContext| async { Ok(()) })
            .build()
            .await
            .unwrap();
        let _ = shared.run(["https://example.com/shared"]).await.unwrap();
        assert!(
            shared_kvs
                .get::<serde_json::Value>(SESSION_POOL_PERSIST_KEY)
                .await
                .unwrap()
                .is_none()
        );
    })
    .await
    .unwrap();
}
