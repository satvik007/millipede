//! Browser-backed crawler kind and handler context.

use std::{
    collections::HashMap,
    fmt,
    sync::{Arc, Mutex, OnceLock},
    time::Duration,
};

use anyhow::anyhow;
use futures_util::future::BoxFuture;
use millipede_core::{
    antibot::{
        AntiBotDetector, AntiBotSignals, BlockAction, BlockDetection, BlockEvidence,
        BlockExecution, BlockKind, BlockPolicyInput, DefaultAntiBotDetector, DetectionConfidence,
    },
    crawler::{
        AttemptObservation, Crawler, CrawlerEnv, CrawlerHandle, CrawlerKind, RequestEnv,
        RequestOutcome,
    },
    enqueue::EnqueueLinker,
    errors::{AntiBotTech, BlockFailure, CrawlError},
    events::CrawlerEvent,
    http_client::{HttpClient, HttpClientError, HttpStatusError, parse_retry_after_now},
    link_extraction::{ExtractedLink, LinkExtractor},
    proxy::{
        ProxyConfiguration, ProxyFeedbackDisposition, ProxyFeedbackResult, ProxyInfo, ProxyOutcome,
    },
    request::Request,
    router::HasRequest,
    session::{Session, SessionPool, SessionPoolOptions},
    storage::StorageHandle,
};

use crate::{
    BrowserError, BrowserHooks, BrowserPool, BrowserPoolOptions, BrowserPostHookCtx,
    BrowserPostNavigationHook, BrowserPreHookCtx, BrowserPreNavigationHook, BrowserProvider,
    BrowserResponse, GotoOptions, PageHandle, PageOptions, WaitUntil,
};

const PROXY_ERROR_EVIDENCE_MAX_CHARS: usize = 512;

fn proxy_error_evidence(error: &BrowserError) -> String {
    error
        .to_string()
        .chars()
        .take(PROXY_ERROR_EVIDENCE_MAX_CHARS)
        .collect()
}

struct BrowserLinkExtractor {
    page: PageHandle,
}

fn report_policy_proxy_outcome(
    page: &PageHandle,
    outcome: ProxyOutcome,
    action: &BlockAction,
) -> Option<ProxyFeedbackResult> {
    let disposition = if matches!(action, BlockAction::RotateProxy) {
        ProxyFeedbackDisposition::ApplyTransition
    } else {
        ProxyFeedbackDisposition::RecordOnly
    };
    page.report_proxy_outcome_with_disposition(outcome, disposition)
}

fn proxy_rotation_mitigation_unavailable(
    action: &BlockAction,
    result: Option<ProxyFeedbackResult>,
) -> bool {
    matches!(action, BlockAction::RotateProxy)
        && matches!(result, None | Some(ProxyFeedbackResult::Unavailable { .. }))
}

fn enrich_hook_block_failure(
    error: &mut CrawlError,
    session: Option<&Arc<Session>>,
    proxy_info: Option<&ProxyInfo>,
) {
    let CrawlError::Blocked(failure) = error else {
        return;
    };
    if failure.session_id.is_none() {
        failure.session_id = session.map(|session| session.id().clone());
    }
    if failure.proxy_info.is_none() {
        failure.proxy_info = proxy_info.cloned();
    }
}

#[async_trait::async_trait]
impl LinkExtractor for BrowserLinkExtractor {
    async fn extract(&self, selector: Option<&str>) -> Result<Vec<ExtractedLink>, CrawlError> {
        self.page
            .evaluate_anchors(selector)
            .await
            .map_err(BrowserError::classify)
            .map(|urls| {
                urls.into_iter()
                    .map(|url| ExtractedLink {
                        url: url.to_string(),
                        base: None,
                    })
                    .collect()
            })
    }
}

/// Per-request context produced by [`BrowserKind`].
///
/// This matches the browser context in INTERFACE §4.2 except that the proposed `log: Log` field
/// is omitted because no `Log` type exists; use `tracing` macros in the meantime.
#[derive(Clone)]
#[non_exhaustive]
pub struct BrowserContext {
    /// Crawl request that produced this context.
    pub request: Arc<Request>,
    /// Live browser page.
    ///
    /// Cloning the context shares the same underlying page. Every clone uses the page handle's
    /// common at-most-once close state, so cleanup cannot close the provider page twice.
    pub page: PageHandle,
    /// Navigation response metadata, when exposed by the provider.
    pub response: Option<BrowserResponse>,
    /// Session used for this attempt, if sessions are enabled.
    pub session: Option<Arc<Session>>,
    /// Proxy owned by the browser containing this page.
    ///
    /// Browser proxies are applied at browser launch, not per navigation. This is therefore the
    /// owning browser's exact proxy. An explicit retry rotation makes the pool select a new proxy
    /// affinity and recycle or launch a compatible browser before the next navigation.
    pub proxy_info: Option<ProxyInfo>,
    /// DOM-aware URL enqueue helper linked to the running crawler.
    pub enqueue: EnqueueLinker,
    /// Open default storage resources.
    pub storage: StorageHandle,
    /// HTTP client for out-of-band requests made during browser flows.
    pub send_request: Arc<dyn HttpClient>,
    /// Weak handle back to the running crawler.
    pub crawler: CrawlerHandle,
}

impl HasRequest for BrowserContext {
    fn request(&self) -> &Request {
        &self.request
    }
}

impl fmt::Debug for BrowserContext {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("BrowserContext")
            .field("request", &self.request)
            .field("page", &self.page)
            .field("response", &self.response)
            .field("session", &self.session)
            .field("proxy_info", &self.proxy_info)
            .field("enqueue", &self.enqueue)
            .field("storage", &self.storage)
            .field("send_request", &"<dyn HttpClient>")
            .field("crawler", &self.crawler)
            .finish()
    }
}

enum SessionMode {
    Disabled,
    Owned(Arc<SessionPool>),
    Shared(Arc<SessionPool>),
}

/// Browser fetching behavior used by [`BrowserCrawler`].
///
/// Session persistence has explicit ownership semantics. An owned pool is attached to crawler
/// storage, restored in [`CrawlerKind::start`], persisted on `PersistState`, and persisted once
/// more during [`CrawlerKind::stop`]. A shared pool is used for session selection and cookie
/// synchronization only: the sharing owner (for example, a smart kind) must restore and persist
/// it. This prevents double restore and double persistence when kinds share one pool.
pub struct BrowserKind<P: BrowserProvider> {
    pool: BrowserPool<P>,
    sessions: SessionMode,
    send_request: Arc<dyn HttpClient>,
    retry_status_codes: Vec<u16>,
    retry_server_errors: bool,
    session_status_codes: Vec<u16>,
    goto: GotoOptions,
    pre_hooks: Vec<BrowserPreNavigationHook>,
    post_hooks: Vec<BrowserPostNavigationHook>,
    snapshot_errors: bool,
    storage: OnceLock<StorageHandle>,
    persist_task: Mutex<Option<tokio::task::JoinHandle<()>>>,
    detect_anti_bot: Option<Arc<dyn AntiBotDetector>>,
    failed_observations: Mutex<HashMap<String, AttemptObservation>>,
}

impl<P: BrowserProvider> BrowserKind<P> {
    /// Starts configuring a browser crawler kind backed by `provider`.
    pub fn builder(provider: P) -> BrowserKindBuilder<P> {
        BrowserKindBuilder::new(provider)
    }

    fn session_pool(&self) -> Option<&Arc<SessionPool>> {
        match &self.sessions {
            SessionMode::Disabled => None,
            SessionMode::Owned(pool) | SessionMode::Shared(pool) => Some(pool),
        }
    }

    async fn close_after_error(&self, page: &PageHandle, reason: &'static str) {
        if let Err(close_error) = page.close().await {
            tracing::warn!(%close_error, "failed to close page after {reason}");
        }
    }

    fn remember_attempt(&self, request: &Request, observation: AttemptObservation) {
        self.failed_observations
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .insert(request.unique_key.clone(), observation);
    }

    fn take_attempt(&self, request: &Request) -> AttemptObservation {
        self.failed_observations
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .remove(&request.unique_key)
            .unwrap_or_default()
    }

    async fn classify_status(
        &self,
        status: http::StatusCode,
        retry_after: Option<Duration>,
        session: Option<&Arc<Session>>,
    ) -> Result<(), CrawlError> {
        let status_error = || {
            let error = HttpStatusError::new(status);
            match retry_after {
                Some(retry_after) => error.with_retry_after(retry_after),
                None => error,
            }
        };
        let code = status.as_u16();
        if self.session_status_codes.contains(&code) {
            if let Some(session) = session {
                session.retire().await;
                return Err(CrawlError::session(status_error()));
            }
            return Err(CrawlError::non_retryable(status_error()));
        }
        if self.retry_status_codes.contains(&code)
            || (self.retry_server_errors && status.is_server_error())
        {
            return Err(CrawlError::retry(status_error()));
        }
        if !status.is_success() && !status.is_redirection() {
            return Err(CrawlError::non_retryable(status_error()));
        }
        if let Some(session) = session {
            session.mark_good().await;
        }
        Ok(())
    }

    fn is_factual_block_status(&self, status: http::StatusCode) -> bool {
        let code = status.as_u16();
        self.session_status_codes.contains(&code) || matches!(code, 401 | 403 | 429)
    }

    pub(crate) async fn execute_with_session(
        &self,
        env: RequestEnv<'_>,
        session: Option<Arc<Session>>,
    ) -> Result<BrowserContext, CrawlError> {
        let mut attempt_observation = AttemptObservation::default();
        attempt_observation.session_id = session.as_ref().map(|session| session.id().clone());
        self.remember_attempt(&env.request, attempt_observation.clone());
        let mut page_opts = PageOptions::new()
            .with_request(Arc::clone(&env.request))
            .with_proxy_rotation(env.overrides.proxy_rotation);
        if let Some(session) = &session {
            page_opts = page_opts.with_session(Arc::clone(session));
        }
        let page = self
            .pool
            .new_page(page_opts)
            .await
            .map_err(BrowserError::classify)?;
        attempt_observation.proxy_info = page.proxy_info().cloned();
        self.remember_attempt(&env.request, attempt_observation.clone());
        for hook in &self.pre_hooks {
            let context = BrowserPreHookCtx {
                request: &env.request,
                page: &page,
                session: session.as_deref(),
                proxy: page.proxy_info(),
            };
            if let Err(mut error) = hook(context).await {
                enrich_hook_block_failure(&mut error, session.as_ref(), page.proxy_info());
                if let Some(failure) = error.block_failure() {
                    let feedback =
                        report_policy_proxy_outcome(&page, ProxyOutcome::Blocked, &failure.action);
                    if proxy_rotation_mitigation_unavailable(&failure.action, feedback) {
                        failure.mark_mitigation_exhausted();
                    }
                    if matches!(failure.action, BlockAction::RotateIdentity) {
                        if let Some(session) = &session {
                            session.retire().await;
                        }
                    }
                } else {
                    let _ = page.report_proxy_outcome(ProxyOutcome::Abandoned);
                }
                self.close_after_error(&page, "pre-navigation hook error")
                    .await;
                return Err(error);
            }
        }
        let response = match page.goto(&env.request.url, self.goto.clone()).await {
            Ok(response) => response,
            Err(error) => {
                let proxy_plausible = matches!(
                    &error,
                    BrowserError::Navigation { .. } | BrowserError::NavigationTimeout { .. }
                );
                if page.has_proxy_selection() && proxy_plausible {
                    let detection =
                        BlockDetection::new(BlockKind::ProxyFailure, Some(AntiBotTech::Unknown))
                            .with_confidence(DetectionConfidence::Strong)
                            .with_evidence(BlockEvidence::Custom(proxy_error_evidence(&error)));
                    let mut policy_input =
                        BlockPolicyInput::new(&env.request, &detection, BlockExecution::Browser)
                            .with_proxy_selection_available(page.has_proxy_selection())
                            .with_browser_available(false);
                    if let Some(proxy_info) = page.proxy_info() {
                        policy_input = policy_input.with_proxy_info(proxy_info);
                    }
                    if let Some(session) = &session {
                        policy_input = policy_input.with_session_id(session.id());
                    }
                    let action = env.block_policy.decide(&policy_input);
                    if matches!(action, BlockAction::RotateIdentity) {
                        if let Some(session) = &session {
                            session.retire().await;
                        }
                    }
                    let mut failure = BlockFailure::new(detection, action, BlockExecution::Browser);
                    if let Some(proxy_info) = page.proxy_info() {
                        failure = failure.with_proxy_info(proxy_info.clone());
                    }
                    if let Some(session) = &session {
                        failure = failure.with_session(Arc::clone(session));
                    }
                    let feedback = report_policy_proxy_outcome(
                        &page,
                        ProxyOutcome::TransportFailure,
                        &failure.action,
                    );
                    if proxy_rotation_mitigation_unavailable(&failure.action, feedback) {
                        failure.mark_mitigation_exhausted();
                    }
                    self.close_after_error(&page, "navigation error").await;
                    return Err(CrawlError::blocked(failure));
                }
                let _ = page.report_proxy_outcome(ProxyOutcome::Abandoned);
                self.close_after_error(&page, "navigation error").await;
                return Err(error.classify());
            }
        };
        attempt_observation.status = response.as_ref().and_then(|response| response.status);
        attempt_observation.loaded_url = response
            .as_ref()
            .and_then(|response| response.url.clone())
            .or_else(|| Some(env.request.url.clone()));
        self.remember_attempt(&env.request, attempt_observation.clone());
        let retry_after = response
            .as_ref()
            .and_then(|response| parse_retry_after_now(&response.headers));
        if let Some(detector) = &self.detect_anti_bot {
            let body = match page.content().await {
                Ok(body) => Some(body.into_bytes()),
                Err(error) => {
                    tracing::warn!(%error, "could not inspect browser response body for blocking");
                    None
                }
            };
            attempt_observation.response_bytes = body.as_ref().map(Vec::len);
            self.remember_attempt(&env.request, attempt_observation);
            let empty_headers = http::HeaderMap::new();
            let observed_status = response.as_ref().and_then(|response| response.status);
            let status = observed_status.unwrap_or(http::StatusCode::OK);
            let headers = response
                .as_ref()
                .map(|response| &response.headers)
                .unwrap_or(&empty_headers);
            let final_url = response
                .as_ref()
                .and_then(|response| response.url.as_ref())
                .unwrap_or(&env.request.url);
            let signal_body = body.as_deref().unwrap_or_default();
            let signals = AntiBotSignals::new(status, headers, signal_body, final_url);
            if let Some(detection) = detector.classify(&signals) {
                let mut policy_input =
                    BlockPolicyInput::new(&env.request, &detection, BlockExecution::Browser)
                        .with_proxy_selection_available(page.has_proxy_selection())
                        .with_browser_available(false);
                if let Some(status) = observed_status {
                    policy_input = policy_input.with_status(status);
                }
                if let Some(body) = &body {
                    policy_input = policy_input.with_response_bytes(body.len());
                }
                if let Some(session) = &session {
                    policy_input = policy_input.with_session_id(session.id());
                }
                if let Some(proxy_info) = page.proxy_info() {
                    policy_input = policy_input.with_proxy_info(proxy_info);
                }
                if let Some(retry_after) = retry_after {
                    policy_input = policy_input.with_retry_after(retry_after);
                }
                let action = env.block_policy.decide(&policy_input);
                if matches!(action, BlockAction::RotateIdentity) {
                    if let Some(session) = &session {
                        session.retire().await;
                    }
                }
                let mut failure = BlockFailure::new(detection, action, BlockExecution::Browser);
                if let Some(status) = observed_status {
                    failure = failure.with_status(status);
                }
                if let Some(body) = &body {
                    failure = failure.with_response_bytes(body.len());
                }
                if let Some(session) = &session {
                    failure = failure.with_session(Arc::clone(session));
                }
                if let Some(proxy_info) = page.proxy_info() {
                    failure = failure.with_proxy_info(proxy_info.clone());
                }
                if let Some(retry_after) = retry_after {
                    failure = failure.with_retry_after(retry_after);
                }
                let feedback =
                    report_policy_proxy_outcome(&page, ProxyOutcome::Blocked, &failure.action);
                if proxy_rotation_mitigation_unavailable(&failure.action, feedback) {
                    failure.mark_mitigation_exhausted();
                }
                self.close_after_error(&page, "anti-bot detection").await;
                return Err(CrawlError::blocked(failure));
            }
        }
        if let Some(status) = response.as_ref().and_then(|response| response.status) {
            if let Err(error) = self
                .classify_status(status, retry_after, session.as_ref())
                .await
            {
                if self.is_factual_block_status(status) {
                    let _ = page.report_proxy_outcome_with_disposition(
                        ProxyOutcome::Blocked,
                        ProxyFeedbackDisposition::RecordOnly,
                    );
                } else {
                    let _ = page.report_proxy_outcome(ProxyOutcome::Abandoned);
                }
                self.close_after_error(&page, "HTTP status error").await;
                return Err(error);
            }
        } else if let Some(session) = &session {
            session.mark_good().await;
        }
        for hook in &self.post_hooks {
            let context = BrowserPostHookCtx {
                request: &env.request,
                page: &page,
                response: response.as_ref(),
                session: session.as_deref(),
                proxy: page.proxy_info(),
            };
            if let Err(mut error) = hook(context).await {
                enrich_hook_block_failure(&mut error, session.as_ref(), page.proxy_info());
                if let Some(failure) = error.block_failure() {
                    let feedback =
                        report_policy_proxy_outcome(&page, ProxyOutcome::Blocked, &failure.action);
                    if proxy_rotation_mitigation_unavailable(&failure.action, feedback) {
                        failure.mark_mitigation_exhausted();
                    }
                    if matches!(failure.action, BlockAction::RotateIdentity) {
                        if let Some(session) = &session {
                            session.retire().await;
                        }
                    }
                } else {
                    let _ = page.report_proxy_outcome(ProxyOutcome::Abandoned);
                }
                self.close_after_error(&page, "post-navigation hook error")
                    .await;
                return Err(error);
            }
        }
        let storage = match self.storage.get().cloned() {
            Some(storage) => storage,
            None => {
                let _ = page.report_proxy_outcome(ProxyOutcome::Abandoned);
                self.close_after_error(&page, "storage initialization error")
                    .await;
                return Err(CrawlError::critical(anyhow!(
                    "BrowserKind::execute before start"
                )));
            }
        };
        let enqueue = EnqueueLinker::with_extractor(
            env.crawler.clone(),
            &env.request,
            Arc::new(BrowserLinkExtractor { page: page.clone() }),
        );
        Ok(BrowserContext {
            request: env.request.clone(),
            proxy_info: page.proxy_info().cloned(),
            page,
            response,
            session,
            enqueue,
            storage,
            send_request: self.send_request.clone(),
            crawler: env.crawler,
        })
    }
}

/// Configures a [`BrowserKind`].
#[must_use = "builders do nothing unless consumed by build"]
pub struct BrowserKindBuilder<P: BrowserProvider> {
    provider: P,
    pool_options: BrowserPoolOptions<P::LaunchOptions>,
    session_pool: Option<SessionPoolOptions>,
    shared_sessions: Option<Arc<SessionPool>>,
    http_client: Option<Arc<dyn HttpClient>>,
    retry_status_codes: Vec<u16>,
    retry_server_errors: bool,
    session_status_codes: Vec<u16>,
    navigation_timeout: Duration,
    wait_until: WaitUntil,
    pre_hooks: Vec<BrowserPreNavigationHook>,
    post_hooks: Vec<BrowserPostNavigationHook>,
    snapshot_errors: bool,
    detect_anti_bot: Option<Arc<dyn AntiBotDetector>>,
}

impl<P: BrowserProvider> BrowserKindBuilder<P> {
    fn new(provider: P) -> Self {
        let pool_options = BrowserPoolOptions::default()
            .with_hooks(BrowserHooks::default().with_session_cookie_sync());
        Self {
            provider,
            pool_options,
            session_pool: Some(SessionPoolOptions::default()),
            shared_sessions: None,
            http_client: None,
            retry_status_codes: vec![408, 429],
            retry_server_errors: true,
            session_status_codes: vec![401, 403],
            navigation_timeout: Duration::from_secs(30),
            wait_until: WaitUntil::Load,
            pre_hooks: Vec::new(),
            post_hooks: Vec::new(),
            snapshot_errors: false,
            detect_anti_bot: None,
        }
    }

    /// Replaces all browser-pool options.
    pub fn pool_options(mut self, options: BrowserPoolOptions<P::LaunchOptions>) -> Self {
        self.pool_options = options;
        self
    }

    /// Replaces provider-specific launch options.
    pub fn launch_options(mut self, options: P::LaunchOptions) -> Self {
        self.pool_options.launch_options = options;
        self
    }

    /// Sets the maximum simultaneously open pages in one browser.
    pub fn max_open_pages_per_browser(mut self, value: usize) -> Self {
        self.pool_options.max_open_pages_per_browser = value;
        self
    }

    /// Sets the created-page count after which a browser retires.
    pub fn retire_browser_after_page_count(mut self, value: u64) -> Self {
        self.pool_options.retire_browser_after_page_count = value;
        self
    }

    /// Sets the maximum number of live or launching browsers.
    pub fn max_browsers(mut self, value: usize) -> Self {
        self.pool_options.max_browsers = Some(value);
        self
    }

    /// Sets the proxy configuration applied once per browser launch.
    pub fn proxy(mut self, proxy: ProxyConfiguration) -> Self {
        self.pool_options.proxy = Some(proxy);
        self
    }

    /// Replaces the browser-pool hooks.
    ///
    /// This replaces the default session cookie synchronization hooks too. Add them explicitly
    /// with [`BrowserHooks::with_session_cookie_sync`] when custom hooks still need that behavior.
    pub fn hooks(mut self, hooks: BrowserHooks) -> Self {
        self.pool_options.hooks = hooks;
        self
    }

    /// Enables an owned session pool with the supplied options.
    pub fn session_pool(mut self, options: SessionPoolOptions) -> Self {
        self.session_pool = Some(options);
        self.shared_sessions = None;
        self
    }

    /// Disables browser sessions and cookie synchronization.
    pub fn disable_sessions(mut self) -> Self {
        self.session_pool = None;
        self.shared_sessions = None;
        self
    }

    /// Uses a session pool whose persistence lifecycle is managed by its sharing owner.
    pub fn shared_session_pool(mut self, pool: Arc<SessionPool>) -> Self {
        self.shared_sessions = Some(pool);
        self
    }

    /// Injects the HTTP transport exposed as [`BrowserContext::send_request`].
    pub fn http_client(mut self, client: Arc<dyn HttpClient>) -> Self {
        self.http_client = Some(client);
        self
    }

    /// Replaces the exact status codes classified as ordinary retries.
    pub fn retry_status_codes(mut self, codes: impl IntoIterator<Item = u16>) -> Self {
        self.retry_status_codes = codes.into_iter().collect();
        self
    }

    /// Controls whether every 5xx response is retried.
    pub fn retry_server_errors(mut self, enabled: bool) -> Self {
        self.retry_server_errors = enabled;
        self
    }

    /// Replaces statuses that mark and rotate a session.
    pub fn session_status_codes(mut self, codes: impl IntoIterator<Item = u16>) -> Self {
        self.session_status_codes = codes.into_iter().collect();
        self
    }

    /// Enables rendered response inspection with a caller-supplied anti-bot detector.
    pub fn detect_anti_bot(mut self, detector: Arc<dyn AntiBotDetector>) -> Self {
        self.detect_anti_bot = Some(detector);
        self
    }

    /// Opts into the default rendered-response anti-bot detector.
    pub fn detect_anti_bot_default(self) -> Self {
        self.detect_anti_bot(Arc::new(DefaultAntiBotDetector::new()))
    }

    /// Sets the browser navigation deadline.
    pub fn navigation_timeout(mut self, timeout: Duration) -> Self {
        self.navigation_timeout = timeout;
        self
    }

    /// Sets the browser lifecycle event awaited after navigation.
    pub fn wait_until(mut self, wait_until: WaitUntil) -> Self {
        self.wait_until = wait_until;
        self
    }

    /// Appends a hook that runs after page creation and before navigation.
    pub fn pre_navigation_hook<F>(mut self, hook: F) -> Self
    where
        F: for<'a> Fn(BrowserPreHookCtx<'a>) -> BoxFuture<'a, Result<(), CrawlError>>
            + Send
            + Sync
            + 'static,
    {
        self.pre_hooks.push(Arc::new(hook));
        self
    }

    /// Appends a hook that runs after navigation and status classification.
    pub fn post_navigation_hook<F>(mut self, hook: F) -> Self
    where
        F: for<'a> Fn(BrowserPostHookCtx<'a>) -> BoxFuture<'a, Result<(), CrawlError>>
            + Send
            + Sync
            + 'static,
    {
        self.post_hooks.push(Arc::new(hook));
        self
    }

    /// Controls whether handler failures persist page HTML and a PNG screenshot.
    pub fn snapshot_errors_on_failure(mut self, enabled: bool) -> Self {
        self.snapshot_errors = enabled;
        self
    }

    /// Builds the kind, constructing a typed-error HTTP client when none was injected.
    pub fn build(self) -> Result<BrowserKind<P>, HttpClientError> {
        let send_request = match self.http_client {
            Some(client) => client,
            None => Arc::new(millipede_http::ReqwestClient::new()?),
        };
        let sessions = if let Some(pool) = self.shared_sessions {
            SessionMode::Shared(pool)
        } else if let Some(options) = self.session_pool {
            SessionMode::Owned(Arc::new(SessionPool::new(options)))
        } else {
            SessionMode::Disabled
        };
        Ok(BrowserKind {
            pool: BrowserPool::new(self.provider, self.pool_options),
            sessions,
            send_request,
            retry_status_codes: self.retry_status_codes,
            retry_server_errors: self.retry_server_errors,
            session_status_codes: self.session_status_codes,
            goto: GotoOptions::default()
                .with_timeout(self.navigation_timeout)
                .with_wait_until(self.wait_until),
            pre_hooks: self.pre_hooks,
            post_hooks: self.post_hooks,
            snapshot_errors: self.snapshot_errors,
            storage: OnceLock::new(),
            persist_task: Mutex::new(None),
            detect_anti_bot: self.detect_anti_bot,
            failed_observations: Mutex::new(HashMap::new()),
        })
    }
}

/// A crawler using [`BrowserKind`] to render requests in browser pages.
pub type BrowserCrawler<P> = Crawler<BrowserKind<P>>;

impl<P: BrowserProvider> CrawlerKind for BrowserKind<P> {
    type Context = BrowserContext;

    fn start<'a>(&'a self, env: &'a CrawlerEnv) -> BoxFuture<'a, Result<(), CrawlError>> {
        Box::pin(async move {
            let client = env.storage_client().cloned().ok_or_else(|| {
                CrawlError::non_retryable(anyhow!("BrowserKind requires a storage client"))
            })?;
            let kvs = match env.kvs() {
                Some(kvs) => kvs.clone(),
                None => client
                    .open_key_value_store(Some(env.config().default_key_value_store_id()))
                    .await
                    .map_err(|error| CrawlError::retry(anyhow!(error)))?,
            };
            let dataset = client
                .open_dataset(Some(env.config().default_dataset_id()))
                .await
                .map_err(|error| CrawlError::retry(anyhow!(error)))?;
            let queue = env.request_queue().clone();
            let _ = self
                .storage
                .set(StorageHandle::new(client, dataset, kvs.clone(), queue));

            if let SessionMode::Owned(pool) = &self.sessions {
                pool.attach_persistence(kvs);
                pool.restore().await?;
                let pool = Arc::clone(pool);
                let mut events = env.events().subscribe();
                let task = tokio::spawn(async move {
                    loop {
                        match events.recv().await {
                            Ok(CrawlerEvent::PersistState { .. }) => {
                                if let Err(error) = pool.persist().await {
                                    tracing::warn!(%error, "session pool persistence failed");
                                }
                            }
                            Ok(CrawlerEvent::Exiting | CrawlerEvent::Aborting) => break,
                            Ok(_) | Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => {}
                            Err(tokio::sync::broadcast::error::RecvError::Closed) => break,
                        }
                    }
                });
                *self
                    .persist_task
                    .lock()
                    .unwrap_or_else(|error| error.into_inner()) = Some(task);
            }
            Ok(())
        })
    }

    fn execute<'a>(
        &'a self,
        env: RequestEnv<'a>,
    ) -> BoxFuture<'a, Result<Self::Context, CrawlError>> {
        Box::pin(async move {
            let session = if let Some(pool) = self.session_pool() {
                Some(pool.session(env.overrides.session_id.as_ref()).await)
            } else {
                None
            };
            self.execute_with_session(env, session).await
        })
    }

    fn observe(&self, ctx: &Self::Context) -> AttemptObservation {
        let _ = self.take_attempt(&ctx.request);
        let mut observation = AttemptObservation::default();
        observation.status = ctx.response.as_ref().and_then(|response| response.status);
        observation.loaded_url = ctx
            .response
            .as_ref()
            .and_then(|response| response.url.clone())
            .or_else(|| Some(ctx.request.url.clone()));
        observation.session_id = ctx.session.as_ref().map(|session| session.id().clone());
        observation.proxy_info = ctx.proxy_info.clone();
        observation.response_bytes = None;
        observation
    }

    fn observe_error(&self, request: &Request, _error: &CrawlError) -> AttemptObservation {
        self.take_attempt(request)
    }

    fn cleanup(
        &self,
        outcome: RequestOutcome<Self::Context>,
    ) -> BoxFuture<'_, Result<(), CrawlError>> {
        Box::pin(async move {
            match outcome {
                RequestOutcome::Handled(ctx) => {
                    let _ = ctx.page.report_proxy_outcome(ProxyOutcome::Success);
                    if let Err(error) = ctx.page.close().await {
                        tracing::warn!(%error, "failed to close handled browser page");
                    }
                }
                RequestOutcome::HandlerFailed { ctx, error } => {
                    if let Some(failure) = error.block_failure() {
                        let feedback = report_policy_proxy_outcome(
                            &ctx.page,
                            ProxyOutcome::Blocked,
                            &failure.action,
                        );
                        if proxy_rotation_mitigation_unavailable(&failure.action, feedback) {
                            failure.mark_mitigation_exhausted();
                        }
                    } else {
                        let _ = ctx.page.report_proxy_outcome(ProxyOutcome::Abandoned);
                    }
                    if let Some(session) = &ctx.session {
                        if error.block_failure().is_some_and(|failure| {
                            matches!(failure.action, BlockAction::RotateIdentity)
                        }) {
                            session.retire().await;
                        } else if error.rotates_session() {
                            session.mark_bad().await;
                        }
                    }
                    if self.snapshot_errors {
                        let snapshotter = millipede_core::snapshot::ErrorSnapshotter::new(
                            ctx.storage.key_value_store().clone(),
                        );
                        match ctx.page.content().await {
                            Ok(html) => {
                                if let Err(error) = snapshotter
                                    .capture(
                                        &ctx.request,
                                        "html",
                                        bytes::Bytes::from(html),
                                        "text/html",
                                    )
                                    .await
                                {
                                    tracing::warn!(%error, "error HTML snapshot capture failed");
                                }
                            }
                            Err(error) => {
                                tracing::warn!(%error, "error snapshot content() failed");
                            }
                        }
                        match ctx
                            .page
                            .screenshot(crate::ScreenshotOptions::default())
                            .await
                        {
                            Ok(png) => {
                                if let Err(error) = snapshotter
                                    .capture(&ctx.request, "png", png, "image/png")
                                    .await
                                {
                                    tracing::warn!(%error, "error screenshot capture failed");
                                }
                            }
                            Err(error) => {
                                tracing::warn!(%error, "error snapshot screenshot() failed");
                            }
                        }
                    }
                    if let Err(error) = ctx.page.close().await {
                        tracing::warn!(%error, "failed to close browser page after handler error");
                    }
                }
                RequestOutcome::ExecuteFailed { .. } => {
                    // Ordinary execute failures close their page before returning. If execute is
                    // cancelled, the last PageHandle drop schedules the pool close worker, whose
                    // strong command reference completes cleanup independently of this future.
                }
            }
            Ok(())
        })
    }

    fn stop<'a>(&'a self, _env: &'a CrawlerEnv) -> BoxFuture<'a, Result<(), CrawlError>> {
        Box::pin(async move {
            if let Some(task) = self
                .persist_task
                .lock()
                .unwrap_or_else(|error| error.into_inner())
                .take()
            {
                task.abort();
            }
            if let SessionMode::Owned(pool) = &self.sessions {
                if let Err(error) = pool.persist().await {
                    tracing::warn!(%error, "final session pool persistence failed");
                }
            }
            if let Err(error) = self.pool.shutdown().await {
                tracing::warn!(%error, "browser pool shutdown failed");
            }
            Ok(())
        })
    }
}
