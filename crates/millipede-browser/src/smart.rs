//! HTTP-first crawler kind with selective browser promotion.

use std::{
    collections::HashSet,
    fmt,
    sync::{Arc, Mutex},
};

use futures_util::future::BoxFuture;
use millipede_core::{
    antibot::{AntiBotDetector, BlockAction, DefaultAntiBotDetector},
    crawler::{
        AttemptObservation, Crawler, CrawlerEnv, CrawlerHandle, CrawlerKind, RequestEnv,
        RequestOutcome,
    },
    enqueue::EnqueueLinker,
    errors::CrawlError,
    events::CrawlerEvent,
    http_client::HttpClientError,
    proxy::{ProxyFeedbackDisposition, ProxyOutcome},
    request::Request,
    router::HasRequest,
    session::{SessionPool, SessionPoolOptions},
    storage::StorageHandle,
};
use millipede_html::{HtmlContext, HtmlKind, HtmlKindBuilder};

use crate::{
    BrowserContext, BrowserKind, BrowserKindBuilder, BrowserProvider,
    detect::{
        BrowserPromotionDetector, DefaultPromotionDetector, HttpAttemptSnapshot, PromotionReason,
    },
};

/// A context produced by either the HTTP/HTML or browser execution path.
// Both variants own callback state. Boxing one would add an allocation to every
// smart-crawler callback and make the public matching API less ergonomic.
#[allow(clippy::large_enum_variant)]
#[derive(Clone)]
#[non_exhaustive]
pub enum SmartContext {
    /// Successful HTTP response with parsed HTML.
    Http(HtmlContext),
    /// Browser-rendered page.
    Browser(BrowserContext),
}

impl SmartContext {
    /// Returns the request that produced this context.
    pub fn request(&self) -> &Request {
        HasRequest::request(self)
    }

    /// Returns this context's URL-enqueue helper.
    pub fn enqueue(&self) -> &EnqueueLinker {
        match self {
            Self::Http(ctx) => &ctx.enqueue,
            Self::Browser(ctx) => &ctx.enqueue,
        }
    }

    /// Returns this context's open storage handles.
    pub fn storage(&self) -> &StorageHandle {
        match self {
            Self::Http(ctx) => &ctx.storage,
            Self::Browser(ctx) => &ctx.storage,
        }
    }

    /// Returns the weak handle to the running crawler.
    pub fn crawler(&self) -> &CrawlerHandle {
        match self {
            Self::Http(ctx) => &ctx.crawler,
            Self::Browser(ctx) => &ctx.crawler,
        }
    }

    /// Borrows the HTTP context when this request stayed on the HTTP path.
    pub fn as_http(&self) -> Option<&HtmlContext> {
        match self {
            Self::Http(ctx) => Some(ctx),
            Self::Browser(_) => None,
        }
    }

    /// Borrows the browser context when this request was promoted.
    pub fn as_browser(&self) -> Option<&BrowserContext> {
        match self {
            Self::Http(_) => None,
            Self::Browser(ctx) => Some(ctx),
        }
    }

    /// Returns whether this request executed through a browser.
    pub fn is_browser(&self) -> bool {
        matches!(self, Self::Browser(_))
    }
}

impl HasRequest for SmartContext {
    fn request(&self) -> &Request {
        match self {
            Self::Http(ctx) => ctx.request(),
            Self::Browser(ctx) => ctx.request(),
        }
    }
}

impl fmt::Debug for SmartContext {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Http(ctx) => formatter
                .debug_tuple("SmartContext::Http")
                .field(ctx)
                .finish(),
            Self::Browser(ctx) => formatter
                .debug_tuple("SmartContext::Browser")
                .field(ctx)
                .finish(),
        }
    }
}

/// HTTP-first execution with conservative browser promotion.
///
/// On the success path the detector inspects the response body and never promotes on status
/// alone. On the error path `HttpKind` has already classified statuses such as 403 and 503 before
/// an HTML context exists, so [`CrawlError::http_status`] is the only available signal. The
/// default status list is deliberately small (`[403, 503]`): 429 means rate limiting, which a
/// browser does not fix. The list is configurable, and sticky per-host promotion bounds repeated
/// HTTP-first costs.
pub struct SmartKind<P: BrowserProvider> {
    html: HtmlKind,
    browser: BrowserKind<P>,
    detector: Arc<dyn BrowserPromotionDetector>,
    promote_status_codes: Vec<u16>,
    sticky: bool,
    promoted_hosts: Mutex<HashSet<String>>,
    sessions: Option<Arc<SessionPool>>,
    persist_task: Mutex<Option<tokio::task::JoinHandle<()>>>,
}

impl<P: BrowserProvider> SmartKind<P> {
    /// Starts configuring smart HTTP-first crawling backed by `provider`.
    pub fn builder(provider: P) -> SmartKindBuilder<P> {
        SmartKindBuilder::new(provider)
    }

    fn record_promoted_host(&self, host: Option<String>) {
        if self.sticky {
            if let Some(host) = host {
                self.promoted_hosts
                    .lock()
                    .unwrap_or_else(|error| error.into_inner())
                    .insert(host);
            }
        }
    }
}

/// Configures [`SmartKind`].
#[must_use = "builders do nothing unless consumed by build"]
pub struct SmartKindBuilder<P: BrowserProvider> {
    html: HtmlKindBuilder,
    browser: BrowserKindBuilder<P>,
    detector: Arc<dyn BrowserPromotionDetector>,
    promote_status_codes: Vec<u16>,
    sticky: bool,
    session_pool: Option<SessionPoolOptions>,
}

impl<P: BrowserProvider> SmartKindBuilder<P> {
    fn new(provider: P) -> Self {
        Self {
            html: HtmlKind::builder(),
            browser: BrowserKind::builder(provider),
            detector: Arc::new(DefaultPromotionDetector::default()),
            promote_status_codes: vec![403, 503],
            sticky: true,
            session_pool: Some(SessionPoolOptions::default()),
        }
    }

    /// Replaces the complete HTML-kind configuration.
    pub fn html_kind(mut self, builder: HtmlKindBuilder) -> Self {
        self.html = builder;
        self
    }

    /// Replaces the complete browser-kind configuration.
    pub fn browser_kind(mut self, builder: BrowserKindBuilder<P>) -> Self {
        self.browser = builder;
        self
    }

    /// Replaces the browser-promotion detector.
    pub fn detector<D: BrowserPromotionDetector>(mut self, detector: D) -> Self {
        self.detector = Arc::new(detector);
        self
    }

    /// Installs one typed anti-bot detector on both HTTP and browser execution paths.
    pub fn detect_anti_bot(mut self, detector: Arc<dyn AntiBotDetector>) -> Self {
        self.html = self.html.detect_anti_bot(Arc::clone(&detector));
        self.browser = self.browser.detect_anti_bot(detector);
        self
    }

    /// Opts both execution paths into the default typed anti-bot detector.
    pub fn detect_anti_bot_default(self) -> Self {
        self.detect_anti_bot(Arc::new(DefaultAntiBotDetector::new()))
    }

    /// Replaces HTTP error statuses that trigger browser promotion.
    pub fn promote_status_codes(mut self, codes: impl IntoIterator<Item = u16>) -> Self {
        self.promote_status_codes = codes.into_iter().collect();
        self
    }

    /// Controls whether one promotion makes subsequent requests to that host browser-first.
    pub fn sticky_promotion(mut self, enabled: bool) -> Self {
        self.sticky = enabled;
        self
    }

    /// Enables the one shared session pool with the supplied options.
    pub fn session_pool(mut self, options: SessionPoolOptions) -> Self {
        self.session_pool = Some(options);
        self
    }

    /// Disables sessions on both execution paths.
    pub fn disable_sessions(mut self) -> Self {
        self.session_pool = None;
        self
    }

    /// Builds the smart kind and unifies session state across both execution paths.
    pub fn build(self) -> Result<SmartKind<P>, HttpClientError> {
        let (html, browser, sessions) = if let Some(options) = self.session_pool {
            let pool = Arc::new(SessionPool::new(options));
            let html = self.html.shared_session_pool(Arc::clone(&pool)).build()?;
            let browser = self
                .browser
                .shared_session_pool(Arc::clone(&pool))
                .build()?;
            (html, browser, Some(pool))
        } else {
            let html = self.html.disable_sessions().build()?;
            let browser = self.browser.disable_sessions().build()?;
            (html, browser, None)
        };
        Ok(SmartKind {
            html,
            browser,
            detector: self.detector,
            promote_status_codes: self.promote_status_codes,
            sticky: self.sticky,
            promoted_hosts: Mutex::new(HashSet::new()),
            sessions,
            persist_task: Mutex::new(None),
        })
    }
}

/// A crawler using [`SmartKind`] for HTTP-first browser promotion.
pub type SmartCrawler<P> = Crawler<SmartKind<P>>;

impl<P: BrowserProvider> CrawlerKind for SmartKind<P> {
    type Context = SmartContext;

    fn start<'a>(&'a self, env: &'a CrawlerEnv) -> BoxFuture<'a, Result<(), CrawlError>> {
        Box::pin(async move {
            self.html.start(env).await?;
            self.browser.start(env).await?;
            if let Some(pool) = &self.sessions {
                let kvs = env.kvs().cloned().ok_or_else(|| {
                    CrawlError::critical(anyhow::anyhow!(
                        "SmartKind requires an initialized key-value store"
                    ))
                })?;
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
            let host = env.request.url.host_str().map(str::to_owned);
            let sticky_promoted = if self.sticky {
                if let Some(host) = &host {
                    self.promoted_hosts
                        .lock()
                        .unwrap_or_else(|error| error.into_inner())
                        .contains(host)
                } else {
                    false
                }
            } else {
                false
            };
            if sticky_promoted {
                // A sticky host starts browser-first, so BrowserKind performs normal checkout.
                // Promotions following an HTTP attempt below preserve its identity: successful
                // contexts and typed block failures carry the exact Session Arc, while legacy
                // status-only errors can fall back to looking up the observed session ID.
                return self
                    .browser
                    .execute(env.with_browser_promotion_available(false))
                    .await
                    .map(SmartContext::Browser);
            }

            match self
                .html
                .execute(env.duplicate().with_browser_promotion_available(true))
                .await
            {
                Ok(html_ctx) => {
                    let snapshot = HttpAttemptSnapshot::new(
                        &html_ctx.request,
                        html_ctx.response.status,
                        &html_ctx.response.headers,
                        &html_ctx.response.body,
                        &html_ctx.response.url,
                        Some(&html_ctx.html),
                    );
                    if let Some(reason) = self.detector.should_promote(&snapshot) {
                        tracing::info!(%reason, url = %env.request.url, "promoting request to browser");
                        self.record_promoted_host(host);
                        let _ = self.html.observe(&html_ctx);
                        let _ = match &reason {
                            PromotionReason::KnownAntiBot(_) => html_ctx
                                .report_proxy_outcome_with_disposition(
                                    ProxyOutcome::Blocked,
                                    ProxyFeedbackDisposition::RecordOnly,
                                ),
                            PromotionReason::EmptyBodyLikelyJs
                            | PromotionReason::SelectorMissing { .. }
                            | PromotionReason::StatusPromoted { .. } => {
                                html_ctx.report_proxy_outcome(ProxyOutcome::Success)
                            }
                            PromotionReason::Custom(_) => html_ctx.abandon_proxy_selection(),
                        };
                        self.browser
                            .execute_with_session(
                                env.with_browser_promotion_available(false),
                                html_ctx.session.clone(),
                            )
                            .await
                            .map(SmartContext::Browser)
                    } else {
                        Ok(SmartContext::Http(html_ctx))
                    }
                }
                Err(error) => {
                    let policy_promoted = error.block_failure().is_some_and(|failure| {
                        matches!(failure.action, BlockAction::PromoteBrowser)
                    });
                    let promoted_status = error
                        .block_failure()
                        .is_none()
                        .then(|| {
                            error.http_status().filter(|status| {
                                self.promote_status_codes.contains(&status.as_u16())
                            })
                        })
                        .flatten();
                    if policy_promoted || promoted_status.is_some() {
                        let reason = if policy_promoted {
                            error
                                .block_failure()
                                .map(|failure| {
                                    PromotionReason::Custom(format!(
                                        "block policy promoted {:?}",
                                        failure.detection.kind
                                    ))
                                })
                                .expect("policy promotion has block metadata")
                        } else {
                            PromotionReason::StatusPromoted {
                                status: promoted_status
                                    .expect("status promotion checked above")
                                    .as_u16(),
                            }
                        };
                        tracing::info!(%reason, url = %env.request.url, "promoting request to browser");
                        self.record_promoted_host(host);
                        let observation = self.html.observe_error(&env.request, &error);
                        let retained_session = error
                            .block_failure()
                            .and_then(|failure| failure.session().cloned())
                            .or_else(|| observation.retained_session().cloned());
                        let session = if retained_session.is_some() {
                            retained_session
                        } else {
                            let session_id = error
                                .block_failure()
                                .and_then(|failure| failure.session_id.as_ref())
                                .or(observation.session_id.as_ref());
                            match (&self.sessions, session_id) {
                                (Some(pool), Some(session_id)) => {
                                    Some(pool.session(Some(session_id)).await)
                                }
                                _ => None,
                            }
                        };
                        let promoted = self
                            .browser
                            .execute_with_session(
                                env.with_browser_promotion_available(false),
                                session.clone(),
                            )
                            .await;
                        if let Err(browser_error) = promoted {
                            if error.rotates_session() {
                                if let Some(session) = session {
                                    session.retire().await;
                                }
                                return Err(error);
                            }
                            return Err(browser_error);
                        }
                        promoted.map(SmartContext::Browser)
                    } else {
                        if error.rotates_session() {
                            if let Some(session) = self.html.retained_attempt_session(&env.request)
                            {
                                session.retire().await;
                            }
                        }
                        Err(error)
                    }
                }
            }
        })
    }

    fn observe(&self, ctx: &Self::Context) -> AttemptObservation {
        match ctx {
            SmartContext::Http(ctx) => self.html.observe(ctx),
            SmartContext::Browser(ctx) => self.browser.observe(ctx),
        }
    }

    fn observe_error(&self, request: &Request, error: &CrawlError) -> AttemptObservation {
        let mut observation = self.html.observe_error(request, error);
        let browser = self.browser.observe_error(request, error);
        observation.status = observation.status.or(browser.status);
        observation.loaded_url = observation.loaded_url.or(browser.loaded_url);
        observation.session_id = observation.session_id.or(browser.session_id);
        observation.proxy_info = observation.proxy_info.or(browser.proxy_info);
        observation.response_bytes = observation.response_bytes.or(browser.response_bytes);
        observation
    }

    fn after_success<'a>(
        &'a self,
        ctx: &'a mut Self::Context,
    ) -> BoxFuture<'a, Result<(), CrawlError>> {
        match ctx {
            SmartContext::Http(ctx) => self.html.after_success(ctx),
            SmartContext::Browser(ctx) => self.browser.after_success(ctx),
        }
    }

    fn cleanup(
        &self,
        outcome: RequestOutcome<Self::Context>,
    ) -> BoxFuture<'_, Result<(), CrawlError>> {
        match outcome {
            RequestOutcome::Handled(SmartContext::Http(ctx)) => {
                self.html.cleanup(RequestOutcome::Handled(ctx))
            }
            RequestOutcome::Handled(SmartContext::Browser(ctx)) => {
                self.browser.cleanup(RequestOutcome::Handled(ctx))
            }
            RequestOutcome::HandlerFailed {
                ctx: SmartContext::Http(ctx),
                error,
            } => self
                .html
                .cleanup(RequestOutcome::HandlerFailed { ctx, error }),
            RequestOutcome::HandlerFailed {
                ctx: SmartContext::Browser(ctx),
                error,
            } => self
                .browser
                .cleanup(RequestOutcome::HandlerFailed { ctx, error }),
            RequestOutcome::ExecuteFailed { request, error } => {
                // Both inner execute-failure cleanups are no-ops; route through browser cleanup.
                self.browser
                    .cleanup(RequestOutcome::ExecuteFailed { request, error })
            }
        }
    }

    fn stop<'a>(&'a self, env: &'a CrawlerEnv) -> BoxFuture<'a, Result<(), CrawlError>> {
        Box::pin(async move {
            if let Some(task) = self
                .persist_task
                .lock()
                .unwrap_or_else(|error| error.into_inner())
                .take()
            {
                task.abort();
            }
            if let Some(pool) = &self.sessions {
                if let Err(error) = pool.persist().await {
                    tracing::warn!(%error, "final session pool persistence failed");
                }
            }
            let html_result = self.html.stop(env).await;
            let browser_result = self.browser.stop(env).await;
            html_result?;
            browser_result
        })
    }
}
