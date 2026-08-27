use std::{
    fmt,
    sync::{Arc, Mutex, MutexGuard, OnceLock},
    time::Duration,
};

use futures_util::future::BoxFuture;
use millipede_core::{
    antibot::AntiBotDetector,
    crawler::{
        AttemptObservation, Crawler, CrawlerEnv, CrawlerHandle, CrawlerKind, RequestEnv,
        RequestOutcome, RequestPrep,
    },
    enqueue::EnqueueLinker,
    errors::CrawlError,
    http_client::{HttpClient, HttpClientError, HttpResponse},
    proxy::{
        ProxyBuckets, ProxyConfiguration, ProxyFeedbackDisposition, ProxyFeedbackResult, ProxyInfo,
        ProxyOutcome, ProxyStrategy,
    },
    request::Request,
    router::HasRequest,
    session::{Session, SessionPool, SessionPoolOptions},
    storage::StorageHandle,
};
use millipede_http::{HttpContext, HttpKind, HttpKindBuilder, HttpPostHookCtx, HttpPreHookCtx};

use crate::HtmlLinkExtractor;

/// A parsed HTML document with the synchronization required for shared handler access.
///
/// Scraper 0.24's `atomic` feature makes [`scraper::Html`] `Send`, but not `Sync`:
/// `scraper::node::Element` populates `std::cell::OnceCell` caches through shared references, and
/// atomic tendrils implement `Send` but not `Sync`. Consequently, `Arc<scraper::Html>` is not
/// `Send` and cannot be stored directly in a crawler context that moves between Tokio workers.
///
/// This type owns the required mutex rather than exposing a guard to handlers. Its query methods
/// require owned results, so the lock is always released before a handler can reach an `.await`
/// point. Adding an unsafe `Sync` implementation for direct shared access would be unsound (and
/// the workspace forbids unsafe code in any case).
///
/// Under [`HtmlProcessingMode::Adaptive`] the document is parsed lazily: the wrapper holds a
/// refcounted alias of the response body and materializes the `scraper` DOM exactly once, on the
/// first query. Every query method behaves identically in both modes; only the moment the parse
/// happens differs (see [`HtmlProcessingMode`] for the timeout-attribution consequences).
///
/// `Arc<scraper::Html>` must not accidentally be treated as sendable shared state. This
/// compile-fail guard complements the positive assertions for `SynchronizedHtml`:
///
/// ```compile_fail
/// fn assert_send_sync<T: Send + Sync>() {}
/// assert_send_sync::<std::sync::Arc<scraper::Html>>();
/// ```
pub struct SynchronizedHtml {
    /// Raw response bytes backing lazy parsing.
    ///
    /// This is a refcount bump on the buffered body the surrounding context already retains, not
    /// a copy. Empty when the document was pre-seeded via [`Self::from_html`].
    source: bytes::Bytes,
    html: OnceLock<Mutex<scraper::Html>>,
}

impl SynchronizedHtml {
    pub(crate) fn from_html(html: scraper::Html) -> Self {
        Self {
            source: bytes::Bytes::new(),
            html: OnceLock::from(Mutex::new(html)),
        }
    }

    /// Wraps raw response bytes, deferring the parse until the first document query.
    pub(crate) fn from_body(source: bytes::Bytes) -> Self {
        Self {
            source,
            html: OnceLock::new(),
        }
    }

    /// Raw bytes backing lazy parsing; empty when pre-seeded from a parsed document.
    pub(crate) fn source(&self) -> &bytes::Bytes {
        &self.source
    }

    /// Whether the `scraper` DOM has been materialized.
    pub(crate) fn is_parsed(&self) -> bool {
        self.html.get().is_some()
    }

    /// Returns the parsed document, parsing the source exactly once on first access.
    ///
    /// Concurrent first touches race on `OnceLock::get_or_init`, which guarantees a single parse.
    /// The lossy UTF-8 conversion matches the eager path's `HttpResponse::text()` input exactly.
    fn materialize(&self) -> &Mutex<scraper::Html> {
        self.html.get_or_init(|| {
            Mutex::new(scraper::Html::parse_document(&String::from_utf8_lossy(
                &self.source,
            )))
        })
    }

    /// Runs a synchronous query against the parsed document and returns its owned result.
    ///
    /// The callback cannot return data borrowed from the document. Complete the query before an
    /// `.await`, then move the returned value into subsequent asynchronous work.
    ///
    /// # Panics
    ///
    /// Panics if an earlier query callback panicked while holding the document lock.
    pub fn with_html<R>(&self, query: impl FnOnce(&scraper::Html) -> R) -> R {
        let html = self.lock();
        query(&html)
    }

    /// Locks the document and exposes the complete [`scraper::Html`] API through dereferencing.
    ///
    /// Prefer [`Self::with_html`], [`Self::select`], or [`Self::select_first`] when an owned result
    /// is sufficient. A guard must be dropped before an `.await` point so another handler does not
    /// block an executor thread waiting for the synchronous mutex.
    ///
    /// # Panics
    ///
    /// Panics if an earlier query panicked while holding the document lock.
    pub fn lock(&self) -> MutexGuard<'_, scraper::Html> {
        self.materialize()
            .lock()
            .expect("HTML document mutex poisoned")
    }

    /// Maps every element matching `selector` to an owned value.
    ///
    /// The document lock is released before the returned vector is available to the caller.
    pub fn select<T, F>(&self, selector: &scraper::Selector, mut map: F) -> Vec<T>
    where
        F: for<'a> FnMut(scraper::ElementRef<'a>) -> T,
    {
        self.with_html(|html| html.select(selector).map(&mut map).collect())
    }

    /// Maps the first element matching `selector` to an owned value.
    ///
    /// The document lock is released before the returned option is available to the caller.
    pub fn select_first<T, F>(&self, selector: &scraper::Selector, map: F) -> Option<T>
    where
        F: for<'a> FnOnce(scraper::ElementRef<'a>) -> T,
    {
        self.with_html(|html| html.select(selector).next().map(map))
    }
}

impl fmt::Debug for SynchronizedHtml {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_tuple("SynchronizedHtml")
            .field(&"<scraper::Html>")
            .finish()
    }
}

/// Per-request context produced by [`HtmlKind`].
///
/// This intentionally differs from the design sketch in INTERFACE §4.2 in two ways. The response is an
/// `Arc<HttpResponse>` because [`CrawlerKind::Context`] must be a cheap aliasing clone and the
/// engine clones a context for each attempt. The HTML field uses [`SynchronizedHtml`] because
/// `scraper::Html` is not `Sync`, as detailed on that type. The proposed `log: Log` field is
/// omitted because no `Log` type exists yet, logging is not scheduled by the roadmap, and Phase
/// 2's `BasicContext` likewise omits it; use `tracing` macros in the meantime.
#[derive(Clone)]
#[non_exhaustive]
pub struct HtmlContext {
    /// Crawl request that produced this context.
    pub request: Arc<Request>,
    /// Final buffered response, shared cheaply across context clones.
    pub response: Arc<HttpResponse>,
    /// Parsed HTML document, shared cheaply and synchronized across context clones.
    ///
    /// The owned query helpers cover common operations, while [`SynchronizedHtml::lock`] exposes
    /// the complete [`scraper::Html`] API behind a dereferencing guard.
    pub html: Arc<SynchronizedHtml>,
    /// Session used for this attempt, if sessions are enabled.
    pub session: Option<Arc<Session>>,
    /// Proxy selected for this attempt.
    pub proxy_info: Option<ProxyInfo>,
    /// URL enqueue helper linked to the running crawler.
    pub enqueue: EnqueueLinker,
    /// Open default storage resources. For example, `ctx.storage.dataset().push(&item)` works
    /// when [`millipede_core::storage::DatasetExt`] is in scope.
    pub storage: StorageHandle,
    /// Weak handle back to the running crawler.
    pub crawler: CrawlerHandle,
    http: HttpContext,
}

impl HtmlContext {
    /// Reports the outcome for the exact HTTP proxy selection backing this HTML response.
    pub fn report_proxy_outcome(&self, outcome: ProxyOutcome) -> Option<ProxyFeedbackResult> {
        self.http.report_proxy_outcome(outcome)
    }

    /// Reports exact HTTP proxy feedback with explicit control over tier transitions.
    pub fn report_proxy_outcome_with_disposition(
        &self,
        outcome: ProxyOutcome,
        disposition: ProxyFeedbackDisposition,
    ) -> Option<ProxyFeedbackResult> {
        self.http
            .report_proxy_outcome_with_disposition(outcome, disposition)
    }

    /// Neutrally consumes exact HTTP proxy feedback when this context is discarded upstream.
    ///
    /// Ordinary crawler cleanup reports the final handler outcome automatically. This method is
    /// intended for composite kinds that inspect a successful HTML response and then continue via
    /// another execution path.
    pub fn abandon_proxy_selection(&self) -> Option<ProxyFeedbackResult> {
        self.http.abandon_proxy_selection()
    }
}

impl HasRequest for HtmlContext {
    fn request(&self) -> &Request {
        &self.request
    }
}

impl fmt::Debug for HtmlContext {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("HtmlContext")
            .field("request", &self.request)
            .field("response_url", &self.response.url)
            .field("response_status", &self.response.status)
            .field("response_headers", &self.response.headers)
            .field("response_body_bytes", &self.response.body.len())
            .field("redirect_chain", &self.response.redirect_chain)
            .field("html", &"<scraper::Html>")
            .field("session", &self.session)
            .field("proxy_info", &self.proxy_info)
            .field("enqueue", &self.enqueue)
            .field("storage", &self.storage)
            .field("crawler", &self.crawler)
            .finish()
    }
}

/// Errors specific to HTML response processing.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum HtmlError {
    /// The response declares a media type that cannot be parsed as HTML.
    #[error("unsupported content type for HTML parsing: {content_type}")]
    UnsupportedContentType {
        /// Media type declared by the response.
        content_type: String,
    },
}

/// Controls when [`HtmlKind`] materializes the `scraper` DOM and which engine performs
/// default-selector link discovery.
///
/// The mode governs lazy materialization *and* extraction dispatch, never results: for every
/// response, both modes discover the same resolved URLs, unique keys, and request IDs, in the
/// same first-occurrence order — so the crawl frontier is identical, including under
/// `.limit()` truncation (ADR-0009's parity contract).
#[non_exhaustive]
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum HtmlProcessingMode {
    /// Today's behavior verbatim: parse the full DOM eagerly inside `execute`, before the
    /// request handler runs, and always extract links from that DOM.
    ///
    /// Parse time is attributed to the fetch/execute phase, exactly as in previous releases.
    #[default]
    EagerDom,
    /// Defer the DOM parse until a handler (or a custom-selector extraction) first touches
    /// `ctx.html`. Default-selector link discovery streams over the raw body when eligible and
    /// reuses the DOM whenever one has already been materialized.
    ///
    /// Two documented consequences of laziness:
    ///
    /// - The first DOM access happens inside the handler, so parse time counts against
    ///   `request_handler_timeout` rather than the request phase. Parsing itself is infallible,
    ///   so no new failure class is introduced.
    /// - A handler that enqueues first (streaming pass) and touches the DOM afterwards pays for
    ///   both passes; handlers that touch the DOM before enqueueing take the DOM-reuse path and
    ///   never pay for streaming.
    Adaptive,
}

/// HTML fetching behavior that delegates transport concerns to [`HttpKind`].
pub struct HtmlKind {
    http: HttpKind,
    mode: HtmlProcessingMode,
}

impl HtmlKind {
    /// Starts configuring an HTML crawler kind.
    pub fn builder() -> HtmlKindBuilder {
        HtmlKindBuilder::default()
    }

    /// Creates an HTML kind with all defaults.
    pub fn new() -> Result<Self, HttpClientError> {
        Self::builder().build()
    }

    /// Wraps an already configured HTTP kind.
    pub fn from_http(http: HttpKind) -> Self {
        Self {
            http,
            mode: HtmlProcessingMode::default(),
        }
    }

    /// Sets the [`HtmlProcessingMode`]. Defaults to [`HtmlProcessingMode::EagerDom`].
    #[must_use]
    pub fn with_processing_mode(mut self, mode: HtmlProcessingMode) -> Self {
        self.mode = mode;
        self
    }

    /// Returns the exact session retained for a failed HTTP attempt without consuming its
    /// observation.
    #[doc(hidden)]
    pub fn retained_attempt_session(&self, request: &Request) -> Option<Arc<Session>> {
        self.http.retained_attempt_session(request)
    }
}

/// Configures [`HtmlKind`] by delegating HTTP settings to [`HttpKindBuilder`].
#[must_use = "builders do nothing unless consumed by build"]
pub struct HtmlKindBuilder {
    http: HttpKindBuilder,
    mode: HtmlProcessingMode,
}

impl Default for HtmlKindBuilder {
    fn default() -> Self {
        Self {
            http: HttpKind::builder(),
            mode: HtmlProcessingMode::default(),
        }
    }
}

impl HtmlKindBuilder {
    /// Injects the HTTP transport.
    pub fn http_client(mut self, client: Arc<dyn HttpClient>) -> Self {
        self.http = self.http.http_client(client);
        self
    }

    /// Enables or disables optional in-flight request coalescing. It is disabled by default.
    pub fn coalesce_in_flight(mut self, enabled: bool) -> Self {
        self.http = self.http.coalesce_in_flight(enabled);
        self
    }

    /// Enables sessions with the supplied pool options.
    pub fn session_pool(mut self, options: SessionPoolOptions) -> Self {
        self.http = self.http.session_pool(options);
        self
    }

    /// Uses an existing session pool without managing its persistence lifecycle.
    pub fn shared_session_pool(mut self, pool: Arc<SessionPool>) -> Self {
        self.http = self.http.shared_session_pool(pool);
        self
    }

    /// Disables session selection, cookie persistence, and session rotation.
    pub fn disable_sessions(mut self) -> Self {
        self.http = self.http.disable_sessions();
        self
    }

    /// Sets the default proxy bucket.
    pub fn proxy(mut self, proxy: ProxyConfiguration) -> Self {
        self.http = self.http.proxy(proxy);
        self
    }

    /// Replaces all logical proxy buckets.
    pub fn proxy_buckets(mut self, proxies: ProxyBuckets) -> Self {
        self.http = self.http.proxy_buckets(proxies);
        self
    }

    /// Sets the policy that selects a proxy bucket per attempt.
    pub fn proxy_strategy<S: ProxyStrategy>(mut self, strategy: S) -> Self {
        self.http = self.http.proxy_strategy(strategy);
        self
    }

    /// Replaces the rotating User-Agent set.
    pub fn user_agents<I, U>(mut self, user_agents: I) -> Self
    where
        I: IntoIterator<Item = U>,
        U: Into<String>,
    {
        self.http = self.http.user_agents(user_agents);
        self
    }

    /// Replaces the exact status codes classified as ordinary retries.
    pub fn retry_status_codes(mut self, codes: impl IntoIterator<Item = u16>) -> Self {
        self.http = self.http.retry_status_codes(codes);
        self
    }

    /// Controls whether every 5xx response is retried.
    pub fn retry_server_errors(mut self, enabled: bool) -> Self {
        self.http = self.http.retry_server_errors(enabled);
        self
    }

    /// Replaces statuses that trigger the `retry_on_blocked` session-rotation behavior.
    pub fn session_status_codes(mut self, codes: impl IntoIterator<Item = u16>) -> Self {
        self.http = self.http.session_status_codes(codes);
        self
    }

    /// Sets the HTTP request deadline.
    pub fn request_timeout(mut self, timeout: Duration) -> Self {
        self.http = self.http.request_timeout(timeout);
        self
    }

    /// Sets the maximum number of redirects followed for one request.
    pub fn max_redirects(mut self, maximum: u32) -> Self {
        self.http = self.http.max_redirects(maximum);
        self
    }

    /// Enables response inspection with a caller-supplied anti-bot detector.
    pub fn detect_anti_bot(mut self, detector: Arc<dyn AntiBotDetector>) -> Self {
        self.http = self.http.detect_anti_bot(detector);
        self
    }

    /// Opts into the default anti-bot detector.
    pub fn detect_anti_bot_default(mut self) -> Self {
        self.http = self.http.detect_anti_bot_default();
        self
    }

    /// Enables or disables deterministic browser-like request headers.
    pub fn header_generator(mut self, enabled: bool) -> Self {
        self.http = self.http.header_generator(enabled);
        self
    }

    /// Enables or disables response-body snapshots when handlers fail.
    pub fn snapshot_errors_on_failure(mut self, enabled: bool) -> Self {
        self.http = self.http.snapshot_errors_on_failure(enabled);
        self
    }

    /// Sets the [`HtmlProcessingMode`]. Defaults to [`HtmlProcessingMode::EagerDom`].
    pub fn processing_mode(mut self, mode: HtmlProcessingMode) -> Self {
        self.mode = mode;
        self
    }

    /// Registers an HTTP hook that runs immediately before navigation.
    pub fn pre_navigation_hook<F>(mut self, hook: F) -> Self
    where
        F: for<'a> Fn(
                HttpPreHookCtx<'a>,
            ) -> futures_util::future::BoxFuture<'a, Result<(), CrawlError>>
            + Send
            + Sync
            + 'static,
    {
        self.http = self.http.pre_navigation_hook(hook);
        self
    }

    /// Registers an HTTP hook that runs after navigation.
    pub fn post_navigation_hook<F>(mut self, hook: F) -> Self
    where
        F: for<'a> Fn(
                HttpPostHookCtx<'a>,
            ) -> futures_util::future::BoxFuture<'a, Result<(), CrawlError>>
            + Send
            + Sync
            + 'static,
    {
        self.http = self.http.post_navigation_hook(hook);
        self
    }

    /// Builds the kind, constructing the default HTTP client when none was injected.
    pub fn build(self) -> Result<HtmlKind, HttpClientError> {
        let mode = self.mode;
        self.http
            .build()
            .map(|http| HtmlKind::from_http(http).with_processing_mode(mode))
    }
}

/// A crawler using [`HtmlKind`] to fetch and parse HTML documents.
pub type HtmlCrawler = Crawler<HtmlKind>;

impl CrawlerKind for HtmlKind {
    type Context = HtmlContext;

    fn start<'a>(&'a self, env: &'a CrawlerEnv) -> BoxFuture<'a, Result<(), CrawlError>> {
        self.http.start(env)
    }

    fn before_request<'a>(
        &'a self,
        prep: &'a mut RequestPrep,
    ) -> BoxFuture<'a, Result<(), CrawlError>> {
        self.http.before_request(prep)
    }

    fn execute<'a>(
        &'a self,
        env: RequestEnv<'a>,
    ) -> BoxFuture<'a, Result<Self::Context, CrawlError>> {
        Box::pin(async move {
            let http_ctx = self.http.execute(env).await?;
            let mut is_xhtml = false;
            if let Some(value) = http_ctx.response.headers.get(http::header::CONTENT_TYPE) {
                let content_type = String::from_utf8_lossy(value.as_bytes()).into_owned();
                let media_type = content_type.split(';').next().unwrap_or_default().trim();
                is_xhtml = media_type.eq_ignore_ascii_case("application/xhtml+xml");
                if !media_type.eq_ignore_ascii_case("text/html") && !is_xhtml {
                    let _ = http_ctx.abandon_proxy_selection();
                    return Err(CrawlError::non_retryable(
                        HtmlError::UnsupportedContentType { content_type },
                    ));
                }
            }

            let html = match self.mode {
                HtmlProcessingMode::Adaptive => {
                    Arc::new(SynchronizedHtml::from_body(http_ctx.response.body.clone()))
                }
                // `EagerDom` (and any future mode until it opts in): parse eagerly, exactly as
                // previous releases did, so parse timing stays attributed to this phase.
                _ => Arc::new(SynchronizedHtml::from_html(scraper::Html::parse_document(
                    &http_ctx.response.text(),
                ))),
            };
            let enqueue = EnqueueLinker::with_extractor(
                http_ctx.crawler.clone(),
                &http_ctx.request,
                Arc::new(HtmlLinkExtractor::for_kind(
                    Arc::clone(&html),
                    http_ctx.response.url.clone(),
                    self.mode,
                    is_xhtml,
                )),
            );
            Ok(HtmlContext {
                request: http_ctx.request.clone(),
                response: http_ctx.response.clone(),
                html,
                session: http_ctx.session.clone(),
                proxy_info: http_ctx.proxy_info.clone(),
                enqueue,
                storage: http_ctx.storage.clone(),
                crawler: http_ctx.crawler.clone(),
                http: http_ctx,
            })
        })
    }

    fn observe(&self, ctx: &Self::Context) -> AttemptObservation {
        self.http.observe(&ctx.http)
    }

    fn observe_error(&self, request: &Request, error: &CrawlError) -> AttemptObservation {
        self.http.observe_error(request, error)
    }

    fn after_success<'a>(
        &'a self,
        ctx: &'a mut Self::Context,
    ) -> BoxFuture<'a, Result<(), CrawlError>> {
        self.http.after_success(&mut ctx.http)
    }

    fn cleanup(
        &self,
        outcome: RequestOutcome<Self::Context>,
    ) -> BoxFuture<'_, Result<(), CrawlError>> {
        let outcome = match outcome {
            RequestOutcome::Handled(ctx) => RequestOutcome::Handled(ctx.http),
            RequestOutcome::HandlerFailed { ctx, error } => RequestOutcome::HandlerFailed {
                ctx: ctx.http,
                error,
            },
            RequestOutcome::ExecuteFailed { request, error } => {
                RequestOutcome::ExecuteFailed { request, error }
            }
        };
        self.http.cleanup(outcome)
    }

    fn stop<'a>(&'a self, env: &'a CrawlerEnv) -> BoxFuture<'a, Result<(), CrawlError>> {
        self.http.stop(env)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn assert_send<T: Send>() {}

    fn assert_send_sync<T: Send + Sync>() {}

    fn assert_ctx<T: Send + Clone + 'static>() {}

    #[test]
    fn context_types_satisfy_engine_bounds() {
        assert_send::<scraper::Html>();
        assert_send_sync::<SynchronizedHtml>();
        assert_send_sync::<Arc<SynchronizedHtml>>();
        assert_ctx::<HtmlContext>();
    }

    #[test]
    fn lock_guard_exposes_the_complete_scraper_api() {
        let html =
            SynchronizedHtml::from_html(scraper::Html::parse_document("<title>Phase 5</title>"));
        let selector = scraper::Selector::parse("title").expect("valid selector");
        let guard = html.lock();
        let title = guard
            .select(&selector)
            .next()
            .map(|element| element.text().collect::<String>());

        assert_eq!(title.as_deref(), Some("Phase 5"));
    }
}

/// Crawler-level behavior of [`HtmlProcessingMode`]: mode plumbing, lazy materialization,
/// frontier determinism across handler shapes, concurrent first touch, and handler-timeout
/// attribution (ADR-0009).
#[cfg(test)]
mod processing_mode_tests {
    use std::{
        collections::{BTreeSet, HashMap},
        sync::Mutex as StdMutex,
        time::Duration,
    };

    use futures_util::stream;
    use http::{HeaderMap, StatusCode};
    use millipede_core::http_client::{HttpRequest, StreamingResponse};
    use millipede_storage_memory::MemoryStorageClient;
    use url::Url;

    use super::*;

    /// In-process site keyed by URL path; every response is `text/html`.
    struct SiteClient {
        pages: HashMap<String, String>,
    }

    impl SiteClient {
        fn new<const N: usize>(pages: [(&str, &str); N]) -> Arc<Self> {
            Arc::new(Self {
                pages: pages
                    .into_iter()
                    .map(|(path, body)| (path.to_owned(), body.to_owned()))
                    .collect(),
            })
        }
    }

    #[async_trait::async_trait]
    impl HttpClient for SiteClient {
        async fn send(&self, request: HttpRequest) -> Result<HttpResponse, HttpClientError> {
            let mut headers = HeaderMap::new();
            headers.insert(
                http::header::CONTENT_TYPE,
                http::HeaderValue::from_static("text/html; charset=utf-8"),
            );
            self.pages
                .get(request.url.path())
                .map(|body| {
                    HttpResponse::new(
                        request.url.clone(),
                        StatusCode::OK,
                        headers,
                        body.clone().into(),
                    )
                })
                .ok_or_else(|| {
                    HttpClientError::other(anyhow::anyhow!("no page for {}", request.url))
                })
        }

        async fn stream(&self, request: HttpRequest) -> Result<StreamingResponse, HttpClientError> {
            Ok(StreamingResponse::new(
                request.url,
                StatusCode::OK,
                HeaderMap::new(),
                Box::pin(stream::empty()),
            ))
        }
    }

    fn site() -> Arc<SiteClient> {
        SiteClient::new([
            (
                "/",
                r##"<a href="/a">a</a>
                    <a href="/a#section">fragment dup of a</a>
                    <a href="/b?x=1&amp;y=2">entity-encoded query</a>
                    <a href="https://off.example/x">off-host</a>
                    <a href="/a">in-page dup</a>"##,
            ),
            (
                "/a",
                r#"<base href="/sub/"><a href="c">resolved against base</a>"#,
            ),
            ("/b", "<p>leaf</p>"),
            ("/sub/c", "<p>leaf</p>"),
        ])
    }

    fn kind(client: Arc<SiteClient>, mode: HtmlProcessingMode) -> HtmlKind {
        HtmlKind::builder()
            .http_client(client)
            .disable_sessions()
            .processing_mode(mode)
            .build()
            .expect("kind must build")
    }

    /// How the request handler orders DOM access relative to enqueueing.
    #[derive(Clone, Copy, Debug)]
    enum HandlerShape {
        DomFirst,
        EnqueueFirst,
        EnqueueOnly,
        ConcurrentCloneFirstTouch,
    }

    /// Runs a full crawl from the root and returns the handled URL set (the frontier).
    async fn crawl_frontier(mode: HtmlProcessingMode, shape: HandlerShape) -> BTreeSet<String> {
        let visited = Arc::new(StdMutex::new(BTreeSet::new()));
        let lazy_pages = Arc::new(StdMutex::new(Vec::new()));
        let crawler = Crawler::builder(kind(site(), mode))
            .max_request_retries(0)
            .request_handler({
                let visited = Arc::clone(&visited);
                let lazy_pages = Arc::clone(&lazy_pages);
                move |ctx: HtmlContext| {
                    let visited = Arc::clone(&visited);
                    let lazy_pages = Arc::clone(&lazy_pages);
                    async move {
                        visited
                            .lock()
                            .expect("visited mutex poisoned")
                            .insert(ctx.request.url.to_string());
                        lazy_pages
                            .lock()
                            .expect("pages mutex poisoned")
                            .push(Arc::clone(&ctx.html));
                        match shape {
                            HandlerShape::DomFirst => {
                                ctx.html.with_html(|_| ());
                                let _ = ctx.enqueue.same_hostname().await?;
                            }
                            HandlerShape::EnqueueFirst => {
                                let _ = ctx.enqueue.same_hostname().await?;
                                ctx.html.with_html(|_| ());
                            }
                            HandlerShape::EnqueueOnly => {
                                let _ = ctx.enqueue.same_hostname().await?;
                            }
                            HandlerShape::ConcurrentCloneFirstTouch => {
                                let clone = ctx.clone();
                                let toucher = tokio::spawn(async move {
                                    clone.html.with_html(|_| ());
                                });
                                let _ = ctx.enqueue.same_hostname().await?;
                                toucher.await.expect("touch task must not panic");
                            }
                        }
                        Ok(())
                    }
                }
            })
            .storage_client(Arc::new(MemoryStorageClient::new()))
            .build()
            .await
            .expect("crawler must build");
        let stats = crawler
            .run([Url::parse("https://site.test/").expect("root URL must parse")])
            .await
            .expect("crawl must run");
        assert_eq!(stats.requests_failed, 0, "no request may fail ({shape:?})");

        if matches!(shape, HandlerShape::EnqueueOnly) && mode == HtmlProcessingMode::Adaptive {
            // Acceptance: `Adaptive` never materializes a DOM for default-selector extraction
            // on eligible pages.
            let pages = lazy_pages.lock().expect("pages mutex poisoned");
            assert!(
                pages.iter().all(|html| !html.is_parsed()),
                "enqueue-only handlers must never trigger a parse in Adaptive mode"
            );
        }

        let frontier = visited.lock().expect("visited mutex poisoned").clone();
        drop(crawler);
        frontier
    }

    fn expected_frontier() -> BTreeSet<String> {
        [
            "https://site.test/",
            "https://site.test/a",
            "https://site.test/b?x=1&y=2",
            "https://site.test/sub/c",
        ]
        .into_iter()
        .map(str::to_owned)
        .collect()
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn all_handler_shapes_discover_the_same_frontier_in_both_modes() {
        for mode in [HtmlProcessingMode::EagerDom, HtmlProcessingMode::Adaptive] {
            for shape in [
                HandlerShape::DomFirst,
                HandlerShape::EnqueueFirst,
                HandlerShape::EnqueueOnly,
                HandlerShape::ConcurrentCloneFirstTouch,
            ] {
                assert_eq!(
                    crawl_frontier(mode, shape).await,
                    expected_frontier(),
                    "frontier diverged for {mode:?} / {shape:?}"
                );
            }
        }
    }

    #[tokio::test]
    async fn eager_mode_parses_before_the_handler_and_adaptive_after() {
        for (mode, parsed_at_entry) in [
            (HtmlProcessingMode::EagerDom, true),
            (HtmlProcessingMode::Adaptive, false),
        ] {
            let observed = Arc::new(StdMutex::new(None));
            let crawler = Crawler::builder(kind(site(), mode))
                .max_request_retries(0)
                .request_handler({
                    let observed = Arc::clone(&observed);
                    move |ctx: HtmlContext| {
                        let observed = Arc::clone(&observed);
                        async move {
                            let at_entry = ctx.html.is_parsed();
                            ctx.html.with_html(|_| ());
                            let after_touch = ctx.html.is_parsed();
                            *observed.lock().expect("observed mutex poisoned") =
                                Some((at_entry, after_touch));
                            Ok(())
                        }
                    }
                })
                .storage_client(Arc::new(MemoryStorageClient::new()))
                .build()
                .await
                .expect("crawler must build");
            let _ = crawler
                .run([Url::parse("https://site.test/b").expect("URL must parse")])
                .await
                .expect("crawl must run");
            let observed = observed
                .lock()
                .expect("observed mutex poisoned")
                .expect("handler ran");
            assert_eq!(
                observed,
                (parsed_at_entry, true),
                "unexpected parse timing for {mode:?}"
            );
        }
    }

    /// In `Adaptive`, the first DOM access happens inside the handler, so parse time counts
    /// against `request_handler_timeout`; in `EagerDom` the same document parses in `execute`
    /// and the identical handler finishes well within the budget. The document is large enough
    /// that parsing it cannot fit in the budget on any hardware this test runs on. The handler
    /// awaits after touching the DOM because a timeout, like any Tokio timer, can only be
    /// observed at an await point — which is also how real handlers behave (storage pushes,
    /// enqueues) after DOM work.
    /// Debug-profile only: the assertion needs the 4 MiB parse to overrun the
    /// 200 ms handler budget, which release-profile parsing is fast enough to
    /// beat. The timing *attribution* (parse inside the handler window) is
    /// profile-independent; only this overrun-based observation of it isn't.
    #[cfg(debug_assertions)]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn adaptive_first_dom_access_counts_against_the_handler_timeout() {
        let mut big = String::with_capacity(4 * 1024 * 1024);
        big.push_str("<title>big</title>");
        while big.len() < 4 * 1024 * 1024 {
            big.push_str("<div class=\"filler\"><span>soup</span></div>");
        }
        let client = SiteClient::new([("/big", big.as_str())]);

        for (mode, expect_timeout) in [
            (HtmlProcessingMode::EagerDom, false),
            (HtmlProcessingMode::Adaptive, true),
        ] {
            let crawler = Crawler::builder(kind(Arc::clone(&client), mode))
                .max_request_retries(0)
                .request_handler_timeout(Duration::from_millis(200))
                .request_handler(|ctx: HtmlContext| async move {
                    ctx.html.with_html(|_| ());
                    tokio::time::sleep(Duration::from_millis(1)).await;
                    Ok(())
                })
                .storage_client(Arc::new(MemoryStorageClient::new()))
                .build()
                .await
                .expect("crawler must build");
            let stats = crawler
                .run([Url::parse("https://site.test/big").expect("URL must parse")])
                .await
                .expect("crawl must run");
            if expect_timeout {
                assert_eq!(
                    stats.requests_failed, 1,
                    "Adaptive must attribute the parse to the handler budget"
                );
            } else {
                assert_eq!(stats.requests_failed, 0);
                assert_eq!(stats.requests_finished, 1);
            }
        }
    }

    #[test]
    fn concurrent_first_touch_parses_exactly_once() {
        let html = Arc::new(SynchronizedHtml::from_body(bytes::Bytes::from_static(
            b"<title>once</title><a href=\"/x\">x</a>",
        )));
        assert!(!html.is_parsed());
        let barrier = Arc::new(std::sync::Barrier::new(8));
        let addresses: Vec<usize> = (0..8)
            .map(|_| {
                let html = Arc::clone(&html);
                let barrier = Arc::clone(&barrier);
                std::thread::spawn(move || {
                    barrier.wait();
                    html.with_html(|document| document as *const scraper::Html as usize)
                })
            })
            .collect::<Vec<_>>()
            .into_iter()
            .map(|handle| handle.join().expect("no thread may panic"))
            .collect();
        assert!(html.is_parsed());
        // `OnceLock::get_or_init` guarantees a single initialization: every thread must have
        // observed the same document instance.
        assert!(addresses.windows(2).all(|pair| pair[0] == pair[1]));
        let selector = scraper::Selector::parse("title").expect("selector must parse");
        let title = html.select_first(&selector, |element| element.text().collect::<String>());
        assert_eq!(title.as_deref(), Some("once"));
    }

    #[test]
    fn processing_mode_defaults_to_eager_and_is_threaded_through_builders() {
        assert_eq!(HtmlProcessingMode::default(), HtmlProcessingMode::EagerDom);

        let client = SiteClient::new([]);
        let built = HtmlKind::builder()
            .http_client(Arc::clone(&client) as Arc<dyn HttpClient>)
            .build()
            .expect("kind must build");
        assert_eq!(built.mode, HtmlProcessingMode::EagerDom);

        let built = HtmlKind::builder()
            .http_client(Arc::clone(&client) as Arc<dyn HttpClient>)
            .processing_mode(HtmlProcessingMode::Adaptive)
            .build()
            .expect("kind must build");
        assert_eq!(built.mode, HtmlProcessingMode::Adaptive);

        let built = HtmlKind::builder()
            .http_client(client as Arc<dyn HttpClient>)
            .build()
            .expect("kind must build")
            .with_processing_mode(HtmlProcessingMode::Adaptive);
        assert_eq!(built.mode, HtmlProcessingMode::Adaptive);
    }

    #[test]
    fn debug_output_never_forces_a_parse() {
        let html = SynchronizedHtml::from_body(bytes::Bytes::from_static(b"<p>lazy</p>"));
        let _ = format!("{html:?}");
        assert!(!html.is_parsed());
    }
}
