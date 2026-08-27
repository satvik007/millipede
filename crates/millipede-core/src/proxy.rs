//! Proxy configuration and rotation.
//!
//! Tiered configurations implement a simplified Crawlee-compatible policy: blocking escalates a
//! domain, successful reports unlock an exact lower-tier recovery probe, and a `None` slot
//! explicitly means a direct request without a proxy.

use std::{
    collections::{HashMap, VecDeque},
    fmt,
    sync::{
        Arc, Mutex, Weak,
        atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
    },
};

use url::Url;

use crate::{errors::CrawlError, request::Request, session::SessionId};

static NEXT_PROXY_CONFIGURATION_ID: AtomicU64 = AtomicU64::new(1);

const DEFAULT_PROBE_AFTER_SUCCESSES: u32 = 20;
const DEFAULT_MAX_DOMAINS: usize = 1_024;
const DEFAULT_HISTORY_CAPACITY: usize = 32;

/// Selection policy for a static proxy list.
///
/// ```
/// use millipede_core::proxy::RotationStrategy;
/// assert_eq!(RotationStrategy::default(), RotationStrategy::RoundRobin);
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
#[non_exhaustive]
pub enum RotationStrategy {
    /// Selects proxies in stable cyclic order.
    #[default]
    RoundRobin,
    /// Selects a proxy using the crate's lightweight process-local generator.
    Random,
}

/// Borrowed inputs available to proxy resolution.
///
/// ```
/// use millipede_core::proxy::ProxyResolveContext;
/// let context = ProxyResolveContext::new().attempt(2);
/// assert_eq!(context.attempt, 2);
/// ```
#[derive(Debug, Clone, Copy, Default)]
pub struct ProxyResolveContext<'a> {
    /// Request being routed, when available.
    pub request: Option<&'a Request>,
    /// Checked-out session identifier, when available.
    pub session_id: Option<&'a SessionId>,
    /// Zero-based request attempt.
    pub attempt: u32,
}

impl<'a> ProxyResolveContext<'a> {
    /// Creates an empty resolution context.
    pub fn new() -> Self {
        Self::default()
    }
    /// Sets the current request.
    pub fn request(mut self, value: &'a Request) -> Self {
        self.request = Some(value);
        self
    }
    /// Sets the current session identifier.
    pub fn session_id(mut self, value: &'a SessionId) -> Self {
        self.session_id = Some(value);
        self
    }
    /// Sets the current attempt.
    pub fn attempt(mut self, value: u32) -> Self {
        self.attempt = value;
        self
    }
}

/// Per-selection controls that do not change the borrowed resolution context.
///
/// A proxy rotation generation of zero keeps a session on its stable endpoint. Incrementing the
/// generation explicitly selects another endpoint when the chosen tier contains one.
///
/// ```
/// use millipede_core::proxy::ProxySelectionOptions;
/// let options = ProxySelectionOptions::new().proxy_rotation(2);
/// assert_eq!(options.proxy_rotation, 2);
/// ```
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct ProxySelectionOptions {
    /// Explicit proxy rotation generation for this selection.
    pub proxy_rotation: u32,
}

impl ProxySelectionOptions {
    /// Creates default selection options.
    pub fn new() -> Self {
        Self::default()
    }

    /// Sets the explicit proxy rotation generation.
    pub fn proxy_rotation(mut self, value: u32) -> Self {
        self.proxy_rotation = value;
        self
    }
}

/// Behavior after a blocked or unusable selection has reached the highest usable tier.
///
/// ```
/// use millipede_core::proxy::ProxyExhaustionPolicy;
/// assert_eq!(
///     ProxyExhaustionPolicy::default(),
///     ProxyExhaustionPolicy::ReuseHighest
/// );
/// ```
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
#[non_exhaustive]
pub enum ProxyExhaustionPolicy {
    /// Report exhaustion but keep serving the highest usable tier, allowing later recovery probes.
    #[default]
    ReuseHighest,
    /// Mark the domain exhausted so later selections expose an unavailable result.
    MarkExhausted,
}

/// Bounded state and recovery controls for tiered proxy selection.
///
/// Zero probe and domain limits are normalized to one. A zero history capacity disables retained
/// outcome history.
///
/// ```
/// use millipede_core::proxy::{ProxyExhaustionPolicy, TieredProxyOptions};
/// let options = TieredProxyOptions::new()
///     .probe_after_successes(5)
///     .max_domains(100)
///     .history_capacity(8)
///     .exhaustion_policy(ProxyExhaustionPolicy::MarkExhausted);
/// assert_eq!(options.max_domains, 100);
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
#[must_use = "tiered proxy options do nothing unless installed on a configuration"]
pub struct TieredProxyOptions {
    /// Successful reports required before trying the next lower usable tier.
    pub probe_after_successes: u32,
    /// Maximum number of retained per-domain state entries.
    pub max_domains: usize,
    /// Maximum number of recent outcomes retained per domain.
    pub history_capacity: usize,
    /// Behavior after the highest usable tier reports a block or transport failure.
    pub exhaustion_policy: ProxyExhaustionPolicy,
}

impl Default for TieredProxyOptions {
    fn default() -> Self {
        Self {
            probe_after_successes: DEFAULT_PROBE_AFTER_SUCCESSES,
            max_domains: DEFAULT_MAX_DOMAINS,
            history_capacity: DEFAULT_HISTORY_CAPACITY,
            exhaustion_policy: ProxyExhaustionPolicy::default(),
        }
    }
}

impl TieredProxyOptions {
    /// Creates default bounded tier options.
    pub fn new() -> Self {
        Self::default()
    }

    /// Sets the successful-report threshold for a lower-tier recovery probe.
    pub fn probe_after_successes(mut self, value: u32) -> Self {
        self.probe_after_successes = value.max(1);
        self
    }

    /// Sets the maximum number of retained domains.
    pub fn max_domains(mut self, value: usize) -> Self {
        self.max_domains = value.max(1);
        self
    }

    /// Sets the retained outcome count per domain. Zero disables history.
    pub fn history_capacity(mut self, value: usize) -> Self {
        self.history_capacity = value;
        self
    }

    /// Sets highest-tier exhaustion behavior.
    pub fn exhaustion_policy(mut self, value: ProxyExhaustionPolicy) -> Self {
        self.exhaustion_policy = value;
        self
    }

    fn normalized(mut self) -> Self {
        self.probe_after_successes = self.probe_after_successes.max(1);
        self.max_domains = self.max_domains.max(1);
        self
    }
}

/// Result reported for an exact proxy selection.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum ProxyOutcome {
    /// The selected route completed successfully.
    Success,
    /// The selected route received a blocking response.
    Blocked,
    /// The selected proxy could not transport the request.
    TransportFailure,
    /// The route was not meaningfully evaluated and must not affect learning.
    ///
    /// This consumes exact feedback and releases a pending recovery probe without counting a
    /// success, escalating a tier, or committing recovery.
    Abandoned,
}

/// Controls whether exact proxy feedback may change the tier state machine.
///
/// Outcomes are always consumed exactly once. [`Self::RecordOnly`] retains factual feedback and
/// updates the consecutive-success window, but leaves the active tier and exhaustion state alone.
/// This lets an anti-block policy decide independently whether an observed block should rotate the
/// proxy route.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
#[non_exhaustive]
pub enum ProxyFeedbackDisposition {
    /// Apply the normal escalation, recovery, and exhaustion transitions for the outcome.
    #[default]
    ApplyTransition,
    /// Record the outcome without escalating, recovering, or exhausting the domain.
    RecordOnly,
}

/// State-machine effect of reporting an exact selection outcome.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum ProxyFeedbackResult {
    /// The outcome was retained without changing tiers.
    Recorded,
    /// The domain moved to a higher usable tier.
    Escalated {
        /// Previously active tier.
        from_tier: u8,
        /// Newly active tier.
        to_tier: u8,
    },
    /// An exact lower-tier probe succeeded and became active.
    Recovered {
        /// Previously active tier.
        from_tier: u8,
        /// Newly active tier.
        to_tier: u8,
    },
    /// No higher usable tier remained.
    Exhausted {
        /// Highest usable tier reached, when the configuration had one.
        tier: Option<u8>,
    },
    /// The domain has no selectable route under its configured exhaustion policy.
    Unavailable {
        /// Last usable tier, when the configuration had one.
        tier: Option<u8>,
    },
    /// This cloned token had already reported an outcome.
    Duplicate,
    /// The selection no longer belongs to the domain's current state generation.
    Stale,
    /// The token belongs to another proxy configuration.
    Foreign,
}

/// Asynchronous custom proxy URL resolver.
///
/// ```
/// # use millipede_core::{errors::CrawlError, proxy::{ProxyResolveContext, ProxyResolver}};
/// # struct Direct;
/// # #[async_trait::async_trait]
/// # impl ProxyResolver for Direct {
/// #   async fn resolve(&self, _: ProxyResolveContext<'_>) -> Result<Option<url::Url>, CrawlError> { Ok(None) }
/// # }
/// ```
#[async_trait::async_trait]
pub trait ProxyResolver: Send + Sync + 'static {
    /// Resolves a proxy URL or chooses a direct request with `None`.
    async fn resolve(&self, ctx: ProxyResolveContext<'_>) -> Result<Option<Url>, CrawlError>;

    /// Resolves a route with per-selection controls.
    ///
    /// Existing resolvers remain compatible through the default implementation. Resolvers that
    /// support [`BlockAction::RotateProxy`](crate::antibot::BlockAction::RotateProxy) should use
    /// `options.proxy_rotation` as a persistent generation and keep generation zero stable.
    async fn resolve_with_options(
        &self,
        ctx: ProxyResolveContext<'_>,
        options: ProxySelectionOptions,
    ) -> Result<Option<Url>, CrawlError> {
        let _ = options;
        self.resolve(ctx).await
    }
}

/// Parsed connection details for a selected proxy.
///
/// ```
/// use millipede_core::proxy::ProxyInfo;
/// let info = ProxyInfo::from_url(url::Url::parse("http://proxy.example:8080")?);
/// assert_eq!(info.port, 8080);
/// # Ok::<(), url::ParseError>(())
/// ```
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct ProxyInfo {
    /// Complete proxy URL.
    pub url: Url,
    /// Proxy host name.
    pub hostname: String,
    /// Explicit or scheme-default port.
    pub port: u16,
    /// Optional non-empty username.
    pub username: Option<String>,
    /// Optional password.
    pub password: Option<String>,
    /// Tier that supplied this proxy.
    pub tier: Option<u8>,
    /// Session associated with the resolution request.
    pub session_id: Option<SessionId>,
}

impl ProxyInfo {
    /// Parses connection metadata from a URL.
    pub fn from_url(url: Url) -> Self {
        let hostname = url.host_str().unwrap_or_default().to_owned();
        let port = url.port_or_known_default().unwrap_or(80);
        let username = (!url.username().is_empty()).then(|| url.username().to_owned());
        let password = url.password().map(str::to_owned);
        Self {
            url,
            hostname,
            port,
            username,
            password,
            tier: None,
            session_id: None,
        }
    }
    /// Sets the originating tier.
    pub fn with_tier(mut self, value: u8) -> Self {
        self.tier = Some(value);
        self
    }
    /// Sets the associated session.
    pub fn with_session_id(mut self, value: SessionId) -> Self {
        self.session_id = Some(value);
        self
    }
}

/// Opaque identity tying feedback to one exact proxy selection.
///
/// Clones share a one-shot report guard. Reporting one clone makes every other clone a duplicate.
#[derive(Clone)]
pub struct ProxyFeedbackToken {
    inner: Arc<ProxyFeedbackTokenInner>,
}

impl fmt::Debug for ProxyFeedbackToken {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ProxyFeedbackToken")
            .field("selection_id", &self.inner.selection_id)
            .field("tier", &self.inner.tier)
            .finish_non_exhaustive()
    }
}

struct ProxyFeedbackTokenInner {
    configuration_id: u64,
    selection_id: u64,
    domain: Option<String>,
    epoch: u64,
    tier: Option<usize>,
    kind: FeedbackTokenKind,
    reported: AtomicBool,
}

#[derive(Debug, Clone, Copy)]
enum FeedbackTokenKind {
    Stateless,
    Normal,
    Probe { from_tier: usize, to_tier: usize },
    Exhausted,
}

/// A selected proxy route plus the token required for exact feedback.
///
/// A selected direct route has no [`ProxyInfo`] but returns `true` from [`Self::is_direct`]. An
/// exhausted tier configuration also has no proxy information and is distinguished by
/// [`Self::is_exhausted`].
#[derive(Debug, Clone)]
#[must_use = "proxy selections should be used and their outcomes should be reported"]
pub struct ProxySelection {
    proxy_info: Option<ProxyInfo>,
    feedback_token: ProxyFeedbackToken,
    exhausted: bool,
}

impl ProxySelection {
    /// Borrows parsed connection metadata, or `None` for direct and exhausted selections.
    pub fn proxy_info(&self) -> Option<&ProxyInfo> {
        self.proxy_info.as_ref()
    }

    /// Borrows the selected proxy URL, or `None` for direct and exhausted selections.
    pub fn proxy_url(&self) -> Option<&Url> {
        self.proxy_info.as_ref().map(|info| &info.url)
    }

    /// Returns the configured tier that supplied this selection.
    pub fn tier(&self) -> Option<u8> {
        self.feedback_token.inner.tier.map(tier_as_u8)
    }

    /// Returns whether this selection uses a direct connection.
    pub fn is_direct(&self) -> bool {
        !self.exhausted && self.proxy_info.is_none()
    }

    /// Returns whether the tier configuration has no route available under its exhaustion policy.
    pub fn is_exhausted(&self) -> bool {
        self.exhausted
    }

    /// Borrows the opaque token used by [`ProxyConfiguration::report_outcome`].
    pub fn feedback_token(&self) -> &ProxyFeedbackToken {
        &self.feedback_token
    }

    /// Consumes the selection without discarding its feedback token.
    pub fn into_parts(self) -> (Option<ProxyInfo>, ProxyFeedbackToken) {
        (self.proxy_info, self.feedback_token)
    }
}

enum ProxyInner {
    Static {
        urls: Vec<Url>,
        rotation: RotationStrategy,
        cursor: AtomicUsize,
    },
    Custom(Arc<dyn ProxyResolver>),
    Tiered(TieredState),
}

struct TieredState {
    tiers: Vec<Vec<Option<Url>>>,
    options: TieredProxyOptions,
    domains: Mutex<DomainTable>,
    next_epoch: AtomicU64,
}

struct DomainTier {
    active_tier: Option<usize>,
    epoch: u64,
    successful_reports: u32,
    endpoint_cursor: u64,
    pending_probe: Option<PendingProbe>,
    exhausted: bool,
    history: VecDeque<ProxyOutcome>,
    last_used: u64,
    legacy_token: Option<ProxyFeedbackToken>,
}

#[derive(Default)]
struct DomainTable {
    entries: HashMap<String, DomainTier>,
    clock: u64,
}

#[derive(Debug)]
struct PendingProbe {
    selection_id: u64,
    target_tier: usize,
    token: Weak<ProxyFeedbackTokenInner>,
}

/// Static, custom, or per-domain tiered proxy selection.
///
/// ```
/// use millipede_core::proxy::ProxyConfiguration;
/// let config = ProxyConfiguration::round_robin([url::Url::parse("http://proxy.example")?]);
/// assert!(format!("{config:?}").contains("Static"));
/// # Ok::<(), url::ParseError>(())
/// ```
pub struct ProxyConfiguration {
    configuration_id: u64,
    next_selection_id: AtomicU64,
    inner: ProxyInner,
}

impl ProxyConfiguration {
    /// Creates a round-robin static list.
    pub fn round_robin(urls: impl IntoIterator<Item = Url>) -> Self {
        Self::rotating(urls, RotationStrategy::RoundRobin)
    }
    /// Creates a static list using `rotation`.
    pub fn rotating(urls: impl IntoIterator<Item = Url>, rotation: RotationStrategy) -> Self {
        Self::with_inner(ProxyInner::Static {
            urls: urls.into_iter().collect(),
            rotation,
            cursor: AtomicUsize::new(0),
        })
    }
    /// Creates a configuration backed by a custom resolver.
    pub fn custom<R: ProxyResolver>(resolver: R) -> Self {
        Self::with_inner(ProxyInner::Custom(Arc::new(resolver)))
    }
    /// Creates tiered rotation using bounded default state and recovery settings.
    pub fn tiered(tiers: Vec<Vec<Option<Url>>>) -> Self {
        Self::tiered_with_options(tiers, TieredProxyOptions::default())
    }
    /// Creates tiered rotation with a lower-tier probe after `probe_interval` successful reports.
    pub fn tiered_with_probe_interval(tiers: Vec<Vec<Option<Url>>>, probe_interval: u32) -> Self {
        Self::tiered_with_options(
            tiers,
            TieredProxyOptions::default().probe_after_successes(probe_interval),
        )
    }

    /// Creates tiered rotation with explicit bounded-state and exhaustion settings.
    ///
    /// Empty tiers are skipped during escalation and recovery. A tier containing `None` is usable
    /// and selects a direct connection. Configurations with more than 256 tiers are rejected
    /// because [`ProxyInfo::tier`] is represented by `u8`.
    ///
    /// # Panics
    ///
    /// Panics when `tiers` contains more than 256 entries.
    pub fn tiered_with_options(tiers: Vec<Vec<Option<Url>>>, options: TieredProxyOptions) -> Self {
        assert!(
            tiers.len() <= usize::from(u8::MAX) + 1,
            "tiered proxy configurations support at most 256 tiers"
        );
        Self::with_inner(ProxyInner::Tiered(TieredState {
            tiers,
            options: options.normalized(),
            domains: Mutex::new(DomainTable::default()),
            next_epoch: AtomicU64::new(1),
        }))
    }

    fn with_inner(inner: ProxyInner) -> Self {
        Self {
            configuration_id: NEXT_PROXY_CONFIGURATION_ID.fetch_add(1, Ordering::Relaxed),
            next_selection_id: AtomicU64::new(1),
            inner,
        }
    }

    /// Selects a route and returns an opaque token for exact outcome feedback.
    pub async fn select(&self, ctx: ProxyResolveContext<'_>) -> Result<ProxySelection, CrawlError> {
        self.select_with_options(ctx, ProxySelectionOptions::default())
            .await
    }

    /// Selects a route with an explicit deterministic proxy-rotation generation.
    pub async fn select_with_options(
        &self,
        ctx: ProxyResolveContext<'_>,
        options: ProxySelectionOptions,
    ) -> Result<ProxySelection, CrawlError> {
        self.select_internal(ctx, options, false).await
    }

    async fn select_internal(
        &self,
        ctx: ProxyResolveContext<'_>,
        options: ProxySelectionOptions,
        legacy: bool,
    ) -> Result<ProxySelection, CrawlError> {
        match &self.inner {
            ProxyInner::Static {
                urls,
                rotation,
                cursor,
            } => {
                let url = if urls.is_empty() {
                    None
                } else {
                    let base = if let Some(session_id) = ctx.session_id {
                        sticky_endpoint_index(session_id.as_str(), 0, urls.len())
                    } else if let Some(request) = ctx.request {
                        sticky_endpoint_index(request.id.as_str(), 0, urls.len())
                    } else {
                        match rotation {
                            RotationStrategy::RoundRobin => {
                                cursor.fetch_add(1, Ordering::Relaxed) % urls.len()
                            }
                            RotationStrategy::Random => {
                                crate::util::rand_u64() as usize % urls.len()
                            }
                        }
                    };
                    let index = rotate_index(base, options.proxy_rotation, urls.len());
                    Some(urls[index].clone())
                };
                Ok(self.stateless_selection(url, ctx.session_id.cloned()))
            }
            ProxyInner::Custom(resolver) => {
                let url = resolver.resolve_with_options(ctx, options).await?;
                Ok(self.stateless_selection(url, ctx.session_id.cloned()))
            }
            ProxyInner::Tiered(state) => Ok(self.select_tiered(state, ctx, options, legacy)),
        }
    }

    fn stateless_selection(
        &self,
        url: Option<Url>,
        session_id: Option<SessionId>,
    ) -> ProxySelection {
        let selection_id = self.next_selection_id.fetch_add(1, Ordering::Relaxed);
        let token = self.make_token(selection_id, None, 0, None, FeedbackTokenKind::Stateless);
        ProxySelection {
            proxy_info: url.map(|url| {
                let mut info = ProxyInfo::from_url(url);
                info.session_id = session_id;
                info
            }),
            feedback_token: token,
            exhausted: false,
        }
    }

    fn select_tiered(
        &self,
        state: &TieredState,
        ctx: ProxyResolveContext<'_>,
        options: ProxySelectionOptions,
        legacy: bool,
    ) -> ProxySelection {
        let key = domain_key(ctx);
        let first_tier = first_usable_tier(&state.tiers);
        let selection_id = self.next_selection_id.fetch_add(1, Ordering::Relaxed);
        let mut domains = state
            .domains
            .lock()
            .unwrap_or_else(|error| error.into_inner());

        if !domains.entries.contains_key(&key) {
            if domains.entries.len() >= state.options.max_domains {
                let evicted = domains
                    .entries
                    .iter()
                    .min_by(|(left_key, left), (right_key, right)| {
                        left.last_used
                            .cmp(&right.last_used)
                            .then_with(|| left_key.cmp(right_key))
                    })
                    .map(|(domain, _)| domain.clone());
                if let Some(evicted) = evicted {
                    domains.entries.remove(&evicted);
                }
            }
            domains.clock = domains.clock.saturating_add(1);
            let last_used = domains.clock;
            domains.entries.insert(
                key.clone(),
                DomainTier {
                    active_tier: first_tier,
                    epoch: state.next_epoch.fetch_add(1, Ordering::Relaxed),
                    successful_reports: 0,
                    endpoint_cursor: 0,
                    pending_probe: None,
                    exhausted: first_tier.is_none(),
                    history: VecDeque::with_capacity(state.options.history_capacity),
                    last_used,
                    legacy_token: None,
                },
            );
        }

        domains.clock = domains.clock.saturating_add(1);
        let last_used = domains.clock;
        let domain = domains.entries.get_mut(&key).expect("domain inserted");
        domain.last_used = last_used;

        if domain.exhausted || domain.active_tier.is_none() {
            let token = self.make_token(
                selection_id,
                Some(key),
                domain.epoch,
                domain.active_tier,
                FeedbackTokenKind::Exhausted,
            );
            if legacy {
                domain.legacy_token = Some(token.clone());
            }
            return ProxySelection {
                proxy_info: None,
                feedback_token: token,
                exhausted: true,
            };
        }

        let active_tier = domain.active_tier.expect("checked above");
        if domain
            .pending_probe
            .as_ref()
            .is_some_and(|probe| probe.token.upgrade().is_none())
        {
            domain.pending_probe = None;
        }
        let recovery_tier = previous_usable_tier(&state.tiers, active_tier);
        let should_probe = domain.pending_probe.is_none()
            && recovery_tier.is_some()
            && domain.successful_reports >= state.options.probe_after_successes;
        let (serving_tier, token_kind, pending_probe_target) = if should_probe {
            let target_tier = recovery_tier.expect("checked above");
            (
                target_tier,
                FeedbackTokenKind::Probe {
                    from_tier: active_tier,
                    to_tier: target_tier,
                },
                Some(target_tier),
            )
        } else {
            (active_tier, FeedbackTokenKind::Normal, None)
        };

        let tier = &state.tiers[serving_tier];
        debug_assert!(!tier.is_empty());
        let base = if let Some(session_id) = ctx.session_id {
            sticky_endpoint_index(session_id.as_str(), serving_tier, tier.len())
        } else if let Some(request) = ctx.request {
            sticky_endpoint_index(request.id.as_str(), serving_tier, tier.len())
        } else {
            domain.endpoint_cursor as usize % tier.len()
        };
        domain.endpoint_cursor = domain.endpoint_cursor.saturating_add(1);
        let endpoint_index = rotate_index(base, options.proxy_rotation, tier.len());
        let url = tier[endpoint_index].clone();
        let token = self.make_token(
            selection_id,
            Some(key),
            domain.epoch,
            Some(serving_tier),
            token_kind,
        );
        if let Some(target_tier) = pending_probe_target {
            domain.pending_probe = Some(PendingProbe {
                selection_id,
                target_tier,
                token: Arc::downgrade(&token.inner),
            });
        }
        if legacy {
            domain.legacy_token = Some(token.clone());
        }
        ProxySelection {
            proxy_info: url.map(|url| {
                let mut info = ProxyInfo::from_url(url);
                info.tier = Some(tier_as_u8(serving_tier));
                info.session_id = ctx.session_id.cloned();
                info
            }),
            feedback_token: token,
            exhausted: false,
        }
    }

    fn make_token(
        &self,
        selection_id: u64,
        domain: Option<String>,
        epoch: u64,
        tier: Option<usize>,
        kind: FeedbackTokenKind,
    ) -> ProxyFeedbackToken {
        ProxyFeedbackToken {
            inner: Arc::new(ProxyFeedbackTokenInner {
                configuration_id: self.configuration_id,
                selection_id,
                domain,
                epoch,
                tier,
                kind,
                reported: AtomicBool::new(false),
            }),
        }
    }

    /// Selects the next proxy URL, or `None` for a direct request.
    pub async fn new_url(&self, ctx: ProxyResolveContext<'_>) -> Result<Option<Url>, CrawlError> {
        let selection = self
            .select_internal(ctx, ProxySelectionOptions::default(), true)
            .await?;
        if selection.is_exhausted() {
            return Err(CrawlError::non_retryable(anyhow::anyhow!(
                "proxy tiers are exhausted"
            )));
        }
        Ok(selection.proxy_url().cloned())
    }
    /// Selects and parses the next proxy, retaining tier and session metadata.
    pub async fn new_proxy_info(
        &self,
        ctx: ProxyResolveContext<'_>,
    ) -> Result<Option<ProxyInfo>, CrawlError> {
        let selection = self
            .select_internal(ctx, ProxySelectionOptions::default(), true)
            .await?;
        if selection.is_exhausted() {
            return Err(CrawlError::non_retryable(anyhow::anyhow!(
                "proxy tiers are exhausted"
            )));
        }
        Ok(selection.into_parts().0)
    }

    /// Reports an outcome for the exact selection represented by `token`.
    ///
    /// This compatibility method applies state-machine transitions. Use
    /// [`Self::report_outcome_with_disposition`] when policy should control whether the factual
    /// outcome changes proxy tiers.
    pub fn report_outcome(
        &self,
        token: &ProxyFeedbackToken,
        outcome: ProxyOutcome,
    ) -> ProxyFeedbackResult {
        self.report_outcome_with_disposition(
            token,
            outcome,
            ProxyFeedbackDisposition::ApplyTransition,
        )
    }

    /// Reports an outcome for an exact selection with an explicit state-machine disposition.
    pub fn report_outcome_with_disposition(
        &self,
        token: &ProxyFeedbackToken,
        outcome: ProxyOutcome,
        disposition: ProxyFeedbackDisposition,
    ) -> ProxyFeedbackResult {
        if token.inner.configuration_id != self.configuration_id {
            return ProxyFeedbackResult::Foreign;
        }
        if token.inner.reported.swap(true, Ordering::AcqRel) {
            return ProxyFeedbackResult::Duplicate;
        }

        let ProxyInner::Tiered(state) = &self.inner else {
            return ProxyFeedbackResult::Recorded;
        };
        let Some(key) = token.inner.domain.as_ref() else {
            return ProxyFeedbackResult::Stale;
        };
        let mut domains = state
            .domains
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        let Some(domain) = domains.entries.get_mut(key) else {
            return ProxyFeedbackResult::Stale;
        };
        if domain.epoch != token.inner.epoch {
            return ProxyFeedbackResult::Stale;
        }

        let result = match token.inner.kind {
            FeedbackTokenKind::Stateless => ProxyFeedbackResult::Stale,
            FeedbackTokenKind::Exhausted => {
                if !domain.exhausted {
                    ProxyFeedbackResult::Stale
                } else {
                    ProxyFeedbackResult::Unavailable {
                        tier: domain.active_tier.map(tier_as_u8),
                    }
                }
            }
            FeedbackTokenKind::Normal => {
                let Some(active_tier) = domain.active_tier else {
                    return ProxyFeedbackResult::Stale;
                };
                if domain.exhausted || token.inner.tier != Some(active_tier) {
                    return ProxyFeedbackResult::Stale;
                }
                retain_outcome(domain, outcome, state.options.history_capacity);
                match outcome {
                    ProxyOutcome::Success => {
                        domain.successful_reports = domain.successful_reports.saturating_add(1);
                        ProxyFeedbackResult::Recorded
                    }
                    ProxyOutcome::Blocked | ProxyOutcome::TransportFailure => {
                        domain.successful_reports = 0;
                        if matches!(disposition, ProxyFeedbackDisposition::RecordOnly) {
                            ProxyFeedbackResult::Recorded
                        } else {
                            domain.pending_probe = None;
                            domain.epoch = state.next_epoch.fetch_add(1, Ordering::Relaxed);
                            if let Some(next_tier) = next_usable_tier(&state.tiers, active_tier) {
                                domain.active_tier = Some(next_tier);
                                ProxyFeedbackResult::Escalated {
                                    from_tier: tier_as_u8(active_tier),
                                    to_tier: tier_as_u8(next_tier),
                                }
                            } else {
                                let unavailable = matches!(
                                    state.options.exhaustion_policy,
                                    ProxyExhaustionPolicy::MarkExhausted
                                );
                                domain.exhausted = unavailable;
                                if unavailable {
                                    ProxyFeedbackResult::Unavailable {
                                        tier: Some(tier_as_u8(active_tier)),
                                    }
                                } else {
                                    ProxyFeedbackResult::Exhausted {
                                        tier: Some(tier_as_u8(active_tier)),
                                    }
                                }
                            }
                        }
                    }
                    ProxyOutcome::Abandoned => ProxyFeedbackResult::Recorded,
                }
            }
            FeedbackTokenKind::Probe { from_tier, to_tier } => {
                let exact_probe = domain.pending_probe.as_ref().is_some_and(|probe| {
                    probe.selection_id == token.inner.selection_id && probe.target_tier == to_tier
                });
                if domain.exhausted
                    || domain.active_tier != Some(from_tier)
                    || token.inner.tier != Some(to_tier)
                    || !exact_probe
                {
                    return ProxyFeedbackResult::Stale;
                }
                domain.pending_probe = None;
                match outcome {
                    ProxyOutcome::Success => {
                        retain_outcome(domain, outcome, state.options.history_capacity);
                        domain.successful_reports = 0;
                        if matches!(disposition, ProxyFeedbackDisposition::RecordOnly) {
                            ProxyFeedbackResult::Recorded
                        } else {
                            domain.epoch = state.next_epoch.fetch_add(1, Ordering::Relaxed);
                            domain.active_tier = Some(to_tier);
                            ProxyFeedbackResult::Recovered {
                                from_tier: tier_as_u8(from_tier),
                                to_tier: tier_as_u8(to_tier),
                            }
                        }
                    }
                    ProxyOutcome::Blocked | ProxyOutcome::TransportFailure => {
                        retain_outcome(domain, outcome, state.options.history_capacity);
                        domain.successful_reports = 0;
                        if matches!(disposition, ProxyFeedbackDisposition::ApplyTransition) {
                            domain.epoch = state.next_epoch.fetch_add(1, Ordering::Relaxed);
                        }
                        ProxyFeedbackResult::Recorded
                    }
                    ProxyOutcome::Abandoned => ProxyFeedbackResult::Recorded,
                }
            }
        };

        if !matches!(
            result,
            ProxyFeedbackResult::Stale
                | ProxyFeedbackResult::Duplicate
                | ProxyFeedbackResult::Foreign
        ) {
            domains.clock = domains.clock.saturating_add(1);
            let last_used = domains.clock;
            if let Some(domain) = domains.entries.get_mut(key) {
                domain.last_used = last_used;
                if domain
                    .legacy_token
                    .as_ref()
                    .is_some_and(|legacy| legacy.inner.selection_id == token.inner.selection_id)
                {
                    domain.legacy_token = None;
                }
            }
        }
        result
    }

    /// Reports an outcome using the token stored in `selection`.
    ///
    /// This compatibility method applies state-machine transitions. Use
    /// [`Self::report_selection_with_disposition`] to retain factual feedback without necessarily
    /// changing tiers.
    pub fn report_selection(
        &self,
        selection: &ProxySelection,
        outcome: ProxyOutcome,
    ) -> ProxyFeedbackResult {
        self.report_outcome(selection.feedback_token(), outcome)
    }

    /// Reports an outcome for `selection` with an explicit state-machine disposition.
    pub fn report_selection_with_disposition(
        &self,
        selection: &ProxySelection,
        outcome: ProxyOutcome,
        disposition: ProxyFeedbackDisposition,
    ) -> ProxyFeedbackResult {
        self.report_outcome_with_disposition(selection.feedback_token(), outcome, disposition)
    }

    /// Reports that `target` was blocked using the latest legacy URL selection for its domain.
    pub fn report_blocked(&self, target: &Url) {
        self.report_legacy(target, ProxyOutcome::Blocked);
    }

    /// Reports success using the latest legacy URL selection for `target`'s domain.
    pub fn report_success(&self, target: &Url) {
        self.report_legacy(target, ProxyOutcome::Success);
    }

    fn report_legacy(&self, target: &Url, outcome: ProxyOutcome) {
        let ProxyInner::Tiered(state) = &self.inner else {
            return;
        };
        let key = target.host_str().unwrap_or_default().to_owned();
        let token = {
            let mut domains = state
                .domains
                .lock()
                .unwrap_or_else(|error| error.into_inner());
            domains
                .entries
                .get_mut(&key)
                .and_then(|domain| domain.legacy_token.take())
        };
        if let Some(token) = token {
            let _ = self.report_outcome(&token, outcome);
        }
    }
}

fn domain_key(ctx: ProxyResolveContext<'_>) -> String {
    ctx.request
        .and_then(|request| request.url.host_str())
        .unwrap_or_default()
        .to_ascii_lowercase()
}

fn first_usable_tier(tiers: &[Vec<Option<Url>>]) -> Option<usize> {
    tiers.iter().position(|tier| !tier.is_empty())
}

fn next_usable_tier(tiers: &[Vec<Option<Url>>], tier: usize) -> Option<usize> {
    tiers
        .iter()
        .enumerate()
        .skip(tier.saturating_add(1))
        .find_map(|(index, tier)| (!tier.is_empty()).then_some(index))
}

fn previous_usable_tier(tiers: &[Vec<Option<Url>>], tier: usize) -> Option<usize> {
    tiers[..tier]
        .iter()
        .enumerate()
        .rev()
        .find_map(|(index, tier)| (!tier.is_empty()).then_some(index))
}

fn retain_outcome(domain: &mut DomainTier, outcome: ProxyOutcome, capacity: usize) {
    if capacity == 0 {
        return;
    }
    if domain.history.len() >= capacity {
        domain.history.pop_front();
    }
    domain.history.push_back(outcome);
}

fn sticky_endpoint_index(key: &str, tier: usize, len: usize) -> usize {
    const OFFSET: u64 = 0xcbf2_9ce4_8422_2325;
    const PRIME: u64 = 0x0000_0100_0000_01b3;
    let mut hash = OFFSET;
    for byte in key
        .as_bytes()
        .iter()
        .copied()
        .chain((tier as u64).to_le_bytes())
    {
        hash ^= u64::from(byte);
        hash = hash.wrapping_mul(PRIME);
    }
    (hash % len as u64) as usize
}

fn rotate_index(base: usize, generation: u32, len: usize) -> usize {
    (base + generation as usize % len) % len
}

fn tier_as_u8(tier: usize) -> u8 {
    u8::try_from(tier).expect("tier count validated at construction")
}

impl fmt::Debug for ProxyConfiguration {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let variant = match self.inner {
            ProxyInner::Static { .. } => "Static",
            ProxyInner::Custom(_) => "Custom",
            ProxyInner::Tiered(_) => "Tiered",
        };
        formatter
            .debug_struct("ProxyConfiguration")
            .field("variant", &variant)
            .finish()
    }
}

#[cfg(test)]
mod tier_state_tests {
    use super::*;

    #[test]
    fn sticky_endpoint_hash_is_a_stable_cross_platform_contract() {
        assert_eq!(sticky_endpoint_index("session-a", 3, 17), 9);
    }

    #[tokio::test]
    async fn retained_history_never_exceeds_its_configured_capacity() {
        let config = ProxyConfiguration::tiered_with_options(
            vec![vec![Some(Url::parse("http://proxy.example").unwrap())]],
            TieredProxyOptions::new().history_capacity(2),
        );
        let request = Request::get("https://history.example/path")
            .build()
            .unwrap();
        let context = ProxyResolveContext::new().request(&request);

        for outcome in [
            ProxyOutcome::Success,
            ProxyOutcome::Success,
            ProxyOutcome::Success,
        ] {
            let selection = config.select(context).await.unwrap();
            assert_eq!(
                config.report_selection(&selection, outcome),
                ProxyFeedbackResult::Recorded
            );
        }

        let ProxyInner::Tiered(state) = &config.inner else {
            unreachable!();
        };
        let domains = state.domains.lock().unwrap();
        let domain = domains.entries.get("history.example").unwrap();
        assert_eq!(domain.history.len(), 2);
    }

    #[tokio::test]
    async fn record_only_retains_failure_and_resets_success_without_transitioning() {
        let low = Url::parse("http://low.example").unwrap();
        let high = Url::parse("http://high.example").unwrap();
        let config = ProxyConfiguration::tiered_with_options(
            vec![vec![Some(low)], vec![Some(high.clone())]],
            TieredProxyOptions::new()
                .probe_after_successes(2)
                .history_capacity(4),
        );
        let request = Request::get("https://record-only.example/path")
            .build()
            .unwrap();
        let context = ProxyResolveContext::new().request(&request);

        let initial = config.select(context).await.unwrap();
        assert!(matches!(
            config.report_selection(&initial, ProxyOutcome::Blocked),
            ProxyFeedbackResult::Escalated { .. }
        ));
        let success = config.select(context).await.unwrap();
        assert_eq!(
            config.report_selection(&success, ProxyOutcome::Success),
            ProxyFeedbackResult::Recorded
        );
        let observed_block = config.select(context).await.unwrap();
        assert_eq!(
            config.report_selection_with_disposition(
                &observed_block,
                ProxyOutcome::Blocked,
                ProxyFeedbackDisposition::RecordOnly,
            ),
            ProxyFeedbackResult::Recorded
        );

        let next = config.select(context).await.unwrap();
        assert_eq!(next.proxy_url(), Some(&high));
        let ProxyInner::Tiered(state) = &config.inner else {
            unreachable!();
        };
        let domains = state.domains.lock().unwrap();
        let domain = domains.entries.get("record-only.example").unwrap();
        assert_eq!(domain.active_tier, Some(1));
        assert_eq!(domain.successful_reports, 0);
        assert_eq!(domain.history.back(), Some(&ProxyOutcome::Blocked));
    }

    #[tokio::test]
    async fn record_only_exact_probe_feedback_releases_the_probe_without_recovery() {
        let low = Url::parse("http://low.example").unwrap();
        let high = Url::parse("http://high.example").unwrap();
        let config = ProxyConfiguration::tiered_with_options(
            vec![vec![Some(low.clone())], vec![Some(high.clone())]],
            TieredProxyOptions::new().probe_after_successes(1),
        );
        let request = Request::get("https://record-probe.example/path")
            .build()
            .unwrap();
        let context = ProxyResolveContext::new().request(&request);

        let initial = config.select(context).await.unwrap();
        let _ = config.report_selection(&initial, ProxyOutcome::Blocked);
        let high_selection = config.select(context).await.unwrap();
        let _ = config.report_selection(&high_selection, ProxyOutcome::Success);
        let probe = config.select(context).await.unwrap();
        assert_eq!(probe.proxy_url(), Some(&low));
        assert_eq!(
            config.report_selection_with_disposition(
                &probe,
                ProxyOutcome::Success,
                ProxyFeedbackDisposition::RecordOnly,
            ),
            ProxyFeedbackResult::Recorded
        );

        let next = config.select(context).await.unwrap();
        assert_eq!(next.proxy_url(), Some(&high));
        let ProxyInner::Tiered(state) = &config.inner else {
            unreachable!();
        };
        let domains = state.domains.lock().unwrap();
        let domain = domains.entries.get("record-probe.example").unwrap();
        assert!(domain.pending_probe.is_none());
        assert_eq!(domain.active_tier, Some(1));
    }
}

/// Synchronous policy selecting a proxy bucket for a request.
///
/// ```
/// # use millipede_core::proxy::{ProxyKind, ProxyRouteContext, ProxyStrategy};
/// # struct DefaultRoute;
/// # impl ProxyStrategy for DefaultRoute { fn route(&self, _: &ProxyRouteContext<'_>) -> ProxyKind { ProxyKind::Default } }
/// ```
pub trait ProxyStrategy: Send + Sync + 'static {
    /// Selects the logical proxy bucket.
    fn route(&self, ctx: &ProxyRouteContext<'_>) -> ProxyKind;
}

/// Borrowed inputs available to a [`ProxyStrategy`].
///
/// ```
/// # use millipede_core::{proxy::ProxyRouteContext, request::Request};
/// # let request = Request::get("https://example.com").build()?;
/// let context = ProxyRouteContext::new(&request, 0).previous_profile_key("old");
/// assert_eq!(context.previous_profile_key, Some("old"));
/// # Ok::<(), millipede_core::request::RequestBuildError>(())
/// ```
pub struct ProxyRouteContext<'a> {
    /// Request being routed.
    pub request: &'a Request,
    /// Zero-based attempt.
    pub attempt: u32,
    /// Profile selected on the previous attempt, when any.
    pub previous_profile_key: Option<&'a str>,
}

impl<'a> ProxyRouteContext<'a> {
    /// Creates a route context.
    pub fn new(request: &'a Request, attempt: u32) -> Self {
        Self {
            request,
            attempt,
            previous_profile_key: None,
        }
    }
    /// Sets the prior profile key.
    pub fn previous_profile_key(mut self, value: &'a str) -> Self {
        self.previous_profile_key = Some(value);
        self
    }
}

/// Logical proxy configuration bucket.
///
/// ```
/// use millipede_core::proxy::ProxyKind;
/// assert_eq!(ProxyKind::default(), ProxyKind::Default);
/// ```
#[derive(Debug, Clone, PartialEq, Eq, Hash, Default)]
#[non_exhaustive]
pub enum ProxyKind {
    /// General-purpose proxy configuration.
    #[default]
    Default,
    /// Proxy configuration specialized for media assets.
    MediaAsset,
    /// User-named proxy configuration.
    Custom(String),
}

/// Named proxy configurations with deterministic fallbacks.
///
/// ```
/// use millipede_core::proxy::{ProxyBuckets, ProxyKind};
/// assert!(ProxyBuckets::new().for_kind(&ProxyKind::Default).is_none());
/// ```
#[derive(Default)]
#[must_use = "proxy buckets do nothing unless installed on a crawler"]
pub struct ProxyBuckets {
    default_bucket: Option<ProxyConfiguration>,
    media: Option<ProxyConfiguration>,
    custom: HashMap<String, ProxyConfiguration>,
}

impl ProxyBuckets {
    /// Creates empty buckets.
    pub fn new() -> Self {
        Self::default()
    }
    /// Sets the default bucket.
    pub fn with_default(mut self, value: ProxyConfiguration) -> Self {
        self.default_bucket = Some(value);
        self
    }
    /// Sets the media bucket.
    pub fn with_media(mut self, value: ProxyConfiguration) -> Self {
        self.media = Some(value);
        self
    }
    /// Inserts or replaces a named custom bucket.
    pub fn with_custom(mut self, name: impl Into<String>, value: ProxyConfiguration) -> Self {
        self.custom.insert(name.into(), value);
        self
    }
    /// Finds a bucket, falling media and unknown custom names back to the default.
    pub fn for_kind(&self, kind: &ProxyKind) -> Option<&ProxyConfiguration> {
        match kind {
            ProxyKind::Default => self.default_bucket.as_ref(),
            ProxyKind::MediaAsset => self.media.as_ref().or(self.default_bucket.as_ref()),
            ProxyKind::Custom(name) => self.custom.get(name).or(self.default_bucket.as_ref()),
        }
    }
}

impl fmt::Debug for ProxyBuckets {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ProxyBuckets")
            .field("default_bucket", &self.default_bucket)
            .field("media", &self.media)
            .field("custom", &self.custom)
            .finish()
    }
}
