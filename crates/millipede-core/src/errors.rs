//! Crawl errors and their retry semantics.

use crate::{
    antibot::{BlockAction, BlockDetection, BlockExecution},
    proxy::ProxyInfo,
    request::{Method, RequestBuildError},
    session::{Session, SessionId},
};
use std::{
    fmt,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

/// Maximum number of characters retained from a proxy transport error as block evidence.
pub const PROXY_ERROR_EVIDENCE_MAX_CHARS: usize = 512;

/// Converts a proxy transport error into bounded block evidence.
pub fn proxy_error_evidence(error: &impl fmt::Display) -> String {
    error
        .to_string()
        .chars()
        .take(PROXY_ERROR_EVIDENCE_MAX_CHARS)
        .collect()
}

/// Returns whether a requested proxy rotation could not be applied.
pub fn proxy_rotation_mitigation_unavailable(
    action: &BlockAction,
    result: Option<crate::proxy::ProxyFeedbackResult>,
) -> bool {
    matches!(action, BlockAction::RotateProxy)
        && matches!(
            result,
            None | Some(crate::proxy::ProxyFeedbackResult::Unavailable { .. })
        )
}

/// Adds attempt metadata omitted by a hook-created block failure.
pub fn enrich_hook_block_failure(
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

/// Owned block-policy result carried across kind, smart-promotion, and engine boundaries.
#[derive(Debug, Clone, thiserror::Error)]
#[error("{detection}; mitigation: {action:?}")]
#[non_exhaustive]
pub struct BlockFailure {
    /// Typed detector output.
    pub detection: BlockDetection,
    /// Policy action selected for the failed attempt.
    pub action: BlockAction,
    /// Response status when available.
    pub status: Option<http::StatusCode>,
    /// Session used by the attempt.
    pub session_id: Option<SessionId>,
    /// Exact proxy metadata used by the attempt.
    pub proxy_info: Option<ProxyInfo>,
    /// Buffered response size when known.
    pub response_bytes: Option<usize>,
    /// Server-requested delay before another attempt, when supplied.
    pub retry_after: Option<Duration>,
    /// Execution path on which the block was observed.
    pub execution: BlockExecution,
    attempt_session: Option<Arc<Session>>,
    mitigation_exhausted: Arc<AtomicBool>,
}

impl BlockFailure {
    /// Creates a typed block-policy failure.
    pub fn new(detection: BlockDetection, action: BlockAction, execution: BlockExecution) -> Self {
        Self {
            detection,
            action,
            status: None,
            session_id: None,
            proxy_info: None,
            response_bytes: None,
            retry_after: None,
            execution,
            attempt_session: None,
            mitigation_exhausted: Arc::new(AtomicBool::new(false)),
        }
    }

    /// Sets response status metadata.
    pub fn with_status(mut self, status: http::StatusCode) -> Self {
        self.status = Some(status);
        self
    }

    /// Sets session metadata.
    pub fn with_session_id(mut self, session_id: SessionId) -> Self {
        self.session_id = Some(session_id);
        self
    }

    /// Retains the exact session for an in-attempt transport handoff, such as smart browser
    /// promotion, without checking it out or counting another use.
    pub fn with_session(mut self, session: Arc<Session>) -> Self {
        self.session_id = Some(session.id().clone());
        self.attempt_session = Some(session);
        self
    }

    /// Borrows the exact attempt session when the producing crawler kind retained it.
    pub fn session(&self) -> Option<&Arc<Session>> {
        self.attempt_session.as_ref()
    }

    /// Sets proxy metadata.
    pub fn with_proxy_info(mut self, proxy_info: ProxyInfo) -> Self {
        self.proxy_info = Some(proxy_info);
        self
    }

    /// Sets buffered response size metadata.
    pub fn with_response_bytes(mut self, response_bytes: usize) -> Self {
        self.response_bytes = Some(response_bytes);
        self
    }

    /// Sets the server-requested delay before another attempt.
    pub fn with_retry_after(mut self, retry_after: Duration) -> Self {
        self.retry_after = Some(retry_after);
        self
    }

    /// Marks the selected mitigation unavailable so the engine preserves this failure as terminal.
    ///
    /// Clones share this state. Crawler kinds use it when an exact proxy-rotation attempt reports
    /// terminal tier exhaustion after the policy has already selected `RotateProxy`.
    pub fn mark_mitigation_exhausted(&self) {
        self.mitigation_exhausted.store(true, Ordering::Release);
    }

    /// Returns whether the selected mitigation was found to be unavailable.
    pub fn mitigation_exhausted(&self) -> bool {
        self.mitigation_exhausted.load(Ordering::Acquire)
    }
}

/// An error produced while processing a crawl request.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum CrawlError {
    /// A retryable error that counts against the request retry limit.
    #[error("retryable: {0}")]
    Retry(#[source] anyhow::Error),
    /// A retryable error that rotates the current session.
    #[error("session: {0}")]
    Session(#[source] anyhow::Error),
    /// A retryable error that ignores the request retry limit.
    #[error("force-retry: {0}")]
    ForceRetry(#[source] anyhow::Error),
    /// A permanent request error that invokes the failure handler.
    #[error("non-retryable: {0}")]
    NonRetryable(#[source] anyhow::Error),
    /// A critical error that aborts the crawler.
    #[error("critical: {0}")]
    Critical(#[source] anyhow::Error),
    /// No registered route matched a request's label and method.
    #[error("missing route for label {label:?} ({method})")]
    MissingRoute {
        /// The request routing label.
        label: Option<String>,
        /// The request HTTP method.
        method: Method,
    },
    /// A known anti-bot or web application firewall response was detected.
    #[error("anti-bot detected: {tech:?}")]
    AntiBotDetected {
        /// The detected anti-bot technology.
        tech: AntiBotTech,
        /// The underlying detection error.
        #[source]
        source: anyhow::Error,
    },
    /// A block classified and evaluated by the typed mitigation policy.
    #[error("blocked: {0}")]
    Blocked(#[source] Box<BlockFailure>),
}

/// A recognized anti-bot or web application firewall technology.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum AntiBotTech {
    /// Cloudflare protection.
    Cloudflare,
    /// DataDome protection.
    DataDome,
    /// PerimeterX protection.
    PerimeterX,
    /// Kasada protection.
    Kasada,
    /// Imperva protection.
    Imperva,
    /// Akamai protection.
    Akamai,
    /// Amazon Web Services WAF.
    AwsWaf,
    /// Sucuri website firewall.
    Sucuri,
    /// Wordfence website firewall.
    Wordfence,
    /// DDoS-Guard challenge infrastructure.
    DdosGuard,
    /// Arkose Labs / FunCaptcha.
    ArkoseLabs,
    /// Vercel security checkpoint.
    VercelCheckpoint,
    /// A user-defined technology name.
    Custom(String),
    /// An unidentified anti-bot technology.
    Unknown,
}

impl CrawlError {
    /// Returns an HTTP status carried anywhere in the underlying error chain.
    pub fn http_status(&self) -> Option<http::StatusCode> {
        let source = match self {
            Self::Retry(error)
            | Self::Session(error)
            | Self::ForceRetry(error)
            | Self::NonRetryable(error)
            | Self::Critical(error) => error,
            Self::AntiBotDetected { source, .. } => source,
            Self::Blocked(failure) => return failure.status,
            Self::MissingRoute { .. } => return None,
        };
        source.chain().find_map(|error| {
            error
                .downcast_ref::<crate::http_client::HttpStatusError>()
                .map(|status| status.status)
        })
    }

    /// Returns a Retry-After duration carried anywhere in the underlying error chain.
    pub fn retry_after(&self) -> Option<Duration> {
        let source = match self {
            Self::Retry(error)
            | Self::Session(error)
            | Self::ForceRetry(error)
            | Self::NonRetryable(error)
            | Self::Critical(error) => error,
            Self::AntiBotDetected { source, .. } => source,
            Self::Blocked(failure) => return failure.retry_after,
            Self::MissingRoute { .. } => return None,
        };
        source.chain().find_map(|error| {
            error
                .downcast_ref::<crate::http_client::HttpStatusError>()
                .and_then(|status| status.retry_after)
        })
    }

    /// Creates a retryable error that counts against the retry limit.
    pub fn retry<E: Into<anyhow::Error>>(error: E) -> Self {
        Self::Retry(error.into())
    }

    /// Creates a retryable error that rotates the current session.
    pub fn session<E: Into<anyhow::Error>>(error: E) -> Self {
        Self::Session(error.into())
    }

    /// Creates a retryable error that ignores the retry limit.
    pub fn force_retry<E: Into<anyhow::Error>>(error: E) -> Self {
        Self::ForceRetry(error.into())
    }

    /// Creates a permanent, non-retryable request error.
    pub fn non_retryable<E: Into<anyhow::Error>>(error: E) -> Self {
        Self::NonRetryable(error.into())
    }

    /// Creates a critical error that aborts the crawler.
    pub fn critical<E: Into<anyhow::Error>>(error: E) -> Self {
        Self::Critical(error.into())
    }

    /// Creates a permanent error that is never retried and runs the failure handler.
    ///
    /// This is an alias for [`Self::non_retryable`].
    pub fn fatal<E: Into<anyhow::Error>>(error: E) -> Self {
        Self::non_retryable(error)
    }

    /// Creates an owned typed block-policy error.
    pub fn blocked(failure: BlockFailure) -> Self {
        Self::Blocked(Box::new(failure))
    }

    /// Returns whether the request should be attempted again.
    pub fn is_retryable(&self) -> bool {
        match self {
            Self::Retry(_)
            | Self::Session(_)
            | Self::ForceRetry(_)
            | Self::AntiBotDetected { .. } => true,
            Self::Blocked(failure) => {
                !failure.mitigation_exhausted()
                    && match failure.action {
                        BlockAction::Retry | BlockAction::RotateProxy => true,
                        BlockAction::RotateIdentity => failure.session_id.is_some(),
                        BlockAction::PromoteBrowser | BlockAction::Fail => false,
                    }
            }
            _ => false,
        }
    }

    /// Returns whether retrying should rotate the current session.
    pub fn rotates_session(&self) -> bool {
        matches!(self, Self::Session(_) | Self::AntiBotDetected { .. })
            || matches!(self, Self::Blocked(failure) if matches!(failure.action, BlockAction::RotateIdentity) && failure.session_id.is_some() && !failure.mitigation_exhausted())
    }

    /// Returns whether the error ignores the request retry limit.
    pub fn ignores_max_retries(&self) -> bool {
        matches!(self, Self::ForceRetry(_))
    }

    /// Returns whether the error should abort the entire crawler.
    pub fn is_critical(&self) -> bool {
        matches!(self, Self::Critical(_))
    }

    /// Returns whether retrying counts against the request retry limit.
    pub fn counts_against_retries(&self) -> bool {
        matches!(self, Self::Retry(_))
            || matches!(self, Self::Blocked(failure) if matches!(failure.action, BlockAction::Retry | BlockAction::RotateProxy) && !failure.mitigation_exhausted())
    }

    /// Returns typed block metadata when this error came from a block policy.
    pub fn block_failure(&self) -> Option<&BlockFailure> {
        match self {
            Self::Blocked(failure) => Some(failure.as_ref()),
            _ => None,
        }
    }

    /// Returns the detected anti-bot technology for legacy or typed block errors.
    pub fn anti_bot_technology(&self) -> Option<&AntiBotTech> {
        match self {
            Self::AntiBotDetected { tech, .. } => Some(tech),
            Self::Blocked(failure) => failure.detection.technology.as_ref(),
            _ => None,
        }
    }
}

impl From<std::io::Error> for CrawlError {
    fn from(error: std::io::Error) -> Self {
        Self::retry(error)
    }
}

impl From<serde_json::Error> for CrawlError {
    fn from(error: serde_json::Error) -> Self {
        Self::non_retryable(error)
    }
}

impl From<RequestBuildError> for CrawlError {
    fn from(error: RequestBuildError) -> Self {
        Self::non_retryable(error)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        antibot::{BlockKind, DetectionConfidence},
        proxy::ProxyInfo,
    };
    use http::StatusCode;
    use url::Url;

    #[test]
    fn constructors_produce_expected_variants() {
        assert!(matches!(
            CrawlError::retry(anyhow::anyhow!("x")),
            CrawlError::Retry(_)
        ));
        assert!(matches!(
            CrawlError::session(anyhow::anyhow!("x")),
            CrawlError::Session(_)
        ));
        assert!(matches!(
            CrawlError::force_retry(anyhow::anyhow!("x")),
            CrawlError::ForceRetry(_)
        ));
        assert!(matches!(
            CrawlError::non_retryable(anyhow::anyhow!("x")),
            CrawlError::NonRetryable(_)
        ));
        assert!(matches!(
            CrawlError::fatal(anyhow::anyhow!("x")),
            CrawlError::NonRetryable(_)
        ));
        assert!(matches!(
            CrawlError::critical(anyhow::anyhow!("x")),
            CrawlError::Critical(_)
        ));
    }

    #[test]
    fn extracts_http_status_from_error_chain() {
        let direct = CrawlError::retry(crate::http_client::HttpStatusError::new(
            StatusCode::TOO_MANY_REQUESTS,
        ));
        assert_eq!(direct.http_status(), Some(StatusCode::TOO_MANY_REQUESTS));

        let wrapped = anyhow::Error::new(crate::http_client::HttpStatusError::new(
            StatusCode::BAD_GATEWAY,
        ))
        .context("fetch failed");
        assert_eq!(
            CrawlError::retry(wrapped).http_status(),
            Some(StatusCode::BAD_GATEWAY)
        );
    }

    #[test]
    fn retry_after_extracted_through_chain() {
        let retry_after = Duration::from_secs(2);
        let direct = CrawlError::retry(
            crate::http_client::HttpStatusError::new(StatusCode::TOO_MANY_REQUESTS)
                .with_retry_after(retry_after),
        );
        assert_eq!(direct.retry_after(), Some(retry_after));

        let plain = CrawlError::retry(crate::http_client::HttpStatusError::new(
            StatusCode::TOO_MANY_REQUESTS,
        ));
        assert_eq!(plain.retry_after(), None);

        let wrapped = anyhow::Error::new(
            crate::http_client::HttpStatusError::new(StatusCode::TOO_MANY_REQUESTS)
                .with_retry_after(retry_after),
        )
        .context("fetch failed");
        assert_eq!(CrawlError::retry(wrapped).retry_after(), Some(retry_after));
    }

    #[test]
    fn retry_after_is_none_for_missing_route_and_anti_bot() {
        let missing_route = CrawlError::MissingRoute {
            label: None,
            method: Method::GET,
        };
        let anti_bot = CrawlError::AntiBotDetected {
            tech: AntiBotTech::Cloudflare,
            source: anyhow::anyhow!("challenge"),
        };

        assert_eq!(missing_route.retry_after(), None);
        assert_eq!(anti_bot.retry_after(), None);
    }

    #[test]
    fn helpers_cover_the_full_classification_matrix() {
        let cases = [
            (
                CrawlError::retry(anyhow::anyhow!("x")),
                [true, false, false, false, true],
            ),
            (
                CrawlError::session(anyhow::anyhow!("x")),
                [true, true, false, false, false],
            ),
            (
                CrawlError::force_retry(anyhow::anyhow!("x")),
                [true, false, true, false, false],
            ),
            (CrawlError::non_retryable(anyhow::anyhow!("x")), [false; 5]),
            (
                CrawlError::critical(anyhow::anyhow!("x")),
                [false, false, false, true, false],
            ),
            (
                CrawlError::MissingRoute {
                    label: Some("detail".into()),
                    method: Method::GET,
                },
                [false; 5],
            ),
            (
                CrawlError::AntiBotDetected {
                    tech: AntiBotTech::Cloudflare,
                    source: anyhow::anyhow!("x"),
                },
                [true, true, false, false, false],
            ),
        ];

        for (error, expected) in cases {
            assert_eq!(error.is_retryable(), expected[0]);
            assert_eq!(error.rotates_session(), expected[1]);
            assert_eq!(error.ignores_max_retries(), expected[2]);
            assert_eq!(error.is_critical(), expected[3]);
            assert_eq!(error.counts_against_retries(), expected[4]);
        }
    }

    #[test]
    fn typed_block_actions_have_explicit_retry_semantics() {
        let cases = [
            (BlockAction::Retry, [true, false, false, true]),
            (BlockAction::RotateProxy, [true, false, false, true]),
            (BlockAction::RotateIdentity, [true, true, false, false]),
            (BlockAction::PromoteBrowser, [false, false, false, false]),
            (BlockAction::Fail, [false, false, false, false]),
        ];

        for (action, expected) in cases {
            let mut failure = BlockFailure::new(
                BlockDetection::new(BlockKind::Challenge, Some(AntiBotTech::Cloudflare)),
                action,
                BlockExecution::Http,
            );
            if matches!(action, BlockAction::RotateIdentity) {
                failure = failure.with_session_id(SessionId::from("typed-session".to_owned()));
            }
            let error = CrawlError::blocked(failure);
            assert_eq!(error.is_retryable(), expected[0], "action: {action:?}");
            assert_eq!(error.rotates_session(), expected[1], "action: {action:?}");
            assert_eq!(
                error.ignores_max_retries(),
                expected[2],
                "action: {action:?}"
            );
            assert_eq!(
                error.counts_against_retries(),
                expected[3],
                "action: {action:?}"
            );
            assert!(!error.is_critical(), "action: {action:?}");
        }

        let identityless = CrawlError::blocked(BlockFailure::new(
            BlockDetection::new(BlockKind::Challenge, None),
            BlockAction::RotateIdentity,
            BlockExecution::Http,
        ));
        assert!(!identityless.is_retryable());
        assert!(!identityless.rotates_session());
    }

    #[test]
    fn exhausted_typed_mitigation_is_shared_and_terminal() {
        let failure = BlockFailure::new(
            BlockDetection::new(BlockKind::ProxyFailure, None),
            BlockAction::RotateProxy,
            BlockExecution::Http,
        );
        let clone = failure.clone();
        let error = CrawlError::blocked(failure);

        clone.mark_mitigation_exhausted();

        assert!(clone.mitigation_exhausted());
        assert!(
            error
                .block_failure()
                .expect("typed failure should remain available")
                .mitigation_exhausted()
        );
        assert!(!error.is_retryable());
        assert!(!error.counts_against_retries());
        assert!(!error.rotates_session());
    }

    #[test]
    fn typed_block_failure_preserves_attempt_metadata() {
        let session_id = SessionId::from("session-test".to_owned());
        let proxy = ProxyInfo::from_url(
            Url::parse("http://crawler:secret@proxy.example:8080")
                .expect("proxy URL should be valid"),
        )
        .with_tier(2)
        .with_session_id(session_id.clone());
        let failure = BlockFailure::new(
            BlockDetection::new(BlockKind::Captcha, Some(AntiBotTech::ArkoseLabs))
                .with_confidence(DetectionConfidence::Strong),
            BlockAction::PromoteBrowser,
            BlockExecution::Http,
        )
        .with_status(StatusCode::FORBIDDEN)
        .with_session_id(session_id.clone())
        .with_proxy_info(proxy.clone())
        .with_response_bytes(4_096);
        let error = CrawlError::blocked(failure);

        assert_eq!(error.http_status(), Some(StatusCode::FORBIDDEN));
        assert_eq!(error.retry_after(), None);
        assert_eq!(error.anti_bot_technology(), Some(&AntiBotTech::ArkoseLabs));

        let metadata = error
            .block_failure()
            .expect("typed block metadata should be available");
        assert_eq!(metadata.action, BlockAction::PromoteBrowser);
        assert_eq!(metadata.status, Some(StatusCode::FORBIDDEN));
        assert_eq!(metadata.session_id.as_ref(), Some(&session_id));
        assert_eq!(metadata.proxy_info.as_ref(), Some(&proxy));
        assert_eq!(metadata.response_bytes, Some(4_096));
        assert_eq!(metadata.execution, BlockExecution::Http);
        assert_eq!(metadata.detection.kind, BlockKind::Captcha);
        assert!(error.to_string().contains("mitigation: PromoteBrowser"));
    }

    #[test]
    fn standard_errors_have_default_classifications() {
        let io_error: CrawlError = std::io::Error::other("io").into();
        assert!(matches!(io_error, CrawlError::Retry(_)));

        let json_error: CrawlError = serde_json::from_str::<serde_json::Value>("{")
            .expect_err("invalid JSON")
            .into();
        assert!(matches!(json_error, CrawlError::NonRetryable(_)));

        let request_error: CrawlError = RequestBuildError::MissingUrl.into();
        assert!(matches!(request_error, CrawlError::NonRetryable(_)));
    }

    #[test]
    fn display_strings_include_classification_prefixes() {
        assert!(
            CrawlError::retry(anyhow::anyhow!("x"))
                .to_string()
                .contains("retryable:")
        );
        assert!(
            CrawlError::session(anyhow::anyhow!("x"))
                .to_string()
                .contains("session:")
        );
        assert!(
            CrawlError::force_retry(anyhow::anyhow!("x"))
                .to_string()
                .contains("force-retry:")
        );
        assert!(
            CrawlError::non_retryable(anyhow::anyhow!("x"))
                .to_string()
                .contains("non-retryable:")
        );
        assert!(
            CrawlError::critical(anyhow::anyhow!("x"))
                .to_string()
                .contains("critical:")
        );
        assert!(
            CrawlError::AntiBotDetected {
                tech: AntiBotTech::Cloudflare,
                source: anyhow::anyhow!("x"),
            }
            .to_string()
            .contains("anti-bot detected:")
        );
    }

    #[test]
    fn missing_route_display_contains_label_and_method() {
        let error = CrawlError::MissingRoute {
            label: Some("detail".into()),
            method: Method::POST,
        };
        let display = error.to_string();
        assert!(display.contains("detail"));
        assert!(display.contains("POST"));
    }
}
