//! Content-based anti-bot detection and typed block-mitigation policy.

use std::{fmt, sync::Arc, time::Duration};

use crate::{errors::AntiBotTech, proxy::ProxyInfo, request::Request, session::SessionId};
use http::{HeaderMap, StatusCode};
use url::Url;

/// Maximum evidence entries retained on one block classification.
pub const MAX_BLOCK_EVIDENCE: usize = 8;

/// The kind of blocking response observed by a detector.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum BlockKind {
    /// A JavaScript, cookie, or interstitial challenge.
    Challenge,
    /// A CAPTCHA or human-verification page.
    Captcha,
    /// An explicit access-denied response.
    AccessDenied,
    /// A rate-limit response.
    RateLimited,
    /// A proxy-specific rejection or failure.
    ProxyFailure,
    /// A user-defined block category.
    Custom(String),
}

/// Strength of the evidence supporting a block classification.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
#[non_exhaustive]
pub enum DetectionConfidence {
    /// Vendor presence without a conclusive blocking signal.
    Weak,
    /// Multiple compatible signals, such as a blocking status plus a vendor header.
    Medium,
    /// A challenge-specific body, URL, or response header.
    Strong,
}

/// One bounded piece of evidence retained for policy and diagnostics.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum BlockEvidence {
    /// HTTP response status.
    Status(u16),
    /// Response header name that contributed to classification.
    Header(String),
    /// Bounded static response-body marker.
    BodyMarker(String),
    /// Final response URL marker.
    FinalUrl(String),
    /// User-defined evidence description.
    Custom(String),
}

/// Typed output produced by anti-bot detectors and consumed by mitigation policy.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct BlockDetection {
    /// Broad block category.
    pub kind: BlockKind,
    /// Recognized protection technology, when one is known.
    pub technology: Option<AntiBotTech>,
    /// Strength of the matched signals.
    pub confidence: DetectionConfidence,
    /// Bounded evidence retained in detector order.
    pub evidence: Vec<BlockEvidence>,
}

impl BlockDetection {
    /// Creates a classification without evidence.
    pub fn new(kind: BlockKind, technology: Option<AntiBotTech>) -> Self {
        Self {
            kind,
            technology,
            confidence: DetectionConfidence::Strong,
            evidence: Vec::new(),
        }
    }

    /// Sets the confidence level.
    pub fn with_confidence(mut self, confidence: DetectionConfidence) -> Self {
        self.confidence = confidence;
        self
    }

    /// Appends evidence up to [`MAX_BLOCK_EVIDENCE`].
    pub fn with_evidence(mut self, evidence: BlockEvidence) -> Self {
        if self.evidence.len() < MAX_BLOCK_EVIDENCE {
            self.evidence.push(evidence);
        }
        self
    }
}

impl fmt::Display for BlockDetection {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match &self.technology {
            Some(technology) => write!(formatter, "{:?} ({technology:?})", self.kind),
            None => write!(formatter, "{:?}", self.kind),
        }
    }
}

/// Mitigation selected for a detected block.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum BlockAction {
    /// Retry without explicitly rotating the identity or proxy selection.
    Retry,
    /// Retry with the same identity and request a different proxy selection.
    ///
    /// Built-in static and tiered configurations honor the persistent rotation generation.
    /// Custom proxy resolvers receive that generation and decide how to apply it.
    RotateProxy,
    /// Retire or penalize the current identity and retry with another.
    RotateIdentity,
    /// Promote an HTTP attempt to an available browser execution path.
    PromoteBrowser,
    /// Stop retrying this request.
    Fail,
}

/// Execution path on which a block was observed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum BlockExecution {
    /// Buffered or streaming HTTP transport.
    Http,
    /// Browser navigation.
    Browser,
}

/// Borrowed response and attempt metadata supplied to a [`BlockPolicy`].
#[non_exhaustive]
pub struct BlockPolicyInput<'a> {
    /// Request whose response was classified.
    pub request: &'a Request,
    /// Detector output.
    pub detection: &'a BlockDetection,
    /// Response status when available.
    pub status: Option<StatusCode>,
    /// Session used by this attempt.
    pub session_id: Option<&'a SessionId>,
    /// Exact proxy selection used by this attempt.
    pub proxy_info: Option<&'a ProxyInfo>,
    /// Whether a configured proxy policy supplied an exact route for this attempt.
    ///
    /// This can be `true` while [`Self::proxy_info`] is `None` when a tier intentionally selects
    /// direct access. Policies can use it to distinguish that case from an unmanaged request.
    pub proxy_selection_available: bool,
    /// Buffered response size when known.
    pub response_bytes: Option<usize>,
    /// Server-requested delay before another attempt, when supplied.
    pub retry_after: Option<Duration>,
    /// Execution path that observed the block.
    pub execution: BlockExecution,
    /// Whether the current crawler can promote this attempt to a browser.
    pub browser_available: bool,
}

impl<'a> BlockPolicyInput<'a> {
    /// Creates policy input with response metadata left unset.
    pub fn new(
        request: &'a Request,
        detection: &'a BlockDetection,
        execution: BlockExecution,
    ) -> Self {
        Self {
            request,
            detection,
            status: None,
            session_id: None,
            proxy_info: None,
            proxy_selection_available: false,
            response_bytes: None,
            retry_after: None,
            execution,
            browser_available: false,
        }
    }

    /// Sets the observed response status.
    pub fn with_status(mut self, status: StatusCode) -> Self {
        self.status = Some(status);
        self
    }

    /// Sets the session used by the attempt.
    pub fn with_session_id(mut self, session_id: &'a SessionId) -> Self {
        self.session_id = Some(session_id);
        self
    }

    /// Sets the proxy used by the attempt.
    pub fn with_proxy_info(mut self, proxy_info: &'a ProxyInfo) -> Self {
        self.proxy_info = Some(proxy_info);
        self.proxy_selection_available = true;
        self
    }

    /// Reports whether a configured proxy policy supplied an exact route for this attempt.
    pub fn with_proxy_selection_available(mut self, available: bool) -> Self {
        self.proxy_selection_available = available;
        self
    }

    /// Sets the buffered response length.
    pub fn with_response_bytes(mut self, response_bytes: usize) -> Self {
        self.response_bytes = Some(response_bytes);
        self
    }

    /// Sets the server-requested delay before another attempt.
    pub fn with_retry_after(mut self, retry_after: Duration) -> Self {
        self.retry_after = Some(retry_after);
        self
    }

    /// Reports whether browser promotion is available for this attempt.
    pub fn with_browser_available(mut self, available: bool) -> Self {
        self.browser_available = available;
        self
    }
}

impl fmt::Debug for BlockPolicyInput<'_> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("BlockPolicyInput")
            .field("url", &self.request.url)
            .field("detection", &self.detection)
            .field("status", &self.status)
            .field("session_id", &self.session_id)
            .field("proxy_info", &self.proxy_info)
            .field("proxy_selection_available", &self.proxy_selection_available)
            .field("response_bytes", &self.response_bytes)
            .field("retry_after", &self.retry_after)
            .field("execution", &self.execution)
            .field("browser_available", &self.browser_available)
            .finish()
    }
}

/// Chooses exactly one mitigation for a classified block.
pub trait BlockPolicy: Send + Sync + fmt::Debug + 'static {
    /// Returns the action to enact for this attempt.
    fn decide(&self, input: &BlockPolicyInput<'_>) -> BlockAction;
}

/// Conservative built-in policy preserving v0.1 identity rotation semantics.
///
/// Rate limits retry the current identity, proxy failures rotate the proxy, and other blocks
/// rotate an available identity. A block without an identity fails instead of spending retries on
/// an action that cannot change the request. Browser promotion is never selected implicitly;
/// install a custom policy when a smart crawler should promote.
#[derive(Debug, Clone, Copy, Default)]
pub struct DefaultBlockPolicy;

impl BlockPolicy for DefaultBlockPolicy {
    fn decide(&self, input: &BlockPolicyInput<'_>) -> BlockAction {
        match input.detection.kind {
            BlockKind::RateLimited => BlockAction::Retry,
            BlockKind::ProxyFailure => BlockAction::RotateProxy,
            _ if input.session_id.is_some() => BlockAction::RotateIdentity,
            _ => BlockAction::Fail,
        }
    }
}

/// A deterministic policy returning one configured action for every detection.
#[derive(Debug, Clone, Copy)]
pub struct FixedBlockPolicy {
    action: BlockAction,
}

impl FixedBlockPolicy {
    /// Creates a fixed-action policy.
    pub fn new(action: BlockAction) -> Self {
        Self { action }
    }
}

impl BlockPolicy for FixedBlockPolicy {
    fn decide(&self, _input: &BlockPolicyInput<'_>) -> BlockAction {
        self.action
    }
}

/// Response signals inspected for evidence of an anti-bot challenge.
#[non_exhaustive]
pub struct AntiBotSignals<'a> {
    /// The response status code.
    pub status: StatusCode,
    /// The response headers.
    pub headers: &'a HeaderMap,
    /// The response body bytes.
    pub body: &'a [u8],
    /// The final response URL after redirects.
    pub final_url: &'a Url,
}

impl<'a> AntiBotSignals<'a> {
    /// Creates a collection of response signals for detection.
    pub fn new(
        status: StatusCode,
        headers: &'a HeaderMap,
        body: &'a [u8],
        final_url: &'a Url,
    ) -> Self {
        Self {
            status,
            headers,
            body,
            final_url,
        }
    }
}

/// Detects anti-bot or web application firewall responses from response signals.
pub trait AntiBotDetector: Send + Sync + std::fmt::Debug + 'static {
    /// Returns the detected technology, or `None` when evidence is insufficient.
    fn detect(&self, signals: &AntiBotSignals<'_>) -> Option<AntiBotTech>;

    /// Returns a typed block classification.
    ///
    /// Existing custom detectors only implementing [`Self::detect`] remain source-compatible and
    /// are adapted to a strong challenge classification.
    fn classify(&self, signals: &AntiBotSignals<'_>) -> Option<BlockDetection> {
        self.detect(signals).map(|technology| {
            BlockDetection::new(BlockKind::Challenge, Some(technology))
                .with_evidence(BlockEvidence::Status(signals.status.as_u16()))
        })
    }
}

/// Ordered composition of built-in and custom anti-bot detectors.
#[derive(Debug, Clone, Default)]
#[must_use = "a detector chain does nothing unless installed on a crawler"]
pub struct CompositeAntiBotDetector {
    detectors: Vec<Arc<dyn AntiBotDetector>>,
}

impl CompositeAntiBotDetector {
    /// Creates an empty detector chain.
    pub fn new() -> Self {
        Self::default()
    }

    /// Appends a detector. Equal-confidence ties retain registration order.
    pub fn with_detector(mut self, detector: Arc<dyn AntiBotDetector>) -> Self {
        self.detectors.push(detector);
        self
    }

    /// Returns the number of installed detectors.
    pub fn len(&self) -> usize {
        self.detectors.len()
    }

    /// Returns whether no detectors are installed.
    pub fn is_empty(&self) -> bool {
        self.detectors.is_empty()
    }
}

impl AntiBotDetector for CompositeAntiBotDetector {
    fn detect(&self, signals: &AntiBotSignals<'_>) -> Option<AntiBotTech> {
        self.classify(signals).and_then(|result| result.technology)
    }

    fn classify(&self, signals: &AntiBotSignals<'_>) -> Option<BlockDetection> {
        self.detectors
            .iter()
            .filter_map(|detector| detector.classify(signals))
            .enumerate()
            .max_by(|(left_index, left), (right_index, right)| {
                left.confidence
                    .cmp(&right.confidence)
                    .then_with(|| right_index.cmp(left_index))
            })
            .map(|(_, detection)| detection)
    }
}

/// A conservative detector using bounded, vendor-specific static markers.
#[derive(Debug, Clone)]
#[must_use = "detector configuration does nothing unless the detector is installed"]
pub struct DefaultAntiBotDetector {
    inspection_limit: usize,
    custom_markers: Vec<(String, AntiBotTech)>,
    custom_url_markers: Vec<(String, AntiBotTech)>,
    custom_headers: Vec<(String, String, AntiBotTech)>,
}

impl DefaultAntiBotDetector {
    /// The maximum number of response-body bytes inspected by default.
    pub const DEFAULT_INSPECTION_LIMIT: usize = 64 * 1024;

    /// Creates a detector with the default body inspection limit.
    pub fn new() -> Self {
        Self {
            inspection_limit: Self::DEFAULT_INSPECTION_LIMIT,
            custom_markers: Vec::new(),
            custom_url_markers: Vec::new(),
            custom_headers: Vec::new(),
        }
    }

    /// Sets the maximum number of response-body bytes to inspect.
    pub fn with_inspection_limit(mut self, inspection_limit: usize) -> Self {
        self.inspection_limit = inspection_limit;
        self
    }

    /// Adds a case-insensitive body marker with a custom technology label.
    pub fn with_custom_marker(
        mut self,
        marker: impl Into<String>,
        label: impl Into<String>,
    ) -> Self {
        let marker = marker.into();
        assert!(!marker.trim().is_empty(), "custom marker must not be empty");
        self.custom_markers
            .push((marker.to_lowercase(), AntiBotTech::Custom(label.into())));
        self
    }

    /// Adds a case-insensitive final-URL marker with a custom technology label.
    pub fn with_custom_url_marker(
        mut self,
        marker: impl Into<String>,
        label: impl Into<String>,
    ) -> Self {
        let marker = marker.into();
        assert!(
            !marker.trim().is_empty(),
            "custom URL marker must not be empty"
        );
        self.custom_url_markers
            .push((marker.to_lowercase(), AntiBotTech::Custom(label.into())));
        self
    }

    /// Adds an exact case-insensitive response-header rule with a custom label.
    pub fn with_custom_header(
        mut self,
        name: impl Into<String>,
        value_marker: impl Into<String>,
        label: impl Into<String>,
    ) -> Self {
        let name = name.into();
        let value_marker = value_marker.into();
        assert!(
            !name.trim().is_empty(),
            "custom header name must not be empty"
        );
        assert!(
            !value_marker.trim().is_empty(),
            "custom header marker must not be empty"
        );
        self.custom_headers.push((
            name.to_ascii_lowercase(),
            value_marker.to_ascii_lowercase(),
            AntiBotTech::Custom(label.into()),
        ));
        self
    }
}

impl Default for DefaultAntiBotDetector {
    fn default() -> Self {
        Self::new()
    }
}

impl AntiBotDetector for DefaultAntiBotDetector {
    fn detect(&self, signals: &AntiBotSignals<'_>) -> Option<AntiBotTech> {
        self.classify(signals)
            .and_then(|detection| detection.technology)
    }

    fn classify(&self, signals: &AntiBotSignals<'_>) -> Option<BlockDetection> {
        let inspected_len = signals.body.len().min(self.inspection_limit);
        let body = String::from_utf8_lossy(&signals.body[..inspected_len]).to_ascii_lowercase();
        let final_url = signals.final_url.as_str().to_ascii_lowercase();
        let status = signals.status.as_u16();
        let blocking_status = matches!(status, 401 | 403 | 407 | 409 | 423 | 429 | 503);
        let challenge_language = contains_any(
            &body,
            &[
                "access denied",
                "request blocked",
                "request was blocked",
                "request unsuccessful",
                "verify you are human",
                "checking your browser",
                "please enable js",
                "enable javascript to continue",
            ],
        );

        let mut cf_ray = false;
        let mut cf_mitigated = false;
        let mut cloudflare_server = false;
        let mut cloudflare_cookie = false;
        let mut datadome_header = false;
        let mut datadome_cookie = false;
        let mut perimeterx_cookie = false;
        let mut kasada_header = false;
        let mut imperva_header = false;
        let mut imperva_cookie = false;
        let mut akamai_header = false;
        let mut akamai_cookie = false;
        let mut aws_waf_header = false;
        let mut sucuri_id_header = false;
        let mut sucuri_block_header = false;

        for (name, value) in signals.headers.iter() {
            let name = name.as_str().to_ascii_lowercase();
            cf_ray |= name == "cf-ray";
            cf_mitigated |= name == "cf-mitigated";
            if name == "x-datadome" || name == "x-dd-b" {
                datadome_header = true;
            }
            if name == "x-kpsdk-ct" || name == "x-kpsdk-cd" {
                kasada_header = true;
            }
            if name == "x-iinfo" {
                imperva_header = true;
            }
            if name.starts_with("x-akamai") {
                akamai_header = true;
            }
            if name == "x-amzn-waf-action" || name == "x-aws-waf-action" {
                aws_waf_header = true;
            }
            sucuri_id_header |= name == "x-sucuri-id";
            sucuri_block_header |= name == "x-sucuri-block";

            let Ok(value) = value.to_str() else {
                continue;
            };
            let value = value.to_ascii_lowercase();

            if name == "server" && value.contains("cloudflare") {
                cloudflare_server = true;
            }
            if name == "set-cookie" {
                cloudflare_cookie |= value.contains("__cf_bm") || value.contains("cf_clearance");
                datadome_cookie |= value.contains("datadome");
                perimeterx_cookie |= value.contains("_px") || value.contains("_pxhd");
                imperva_cookie |= value.contains("visid_incap") || value.contains("incap_ses");
                akamai_cookie |= value.contains("_abck") || value.contains("ak_bmsc");
            }

            for (custom_name, marker, technology) in &self.custom_headers {
                if name == *custom_name && value.contains(marker) {
                    return Some(
                        BlockDetection::new(
                            BlockKind::Custom("header-rule".into()),
                            Some(technology.clone()),
                        )
                        .with_evidence(BlockEvidence::Header(name.clone())),
                    );
                }
            }
        }

        for (marker, technology) in &self.custom_url_markers {
            if final_url.contains(marker) {
                return Some(
                    BlockDetection::new(
                        BlockKind::Custom("url-rule".into()),
                        Some(technology.clone()),
                    )
                    .with_evidence(BlockEvidence::FinalUrl(marker.clone())),
                );
            }
        }

        for (marker, technology) in &self.custom_markers {
            if body.contains(marker) {
                return Some(
                    BlockDetection::new(
                        BlockKind::Custom("body-rule".into()),
                        Some(technology.clone()),
                    )
                    .with_evidence(BlockEvidence::BodyMarker(marker.clone())),
                );
            }
        }

        if signals.status == StatusCode::PROXY_AUTHENTICATION_REQUIRED {
            return Some(
                BlockDetection::new(BlockKind::ProxyFailure, Some(AntiBotTech::Unknown))
                    .with_confidence(DetectionConfidence::Strong)
                    .with_evidence(BlockEvidence::Status(status)),
            );
        }

        // A 429 is a rate limit even when ordinary CDN/WAF presence headers identify the vendor.
        // Classifying it before vendor access-denied rules keeps the default mitigation stable.
        if signals.status == StatusCode::TOO_MANY_REQUESTS {
            let technology = if cf_ray
                || cf_mitigated
                || cloudflare_server
                || cloudflare_cookie
                || contains_any(
                    &body,
                    &["just a moment", "cf-chl", "challenges.cloudflare.com"],
                ) {
                AntiBotTech::Cloudflare
            } else if datadome_header
                || datadome_cookie
                || contains_any(&body, &["datadome", "geo.captcha-delivery.com"])
            {
                AntiBotTech::DataDome
            } else if perimeterx_cookie || contains_any(&body, &["px-captcha", "perimeterx"]) {
                AntiBotTech::PerimeterX
            } else if kasada_header || contains_any(&body, &["kpsdk", "kasada"]) {
                AntiBotTech::Kasada
            } else if imperva_header
                || imperva_cookie
                || contains_any(&body, &["incapsula", "_incap_"])
            {
                AntiBotTech::Imperva
            } else if akamai_header
                || akamai_cookie
                || contains_any(&body, &["akamai bot manager", "akamaighost"])
            {
                AntiBotTech::Akamai
            } else if aws_waf_header || contains_any(&body, &["aws waf", "awswaf"]) {
                AntiBotTech::AwsWaf
            } else if sucuri_id_header
                || sucuri_block_header
                || contains_any(&body, &["sucuri website firewall", "cloudproxy@sucuri.net"])
            {
                AntiBotTech::Sucuri
            } else if contains_any(&body, &["wordfence", "generated by wordfence"]) {
                AntiBotTech::Wordfence
            } else if contains_any(&body, &["ddos-guard", "ddos protection by ddos-guard"]) {
                AntiBotTech::DdosGuard
            } else if contains_any(&body, &["arkose labs", "funcaptcha", "arkoselabs"]) {
                AntiBotTech::ArkoseLabs
            } else {
                AntiBotTech::Unknown
            };
            return Some(
                BlockDetection::new(BlockKind::RateLimited, Some(technology))
                    .with_confidence(DetectionConfidence::Strong)
                    .with_evidence(BlockEvidence::Status(status)),
            );
        }

        let cloudflare_specific_body = contains_any(
            &body,
            &[
                "cf-chl",
                "challenges.cloudflare.com",
                "cf-browser-verification",
            ],
        );
        let cloudflare_challenge_marker = if cloudflare_specific_body {
            first_marker(
                &body,
                &[
                    "just a moment",
                    "cf-chl",
                    "challenges.cloudflare.com",
                    "checking your browser",
                    "cf-browser-verification",
                ],
            )
        } else if blocking_status
            || cf_ray
            || cf_mitigated
            || cloudflare_server
            || cloudflare_cookie
        {
            first_marker(&body, &["just a moment", "checking your browser"])
        } else {
            None
        };
        if let Some(marker) = cloudflare_challenge_marker {
            return Some(vendor_detection(
                signals,
                BlockKind::Challenge,
                AntiBotTech::Cloudflare,
                DetectionConfidence::Strong,
                BlockEvidence::BodyMarker(marker.into()),
            ));
        }
        if cf_mitigated {
            return Some(vendor_detection(
                signals,
                BlockKind::Challenge,
                AntiBotTech::Cloudflare,
                DetectionConfidence::Strong,
                BlockEvidence::Header("cf-mitigated".into()),
            ));
        }
        if blocking_status && (cf_ray || cloudflare_server || cloudflare_cookie) {
            let header = if cf_ray {
                "cf-ray"
            } else if cloudflare_server {
                "server"
            } else {
                "set-cookie"
            };
            return Some(vendor_detection(
                signals,
                BlockKind::AccessDenied,
                AntiBotTech::Cloudflare,
                DetectionConfidence::Medium,
                BlockEvidence::Header(header.into()),
            ));
        }

        let datadome_marker = first_marker(&body, &["geo.captcha-delivery.com"]).or_else(|| {
            ((blocking_status || challenge_language) && body.contains("datadome"))
                .then_some("datadome")
        });
        if let Some(marker) = datadome_marker {
            let kind = if marker.contains("captcha") {
                BlockKind::Captcha
            } else {
                BlockKind::Challenge
            };
            return Some(vendor_detection(
                signals,
                kind,
                AntiBotTech::DataDome,
                DetectionConfidence::Strong,
                BlockEvidence::BodyMarker(marker.into()),
            ));
        }
        if blocking_status && (datadome_header || datadome_cookie) {
            return Some(vendor_detection(
                signals,
                BlockKind::AccessDenied,
                AntiBotTech::DataDome,
                DetectionConfidence::Medium,
                BlockEvidence::Header(if datadome_header {
                    "x-datadome".into()
                } else {
                    "set-cookie".into()
                }),
            ));
        }

        let perimeterx_marker = first_marker(&body, &["px-captcha", "/_px"]).or_else(|| {
            ((blocking_status || challenge_language) && body.contains("perimeterx"))
                .then_some("perimeterx")
        });
        if let Some(marker) = perimeterx_marker {
            return Some(vendor_detection(
                signals,
                if marker.contains("captcha") {
                    BlockKind::Captcha
                } else {
                    BlockKind::Challenge
                },
                AntiBotTech::PerimeterX,
                DetectionConfidence::Strong,
                BlockEvidence::BodyMarker(marker.into()),
            ));
        }
        if blocking_status && perimeterx_cookie {
            return Some(vendor_detection(
                signals,
                BlockKind::AccessDenied,
                AntiBotTech::PerimeterX,
                DetectionConfidence::Medium,
                BlockEvidence::Header("set-cookie".into()),
            ));
        }

        let kasada_marker = first_marker(&body, &["kpsdk"]).or_else(|| {
            ((blocking_status || challenge_language) && body.contains("kasada")).then_some("kasada")
        });
        if let Some(marker) = kasada_marker {
            return Some(vendor_detection(
                signals,
                BlockKind::Challenge,
                AntiBotTech::Kasada,
                DetectionConfidence::Strong,
                BlockEvidence::BodyMarker(marker.into()),
            ));
        }
        if blocking_status && kasada_header {
            return Some(vendor_detection(
                signals,
                BlockKind::AccessDenied,
                AntiBotTech::Kasada,
                DetectionConfidence::Medium,
                BlockEvidence::Header("x-kpsdk-ct".into()),
            ));
        }

        let imperva_challenge_marker = first_marker(&body, &["_incap_"]).or_else(|| {
            ((blocking_status
                || challenge_language
                || imperva_header
                || imperva_cookie
                || body.contains("incident id"))
                && body.contains("incapsula"))
            .then_some("incapsula")
        });
        if let Some(marker) = imperva_challenge_marker {
            return Some(vendor_detection(
                signals,
                BlockKind::Challenge,
                AntiBotTech::Imperva,
                DetectionConfidence::Strong,
                BlockEvidence::BodyMarker(marker.into()),
            ));
        }
        if blocking_status && (imperva_header || imperva_cookie) {
            return Some(vendor_detection(
                signals,
                BlockKind::AccessDenied,
                AntiBotTech::Imperva,
                DetectionConfidence::Medium,
                BlockEvidence::Header(if imperva_header {
                    "x-iinfo".into()
                } else {
                    "set-cookie".into()
                }),
            ));
        }

        let akamai_marker = first_marker(&body, &["akamaighost"]).or_else(|| {
            ((blocking_status || challenge_language) && body.contains("akamai bot manager"))
                .then_some("akamai bot manager")
        });
        if let Some(marker) = akamai_marker {
            return Some(vendor_detection(
                signals,
                BlockKind::Challenge,
                AntiBotTech::Akamai,
                DetectionConfidence::Strong,
                BlockEvidence::BodyMarker(marker.into()),
            ));
        }
        if blocking_status && (akamai_cookie || akamai_header) {
            return Some(vendor_detection(
                signals,
                BlockKind::AccessDenied,
                AntiBotTech::Akamai,
                DetectionConfidence::Medium,
                BlockEvidence::Header(if akamai_header {
                    "x-akamai-*".into()
                } else {
                    "set-cookie".into()
                }),
            ));
        }

        let aws_waf_body = first_marker(&body, &["aws-waf-token"]).or_else(|| {
            ((blocking_status || challenge_language) && contains_any(&body, &["aws waf", "awswaf"]))
                .then_some("aws waf")
        });
        if aws_waf_header || aws_waf_body.is_some() {
            return Some(vendor_detection(
                signals,
                BlockKind::Challenge,
                AntiBotTech::AwsWaf,
                DetectionConfidence::Strong,
                if aws_waf_header {
                    BlockEvidence::Header("x-amzn-waf-action".into())
                } else {
                    BlockEvidence::BodyMarker("aws waf".into())
                },
            ));
        }
        let sucuri_body = (blocking_status || challenge_language)
            .then(|| first_marker(&body, &["sucuri website firewall", "cloudproxy@sucuri.net"]))
            .flatten();
        if sucuri_block_header || sucuri_body.is_some() || (blocking_status && sucuri_id_header) {
            let (confidence, evidence) = if sucuri_block_header {
                (
                    DetectionConfidence::Strong,
                    BlockEvidence::Header("x-sucuri-block".into()),
                )
            } else if let Some(marker) = sucuri_body {
                (
                    DetectionConfidence::Strong,
                    BlockEvidence::BodyMarker(marker.into()),
                )
            } else {
                (
                    DetectionConfidence::Medium,
                    BlockEvidence::Header("x-sucuri-id".into()),
                )
            };
            return Some(vendor_detection(
                signals,
                BlockKind::AccessDenied,
                AntiBotTech::Sucuri,
                confidence,
                evidence,
            ));
        }
        let wordfence_marker = ((blocking_status || challenge_language)
            && contains_any(&body, &["wordfence", "generated by wordfence"]))
        .then_some("wordfence");
        if let Some(marker) = wordfence_marker {
            return Some(vendor_detection(
                signals,
                BlockKind::AccessDenied,
                AntiBotTech::Wordfence,
                DetectionConfidence::Strong,
                BlockEvidence::BodyMarker(marker.into()),
            ));
        }
        let ddos_guard_marker = ((blocking_status || challenge_language)
            && contains_any(&body, &["ddos-guard", "ddos protection by ddos-guard"]))
        .then_some("ddos-guard");
        if let Some(marker) = ddos_guard_marker {
            return Some(vendor_detection(
                signals,
                BlockKind::Challenge,
                AntiBotTech::DdosGuard,
                DetectionConfidence::Strong,
                BlockEvidence::BodyMarker(marker.into()),
            ));
        }
        let arkose_marker = first_marker(&body, &["funcaptcha"]).or_else(|| {
            ((blocking_status || challenge_language)
                && contains_any(&body, &["arkose labs", "arkoselabs"]))
            .then_some("arkose labs")
        });
        if let Some(marker) = arkose_marker {
            return Some(vendor_detection(
                signals,
                BlockKind::Captcha,
                AntiBotTech::ArkoseLabs,
                DetectionConfidence::Strong,
                BlockEvidence::BodyMarker(marker.into()),
            ));
        }
        let vercel_checkpoint_url =
            signals.final_url.host_str().is_some_and(|host| {
                host.eq_ignore_ascii_case("vercel.com")
                    || host
                        .to_ascii_lowercase()
                        .strip_suffix(".vercel.com")
                        .is_some_and(|prefix| !prefix.is_empty())
            }) && signals.final_url.path().starts_with("/security-checkpoint");
        let vercel_checkpoint_body =
            (blocking_status || challenge_language) && body.contains("vercel security checkpoint");
        if vercel_checkpoint_url || vercel_checkpoint_body {
            return Some(vendor_detection(
                signals,
                BlockKind::Challenge,
                AntiBotTech::VercelCheckpoint,
                DetectionConfidence::Strong,
                if vercel_checkpoint_url {
                    BlockEvidence::FinalUrl("vercel.com/security-checkpoint".into())
                } else {
                    BlockEvidence::BodyMarker("vercel security checkpoint".into())
                },
            ));
        }

        if body.contains("captcha")
            && contains_any(
                &body,
                &["access denied", "verify you are human", "are you a human"],
            )
        {
            return Some(vendor_detection(
                signals,
                BlockKind::Captcha,
                AntiBotTech::Unknown,
                DetectionConfidence::Strong,
                BlockEvidence::BodyMarker("captcha".into()),
            ));
        }
        if blocking_status
            && contains_any(
                &body,
                &["access denied", "request rejected", "permission denied"],
            )
        {
            return Some(vendor_detection(
                signals,
                BlockKind::AccessDenied,
                AntiBotTech::Unknown,
                DetectionConfidence::Medium,
                BlockEvidence::BodyMarker("access denied".into()),
            ));
        }
        None
    }
}

fn contains_any(haystack: &str, needles: &[&str]) -> bool {
    needles.iter().any(|needle| haystack.contains(needle))
}

fn first_marker<'a>(haystack: &str, needles: &'a [&str]) -> Option<&'a str> {
    needles
        .iter()
        .copied()
        .find(|needle| haystack.contains(needle))
}

fn vendor_detection(
    signals: &AntiBotSignals<'_>,
    kind: BlockKind,
    technology: AntiBotTech,
    confidence: DetectionConfidence,
    evidence: BlockEvidence,
) -> BlockDetection {
    BlockDetection::new(kind, Some(technology))
        .with_confidence(confidence)
        .with_evidence(BlockEvidence::Status(signals.status.as_u16()))
        .with_evidence(evidence)
}

#[cfg(test)]
mod tests {
    use super::*;
    use http::{HeaderValue, header::SERVER};

    fn request() -> Request {
        Request::get("https://example.test/resource")
            .build()
            .expect("test request should be valid")
    }

    fn policy_input<'a>(
        request: &'a Request,
        detection: &'a BlockDetection,
    ) -> BlockPolicyInput<'a> {
        BlockPolicyInput {
            request,
            detection,
            status: Some(StatusCode::FORBIDDEN),
            session_id: None,
            proxy_info: None,
            proxy_selection_available: false,
            response_bytes: Some(128),
            retry_after: None,
            execution: BlockExecution::Http,
            browser_available: true,
        }
    }

    #[test]
    fn policy_input_distinguishes_managed_direct_from_an_unmanaged_request() {
        let request = request();
        let detection = BlockDetection::new(BlockKind::ProxyFailure, None);
        let unmanaged = BlockPolicyInput::new(&request, &detection, BlockExecution::Http);
        assert!(!unmanaged.proxy_selection_available);
        assert!(unmanaged.proxy_info.is_none());

        let managed_direct = BlockPolicyInput::new(&request, &detection, BlockExecution::Http)
            .with_proxy_selection_available(true);
        assert!(managed_direct.proxy_selection_available);
        assert!(managed_direct.proxy_info.is_none());

        let proxy = ProxyInfo::from_url(Url::parse("http://proxy.example:8080").unwrap());
        let proxied = BlockPolicyInput::new(&request, &detection, BlockExecution::Http)
            .with_proxy_info(&proxy);
        assert!(proxied.proxy_selection_available);
        assert_eq!(proxied.proxy_info, Some(&proxy));
    }

    fn classify(
        detector: &dyn AntiBotDetector,
        status: StatusCode,
        headers: &HeaderMap,
        body: &[u8],
        final_url: &str,
    ) -> Option<BlockDetection> {
        let final_url = Url::parse(final_url).expect("test URL should be valid");
        detector.classify(&AntiBotSignals::new(status, headers, body, &final_url))
    }

    #[test]
    fn default_and_fixed_policy_cover_the_action_matrix() {
        let request = request();
        let default = DefaultBlockPolicy;
        let cases = [
            (BlockKind::RateLimited, BlockAction::Retry),
            (BlockKind::Challenge, BlockAction::Fail),
            (BlockKind::Captcha, BlockAction::Fail),
            (BlockKind::AccessDenied, BlockAction::Fail),
            (BlockKind::ProxyFailure, BlockAction::RotateProxy),
            (BlockKind::Custom("test-block".into()), BlockAction::Fail),
        ];

        for (kind, expected) in cases {
            let detection = BlockDetection::new(kind, None);
            assert_eq!(
                default.decide(&policy_input(&request, &detection)),
                expected
            );
        }

        let identity = SessionId::from("policy-session".to_owned());
        for kind in [
            BlockKind::Challenge,
            BlockKind::Captcha,
            BlockKind::AccessDenied,
        ] {
            let detection = BlockDetection::new(kind, None);
            let input = BlockPolicyInput::new(&request, &detection, BlockExecution::Http)
                .with_session_id(&identity);
            assert_eq!(default.decide(&input), BlockAction::RotateIdentity);
        }

        for action in [
            BlockAction::Retry,
            BlockAction::RotateProxy,
            BlockAction::RotateIdentity,
            BlockAction::PromoteBrowser,
            BlockAction::Fail,
        ] {
            let detection = BlockDetection::new(BlockKind::Challenge, None);
            assert_eq!(
                FixedBlockPolicy::new(action).decide(&policy_input(&request, &detection)),
                action
            );
        }
    }

    #[derive(Debug)]
    struct ClassifiedDetector(BlockDetection);

    impl AntiBotDetector for ClassifiedDetector {
        fn detect(&self, _signals: &AntiBotSignals<'_>) -> Option<AntiBotTech> {
            self.0.technology.clone()
        }

        fn classify(&self, _signals: &AntiBotSignals<'_>) -> Option<BlockDetection> {
            Some(self.0.clone())
        }
    }

    fn classified_detector(
        label: &str,
        confidence: DetectionConfidence,
    ) -> Arc<dyn AntiBotDetector> {
        Arc::new(ClassifiedDetector(
            BlockDetection::new(
                BlockKind::Custom(label.into()),
                Some(AntiBotTech::Custom(label.into())),
            )
            .with_confidence(confidence),
        ))
    }

    #[test]
    fn composite_chooses_highest_confidence_then_registration_order() {
        let headers = HeaderMap::new();
        let first_tie = CompositeAntiBotDetector::new()
            .with_detector(classified_detector("first", DetectionConfidence::Medium))
            .with_detector(classified_detector("second", DetectionConfidence::Medium));
        let tied = classify(
            &first_tie,
            StatusCode::FORBIDDEN,
            &headers,
            b"",
            "https://example.test/final",
        )
        .expect("one detector should classify the response");
        assert_eq!(tied.technology, Some(AntiBotTech::Custom("first".into())));

        let strongest = CompositeAntiBotDetector::new()
            .with_detector(classified_detector("weak", DetectionConfidence::Weak))
            .with_detector(classified_detector("strong", DetectionConfidence::Strong))
            .with_detector(classified_detector("medium", DetectionConfidence::Medium));
        let selected = classify(
            &strongest,
            StatusCode::FORBIDDEN,
            &headers,
            b"",
            "https://example.test/final",
        )
        .expect("one detector should classify the response");
        assert_eq!(
            selected.technology,
            Some(AntiBotTech::Custom("strong".into()))
        );
        assert_eq!(selected.confidence, DetectionConfidence::Strong);
    }

    #[derive(Debug)]
    struct LegacyDetector;

    impl AntiBotDetector for LegacyDetector {
        fn detect(&self, _signals: &AntiBotSignals<'_>) -> Option<AntiBotTech> {
            Some(AntiBotTech::Custom("legacy".into()))
        }
    }

    #[test]
    fn detect_only_custom_implementations_receive_typed_classification() {
        let detection = classify(
            &LegacyDetector,
            StatusCode::SERVICE_UNAVAILABLE,
            &HeaderMap::new(),
            b"opaque response",
            "https://example.test/final",
        )
        .expect("legacy detector result should be adapted");

        assert_eq!(detection.kind, BlockKind::Challenge);
        assert_eq!(detection.confidence, DetectionConfidence::Strong);
        assert_eq!(
            detection.technology,
            Some(AntiBotTech::Custom("legacy".into()))
        );
        assert_eq!(
            detection.evidence,
            vec![BlockEvidence::Status(
                StatusCode::SERVICE_UNAVAILABLE.as_u16()
            )]
        );
    }

    #[test]
    fn challenge_marker_produces_strong_vendor_evidence() {
        let detection = classify(
            &DefaultAntiBotDetector::new(),
            StatusCode::SERVICE_UNAVAILABLE,
            &HeaderMap::new(),
            b"Just a moment while we check cf-chl",
            "https://example.test/final",
        )
        .expect("Cloudflare challenge should be classified");

        assert_eq!(detection.kind, BlockKind::Challenge);
        assert_eq!(detection.technology, Some(AntiBotTech::Cloudflare));
        assert_eq!(detection.confidence, DetectionConfidence::Strong);
        assert_eq!(
            detection.evidence,
            vec![
                BlockEvidence::Status(StatusCode::SERVICE_UNAVAILABLE.as_u16()),
                BlockEvidence::BodyMarker("just a moment".into()),
            ]
        );
    }

    #[test]
    fn benign_cdn_headers_do_not_imply_a_block() {
        let mut headers = HeaderMap::new();
        headers.insert("cf-ray", HeaderValue::from_static("fixture-ray"));
        headers.insert(SERVER, HeaderValue::from_static("cloudflare"));
        headers.insert(
            "x-akamai-request-id",
            HeaderValue::from_static("fixture-request"),
        );
        headers.insert("x-sucuri-id", HeaderValue::from_static("fixture-pop"));

        assert_eq!(
            classify(
                &DefaultAntiBotDetector::new(),
                StatusCode::OK,
                &headers,
                b"ordinary cached response",
                "https://example.test/final",
            ),
            None
        );
    }

    #[test]
    fn generic_success_page_phrases_do_not_imply_a_block() {
        assert_eq!(
            classify(
                &DefaultAntiBotDetector::new(),
                StatusCode::OK,
                &HeaderMap::new(),
                b"Just a moment while the report loads. Incident ID is a business field.",
                "https://example.test/report",
            ),
            None
        );
    }

    #[test]
    fn benign_successful_vendor_prose_does_not_imply_a_block() {
        let detector = DefaultAntiBotDetector::new();
        for body in [
            "A market report compares DataDome, PerimeterX, Kasada, and Incapsula.",
            "Akamai Bot Manager and AWS WAF are products discussed in this article.",
            "Sucuri Website Firewall, Wordfence, and DDoS-Guard appear in our glossary.",
            "Arkose Labs and Vercel security checkpoint architecture are today's topics.",
        ] {
            assert_eq!(
                classify(
                    &detector,
                    StatusCode::OK,
                    &HeaderMap::new(),
                    body.as_bytes(),
                    "https://example.test/article",
                ),
                None,
                "ordinary vendor prose should not classify: {body}"
            );
        }
    }

    #[test]
    fn vercel_checkpoint_requires_the_vercel_host_and_path() {
        let detector = DefaultAntiBotDetector::new();
        for final_url in [
            "https://notvercel.com/security-checkpoint",
            "https://vercel.com.example.test/security-checkpoint",
            "https://example.test/?next=https://vercel.com/security-checkpoint",
        ] {
            assert_eq!(
                classify(
                    &detector,
                    StatusCode::OK,
                    &HeaderMap::new(),
                    b"ordinary response",
                    final_url,
                ),
                None,
                "URL should not be treated as a Vercel checkpoint: {final_url}"
            );
        }
    }

    #[test]
    fn rate_limit_status_wins_over_cloudflare_presence() {
        let mut headers = HeaderMap::new();
        headers.insert("cf-ray", HeaderValue::from_static("fixture-ray"));
        let detection = classify(
            &DefaultAntiBotDetector::new(),
            StatusCode::TOO_MANY_REQUESTS,
            &headers,
            b"rate limited",
            "https://example.test/final",
        )
        .expect("429 should be classified");

        assert_eq!(detection.kind, BlockKind::RateLimited);
        assert_eq!(detection.technology, Some(AntiBotTech::Cloudflare));
        assert_eq!(
            DefaultBlockPolicy.decide(&policy_input(&request(), &detection)),
            BlockAction::Retry
        );
    }

    #[test]
    fn proxy_authentication_status_rotates_the_proxy() {
        let detection = classify(
            &DefaultAntiBotDetector::new(),
            StatusCode::PROXY_AUTHENTICATION_REQUIRED,
            &HeaderMap::new(),
            b"proxy authentication required",
            "https://example.test/final",
        )
        .expect("407 should be classified");

        assert_eq!(detection.kind, BlockKind::ProxyFailure);
        assert_eq!(
            DefaultBlockPolicy.decide(&policy_input(&request(), &detection)),
            BlockAction::RotateProxy
        );
    }

    #[test]
    fn expanded_waf_markers_are_classified_deterministically() {
        let detector = DefaultAntiBotDetector::new();
        let cases = [
            (
                "AWS WAF challenge",
                AntiBotTech::AwsWaf,
                BlockKind::Challenge,
            ),
            (
                "Sucuri Website Firewall - Access Denied",
                AntiBotTech::Sucuri,
                BlockKind::AccessDenied,
            ),
            (
                "This response was generated by Wordfence",
                AntiBotTech::Wordfence,
                BlockKind::AccessDenied,
            ),
            (
                "DDoS protection by DDoS-Guard",
                AntiBotTech::DdosGuard,
                BlockKind::Challenge,
            ),
            (
                "Complete this FunCaptcha from Arkose Labs",
                AntiBotTech::ArkoseLabs,
                BlockKind::Captcha,
            ),
            (
                "Vercel security checkpoint",
                AntiBotTech::VercelCheckpoint,
                BlockKind::Challenge,
            ),
        ];

        for (body, technology, kind) in cases {
            let detection = classify(
                &detector,
                StatusCode::FORBIDDEN,
                &HeaderMap::new(),
                body.as_bytes(),
                "https://example.test/final",
            )
            .unwrap_or_else(|| panic!("expected marker to classify: {body}"));
            assert_eq!(detection.technology, Some(technology), "body: {body}");
            assert_eq!(detection.kind, kind, "body: {body}");
            assert_eq!(
                detection.confidence,
                DetectionConfidence::Strong,
                "body: {body}"
            );
        }

        let vercel_url = classify(
            &detector,
            StatusCode::OK,
            &HeaderMap::new(),
            b"",
            "https://vercel.com/security-checkpoint?next=example.test",
        )
        .expect("security-checkpoint URL should be classified");
        assert_eq!(vercel_url.technology, Some(AntiBotTech::VercelCheckpoint));
        assert_eq!(
            vercel_url.evidence,
            vec![
                BlockEvidence::Status(StatusCode::OK.as_u16()),
                BlockEvidence::FinalUrl("vercel.com/security-checkpoint".into()),
            ]
        );
    }

    #[test]
    fn block_evidence_is_bounded_in_insertion_order() {
        let mut detection = BlockDetection::new(BlockKind::Challenge, None);
        for index in 0..(MAX_BLOCK_EVIDENCE + 3) {
            detection = detection.with_evidence(BlockEvidence::Custom(index.to_string()));
        }

        assert_eq!(detection.evidence.len(), MAX_BLOCK_EVIDENCE);
        assert_eq!(
            detection.evidence.first(),
            Some(&BlockEvidence::Custom("0".into()))
        );
        assert_eq!(
            detection.evidence.last(),
            Some(&BlockEvidence::Custom((MAX_BLOCK_EVIDENCE - 1).to_string()))
        );
    }
}
