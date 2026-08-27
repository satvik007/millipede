//! Smoke test for the `millipede` umbrella crate.

#[test]
fn umbrella_links_and_prelude_exists() {
    // Path-resolves the umbrella prelude module.
    #[allow(unused_imports)]
    use millipede::prelude;
}

#[test]
fn core_reexport_is_reachable() {
    #[allow(unused_imports)]
    use millipede::core::prelude;
}

#[test]
fn expanded_core_surface_is_reachable() {
    #[allow(unused_imports)]
    use millipede::{
        AddRequestsBatchedResult, AntiBotDetector, AntiBotSignals, AntiBotTech, BatchAddHandle,
        BlockAction, BlockDetection, BlockEvidence, BlockExecution, BlockFailure, BlockKind,
        BlockPolicy, BlockPolicyInput, CompositeAntiBotDetector, ConfigError, DatasetInfo,
        DefaultAntiBotDetector, DefaultBlockPolicy, DetectionConfidence, ErrorSnapshot,
        ErrorSnapshotter, FixedBlockPolicy, KeyInfo, KeyList, KvEntry, ListKeysOptions, Page,
        ProxyExhaustionPolicy, ProxyFeedbackDisposition, ProxyFeedbackResult, ProxyFeedbackToken,
        ProxyOutcome, ProxySelection, ProxySelectionOptions, RequestBuildError, SessionIdentity,
        TieredProxyOptions,
    };
}

#[cfg(feature = "browser")]
#[test]
fn browser_surface_is_reachable() {
    #[allow(unused_imports)]
    use millipede::{
        BrowserProfileInputs, PageClosedHook, PageHook, PageOptions, PagePrepHook, PreLaunchHook,
    };
}

#[cfg(feature = "fingerprint")]
#[test]
fn fingerprint_surface_is_reachable() {
    #[allow(unused_imports)]
    use millipede::{
        BrowserFingerprintGenerator, BrowserProfileInputs, BrowserViewport, HeaderGenerator,
        HeaderProfile, IdentityProfile,
    };
}

#[cfg(feature = "fingerprint")]
#[tokio::test]
async fn one_identity_drives_headers_browser_proxy_and_transport_inputs() {
    use millipede::{
        BrowserFingerprintGenerator, HeaderGenerator, ProxyConfiguration, ProxyResolveContext,
        SessionId, SessionIdentity,
    };

    let session_id = SessionId::from("session-coherent-integration".to_owned());
    let identity = SessionIdentity::from_id(session_id.clone());
    let headers = HeaderGenerator::new().generate_for_identity(&identity);
    let browser = BrowserFingerprintGenerator::new().generate_for_identity(&identity);
    let proxies = ProxyConfiguration::round_robin([
        "http://proxy-a.example:8000".parse().expect("valid URL"),
        "http://proxy-b.example:8000".parse().expect("valid URL"),
    ]);
    let context = ProxyResolveContext::new().session_id(&session_id);
    let first = proxies.select(context).await.expect("proxy selection");
    let second = proxies.select(context).await.expect("sticky selection");

    assert_eq!(browser.header_profile, headers);
    assert_eq!(browser.browser.user_agent, headers.user_agent);
    assert_eq!(
        browser.transport_profile_key,
        identity.transport_profile_key()
    );
    assert_eq!(identity.proxy_session_key(), session_id.as_str());
    assert_eq!(first.proxy_url(), second.proxy_url());
    assert_eq!(
        first
            .proxy_info()
            .and_then(|proxy| proxy.session_id.as_ref()),
        Some(&session_id)
    );
}

#[cfg(feature = "html")]
#[test]
fn html_surface_is_reachable() {
    #[allow(unused_imports)]
    use millipede::SynchronizedHtml;
}

#[cfg(feature = "storage-fs")]
#[test]
fn filesystem_storage_surface_is_reachable() {
    #[allow(unused_imports)]
    use millipede::{FsDataset, FsKeyValueStore};
}

#[cfg(feature = "storage-memory")]
#[test]
fn memory_storage_surface_is_reachable() {
    #[allow(unused_imports)]
    use millipede::{DomainRoundRobin, MemoryDataset, MemoryKeyValueStore};
}
