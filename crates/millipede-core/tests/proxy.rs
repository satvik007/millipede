//! Proxy rotation, tiering, and routing integration tests.

use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
};

use millipede_core::{
    errors::CrawlError,
    proxy::{
        ProxyBuckets, ProxyConfiguration, ProxyExhaustionPolicy, ProxyFeedbackResult, ProxyInfo,
        ProxyKind, ProxyOutcome, ProxyResolveContext, ProxyResolver, ProxyRouteContext,
        ProxySelectionOptions, ProxyStrategy, RotationStrategy, TieredProxyOptions,
    },
    request::Request,
    session::SessionId,
};
use url::Url;

fn request(url: &str) -> Request {
    Request::get(url).build().unwrap()
}

#[tokio::test]
async fn round_robin_distribution_is_stable() {
    let urls = (0..3)
        .map(|n| Url::parse(&format!("http://proxy{n}.example")).unwrap())
        .collect::<Vec<_>>();
    let config = ProxyConfiguration::round_robin(urls.clone());
    let mut selected = Vec::new();
    for _ in 0..10 {
        selected.push(
            config
                .new_url(ProxyResolveContext::new())
                .await
                .unwrap()
                .unwrap(),
        );
    }
    assert_eq!(&selected[..3], &urls);
    let counts = selected
        .into_iter()
        .fold(HashMap::new(), |mut counts, url| {
            *counts.entry(url).or_insert(0) += 1;
            counts
        });
    assert_eq!(counts[&urls[0]], 4);
    assert_eq!(counts[&urls[1]], 3);
    assert_eq!(counts[&urls[2]], 3);
}

#[tokio::test]
async fn random_rotation_is_session_sticky_and_explicitly_rotatable() {
    let urls = (0..3)
        .map(|n| Url::parse(&format!("http://proxy{n}.example")).unwrap())
        .collect::<Vec<_>>();
    let config = ProxyConfiguration::rotating(urls.clone(), RotationStrategy::Random);
    let session_id = SessionId::from("stable-session".to_owned());
    let context = ProxyResolveContext::new().session_id(&session_id);
    let first = config.select(context).await.unwrap();
    let repeated = config.select(context.attempt(7)).await.unwrap();
    assert_eq!(first.proxy_url(), repeated.proxy_url());

    let rotated = config
        .select_with_options(context, ProxySelectionOptions::new().proxy_rotation(1))
        .await
        .unwrap();
    assert_ne!(first.proxy_url(), rotated.proxy_url());
    assert!(urls.contains(rotated.proxy_url().unwrap()));
}

struct RecordingResolver {
    seen: Arc<Mutex<Vec<(String, String, u32)>>>,
    url: Url,
}

#[async_trait::async_trait]
impl ProxyResolver for RecordingResolver {
    async fn resolve(&self, ctx: ProxyResolveContext<'_>) -> Result<Option<Url>, CrawlError> {
        self.seen.lock().unwrap().push((
            ctx.request.unwrap().url.to_string(),
            ctx.session_id.unwrap().to_string(),
            ctx.attempt,
        ));
        Ok(Some(self.url.clone()))
    }
}

struct FailingResolver;
#[async_trait::async_trait]
impl ProxyResolver for FailingResolver {
    async fn resolve(&self, _: ProxyResolveContext<'_>) -> Result<Option<Url>, CrawlError> {
        Err(CrawlError::retry(anyhow::anyhow!("resolver failed")))
    }
}

struct OptionsAwareResolver {
    rotations: Arc<Mutex<Vec<u32>>>,
}

#[async_trait::async_trait]
impl ProxyResolver for OptionsAwareResolver {
    async fn resolve(&self, _: ProxyResolveContext<'_>) -> Result<Option<Url>, CrawlError> {
        Ok(None)
    }

    async fn resolve_with_options(
        &self,
        _: ProxyResolveContext<'_>,
        options: ProxySelectionOptions,
    ) -> Result<Option<Url>, CrawlError> {
        self.rotations.lock().unwrap().push(options.proxy_rotation);
        Ok(None)
    }
}

#[tokio::test]
async fn custom_resolver_receives_context_and_result_flows() {
    let seen = Arc::new(Mutex::new(Vec::new()));
    let proxy = Url::parse("http://proxy.example:8080").unwrap();
    let config = ProxyConfiguration::custom(RecordingResolver {
        seen: Arc::clone(&seen),
        url: proxy.clone(),
    });
    let req = request("https://target.example/path");
    let session_id = SessionId::generate();
    let info = config
        .new_proxy_info(
            ProxyResolveContext::new()
                .request(&req)
                .session_id(&session_id)
                .attempt(3),
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(info.url, proxy);
    assert_eq!(info.session_id.as_ref(), Some(&session_id));
    {
        let seen = seen.lock().unwrap();
        assert_eq!(seen[0].0, req.url.as_str());
        assert_eq!(seen[0].1, session_id.as_str());
        assert_eq!(seen[0].2, 3);
    }
    assert!(
        ProxyConfiguration::custom(FailingResolver)
            .new_url(ProxyResolveContext::new())
            .await
            .is_err()
    );
}

#[tokio::test]
async fn custom_resolver_can_observe_persistent_rotation_generation() {
    let rotations = Arc::new(Mutex::new(Vec::new()));
    let config = ProxyConfiguration::custom(OptionsAwareResolver {
        rotations: Arc::clone(&rotations),
    });

    let selection = config
        .select_with_options(
            ProxyResolveContext::new(),
            ProxySelectionOptions::new().proxy_rotation(7),
        )
        .await
        .unwrap();

    assert!(selection.is_direct());
    assert_eq!(*rotations.lock().unwrap(), vec![7]);
}

#[tokio::test]
async fn tiered_escalation_probing_and_domains_are_independent() {
    let t0 = Url::parse("http://tier0.example").unwrap();
    let t1 = Url::parse("http://tier1.example").unwrap();
    let config = ProxyConfiguration::tiered_with_options(
        vec![vec![Some(t0.clone())], vec![Some(t1.clone())]],
        TieredProxyOptions::new().probe_after_successes(1),
    );
    let first = request("https://one.example/a");
    let other = request("https://two.example/a");
    let first_tier = config
        .select(ProxyResolveContext::new().request(&first))
        .await
        .unwrap();
    assert_eq!(first_tier.proxy_url(), Some(&t0));
    assert_eq!(
        config.report_selection(&first_tier, ProxyOutcome::Blocked),
        ProxyFeedbackResult::Escalated {
            from_tier: 0,
            to_tier: 1
        }
    );

    let higher_tier = config
        .select(ProxyResolveContext::new().request(&first))
        .await
        .unwrap();
    assert_eq!(higher_tier.proxy_url(), Some(&t1));
    assert_eq!(
        config.report_selection(&higher_tier, ProxyOutcome::Success),
        ProxyFeedbackResult::Recorded
    );

    let recovery_probe = config
        .select(ProxyResolveContext::new().request(&first))
        .await
        .unwrap();
    assert_eq!(recovery_probe.proxy_url(), Some(&t0));
    assert_eq!(
        config.report_selection(&recovery_probe, ProxyOutcome::Success),
        ProxyFeedbackResult::Recovered {
            from_tier: 1,
            to_tier: 0
        }
    );

    let recovered = config
        .select(ProxyResolveContext::new().request(&first))
        .await
        .unwrap();
    assert_eq!(recovered.proxy_url(), Some(&t0));
    let independent = config
        .select(ProxyResolveContext::new().request(&other))
        .await
        .unwrap();
    assert_eq!(independent.proxy_url(), Some(&t0));
}

#[tokio::test]
async fn none_tier_slot_selects_direct_connection() {
    let config = ProxyConfiguration::tiered(vec![vec![None]]);
    assert_eq!(
        config.new_url(ProxyResolveContext::new()).await.unwrap(),
        None
    );
}

#[tokio::test]
async fn tiered_selection_is_session_sticky_until_explicit_rotation() {
    let urls = (0..3)
        .map(|index| Url::parse(&format!("http://tier0-proxy{index}.example")).unwrap())
        .map(Some)
        .collect::<Vec<_>>();
    let config = ProxyConfiguration::tiered(vec![urls]);
    let req = request("https://sticky.example/path");
    let session_id = SessionId::from("tier-session".to_owned());
    let context = ProxyResolveContext::new()
        .request(&req)
        .session_id(&session_id);

    let first = config.select(context).await.unwrap();
    let repeated = config.select(context.attempt(9)).await.unwrap();
    assert_eq!(first.proxy_url(), repeated.proxy_url());
    assert_eq!(
        first.proxy_info().unwrap().session_id,
        Some(session_id.clone())
    );

    let rotated = config
        .select_with_options(context, ProxySelectionOptions::new().proxy_rotation(1))
        .await
        .unwrap();
    assert_ne!(first.proxy_url(), rotated.proxy_url());
}

#[tokio::test]
async fn exact_feedback_rejects_duplicate_stale_and_foreign_tokens() {
    let t0 = Url::parse("http://tier0.example").unwrap();
    let t1 = Url::parse("http://tier1.example").unwrap();
    let config = ProxyConfiguration::tiered(vec![vec![Some(t0)], vec![Some(t1.clone())]]);
    let req = request("https://ordered.example/path");
    let context = ProxyResolveContext::new().request(&req);
    let first = config.select(context).await.unwrap();
    let concurrent = config.select(context).await.unwrap();

    assert_eq!(
        config.report_selection(&first, ProxyOutcome::Blocked),
        ProxyFeedbackResult::Escalated {
            from_tier: 0,
            to_tier: 1
        }
    );
    assert_eq!(
        config.report_selection(&concurrent, ProxyOutcome::Blocked),
        ProxyFeedbackResult::Stale
    );
    assert_eq!(
        config.report_selection(&first, ProxyOutcome::Blocked),
        ProxyFeedbackResult::Duplicate
    );

    let current = config.select(context).await.unwrap();
    assert_eq!(current.proxy_url(), Some(&t1));
    let other_config = ProxyConfiguration::tiered(vec![vec![None]]);
    assert_eq!(
        other_config.report_selection(&current, ProxyOutcome::Success),
        ProxyFeedbackResult::Foreign
    );
    assert_eq!(
        config.report_selection(&current, ProxyOutcome::Success),
        ProxyFeedbackResult::Recorded
    );
}

#[tokio::test]
async fn cloned_feedback_token_is_accepted_once_under_concurrency() {
    let config = Arc::new(ProxyConfiguration::tiered(vec![vec![Some(
        Url::parse("http://proxy.example").unwrap(),
    )]]));
    let req = request("https://concurrent.example/path");
    let selection = config
        .select(ProxyResolveContext::new().request(&req))
        .await
        .unwrap();
    let token = selection.feedback_token().clone();

    let threads = (0..8)
        .map(|_| {
            let config = Arc::clone(&config);
            let token = token.clone();
            std::thread::spawn(move || config.report_outcome(&token, ProxyOutcome::Success))
        })
        .collect::<Vec<_>>();
    let reports = threads
        .into_iter()
        .map(|thread| thread.join().unwrap())
        .collect::<Vec<_>>();

    assert_eq!(
        reports
            .iter()
            .filter(|result| **result == ProxyFeedbackResult::Recorded)
            .count(),
        1
    );
    assert_eq!(
        reports
            .iter()
            .filter(|result| **result == ProxyFeedbackResult::Duplicate)
            .count(),
        7
    );
}

#[tokio::test]
async fn only_the_exact_pending_probe_can_commit_recovery() {
    let t0 = Url::parse("http://tier0.example").unwrap();
    let t1 = Url::parse("http://tier1.example").unwrap();
    let config = ProxyConfiguration::tiered_with_options(
        vec![vec![Some(t0.clone())], vec![Some(t1.clone())]],
        TieredProxyOptions::new().probe_after_successes(1),
    );
    let req = request("https://probe.example/path");
    let context = ProxyResolveContext::new().request(&req);

    let low = config.select(context).await.unwrap();
    assert!(matches!(
        config.report_selection(&low, ProxyOutcome::Blocked),
        ProxyFeedbackResult::Escalated { .. }
    ));
    let high = config.select(context).await.unwrap();
    assert_eq!(
        config.report_selection(&high, ProxyOutcome::Success),
        ProxyFeedbackResult::Recorded
    );

    let probe = config.select(context).await.unwrap();
    assert_eq!(probe.proxy_url(), Some(&t0));
    let normal_while_probing = config.select(context).await.unwrap();
    assert_eq!(normal_while_probing.proxy_url(), Some(&t1));
    assert_eq!(
        config.report_selection(&normal_while_probing, ProxyOutcome::Blocked),
        ProxyFeedbackResult::Exhausted { tier: Some(1) }
    );
    assert_eq!(
        config.report_selection(&probe, ProxyOutcome::Success),
        ProxyFeedbackResult::Stale
    );

    let recovered_high = config.select(context).await.unwrap();
    assert_eq!(recovered_high.proxy_url(), Some(&t1));
    assert_eq!(
        config.report_selection(&recovered_high, ProxyOutcome::Success),
        ProxyFeedbackResult::Recorded
    );
    let exact_probe = config.select(context).await.unwrap();
    assert_eq!(exact_probe.proxy_url(), Some(&t0));
    assert_eq!(
        config.report_selection(&exact_probe, ProxyOutcome::Success),
        ProxyFeedbackResult::Recovered {
            from_tier: 1,
            to_tier: 0
        }
    );
}

#[tokio::test]
async fn failed_recovery_probe_stays_on_the_current_tier() {
    let t0 = Url::parse("http://tier0.example").unwrap();
    let t1 = Url::parse("http://tier1.example").unwrap();
    let config = ProxyConfiguration::tiered_with_options(
        vec![vec![Some(t0.clone())], vec![Some(t1.clone())]],
        TieredProxyOptions::new().probe_after_successes(1),
    );
    let req = request("https://failed-probe.example/path");
    let context = ProxyResolveContext::new().request(&req);

    let low = config.select(context).await.unwrap();
    let _ = config.report_selection(&low, ProxyOutcome::Blocked);
    let high = config.select(context).await.unwrap();
    let _ = config.report_selection(&high, ProxyOutcome::Success);
    let probe = config.select(context).await.unwrap();
    assert_eq!(probe.proxy_url(), Some(&t0));
    assert_eq!(
        config.report_selection(&probe, ProxyOutcome::Blocked),
        ProxyFeedbackResult::Recorded
    );
    assert_eq!(config.select(context).await.unwrap().proxy_url(), Some(&t1));
}

#[tokio::test]
async fn abandoned_recovery_probe_can_be_selected_again_without_mutating_tiers() {
    let low_url = Url::parse("http://tier0.example").unwrap();
    let high_url = Url::parse("http://tier1.example").unwrap();
    let config = ProxyConfiguration::tiered_with_options(
        vec![vec![Some(low_url.clone())], vec![Some(high_url.clone())]],
        TieredProxyOptions::new().probe_after_successes(1),
    );
    let req = request("https://abandoned-probe.example/path");
    let context = ProxyResolveContext::new().request(&req);

    let low = config.select(context).await.unwrap();
    let _ = config.report_selection(&low, ProxyOutcome::Blocked);
    let high = config.select(context).await.unwrap();
    let _ = config.report_selection(&high, ProxyOutcome::Success);

    let abandoned_probe = config.select(context).await.unwrap();
    assert_eq!(abandoned_probe.proxy_url(), Some(&low_url));
    assert_eq!(
        config.report_selection(&abandoned_probe, ProxyOutcome::Abandoned),
        ProxyFeedbackResult::Recorded
    );

    let retried_probe = config.select(context).await.unwrap();
    assert_eq!(retried_probe.proxy_url(), Some(&low_url));
    assert_eq!(
        config.report_selection(&retried_probe, ProxyOutcome::Success),
        ProxyFeedbackResult::Recovered {
            from_tier: 1,
            to_tier: 0,
        }
    );
}

#[tokio::test]
async fn dropped_recovery_probe_does_not_leave_the_domain_stuck() {
    let low_url = Url::parse("http://tier0.example").unwrap();
    let high_url = Url::parse("http://tier1.example").unwrap();
    let config = ProxyConfiguration::tiered_with_options(
        vec![vec![Some(low_url.clone())], vec![Some(high_url)]],
        TieredProxyOptions::new().probe_after_successes(1),
    );
    let req = request("https://dropped-probe.example/path");
    let context = ProxyResolveContext::new().request(&req);

    let low = config.select(context).await.unwrap();
    let _ = config.report_selection(&low, ProxyOutcome::Blocked);
    let high = config.select(context).await.unwrap();
    let _ = config.report_selection(&high, ProxyOutcome::Success);

    let dropped_probe = config.select(context).await.unwrap();
    assert_eq!(dropped_probe.proxy_url(), Some(&low_url));
    drop(dropped_probe);

    let replacement_probe = config.select(context).await.unwrap();
    assert_eq!(replacement_probe.proxy_url(), Some(&low_url));
    assert_eq!(
        config.report_selection(&replacement_probe, ProxyOutcome::Success),
        ProxyFeedbackResult::Recovered {
            from_tier: 1,
            to_tier: 0,
        }
    );
}

#[tokio::test]
async fn empty_tiers_are_skipped_but_none_remains_a_direct_route() {
    let high = Url::parse("http://tier3.example").unwrap();
    let config = ProxyConfiguration::tiered(vec![
        Vec::new(),
        vec![None],
        Vec::new(),
        vec![Some(high.clone())],
    ]);
    let req = request("https://fallback.example/path");
    let context = ProxyResolveContext::new().request(&req);

    let direct = config.select(context).await.unwrap();
    assert!(direct.is_direct());
    assert!(!direct.is_exhausted());
    assert_eq!(direct.tier(), Some(1));
    assert_eq!(
        config.report_selection(&direct, ProxyOutcome::TransportFailure),
        ProxyFeedbackResult::Escalated {
            from_tier: 1,
            to_tier: 3
        }
    );
    let fallback = config.select(context).await.unwrap();
    assert_eq!(fallback.proxy_url(), Some(&high));
    assert_eq!(fallback.tier(), Some(3));

    let empty = ProxyConfiguration::tiered(vec![Vec::new(), Vec::new()]);
    let exhausted = empty.select(context).await.unwrap();
    assert!(exhausted.is_exhausted());
    assert!(!exhausted.is_direct());
    assert_eq!(
        empty.report_selection(&exhausted, ProxyOutcome::Success),
        ProxyFeedbackResult::Unavailable { tier: None }
    );
}

#[tokio::test]
async fn highest_tier_exhaustion_is_observable_and_configurable() {
    let only = Url::parse("http://only.example").unwrap();
    let req = request("https://exhaustion.example/path");
    let context = ProxyResolveContext::new().request(&req);

    let reusable = ProxyConfiguration::tiered(vec![vec![Some(only.clone())]]);
    let selected = reusable.select(context).await.unwrap();
    assert_eq!(
        reusable.report_selection(&selected, ProxyOutcome::Blocked),
        ProxyFeedbackResult::Exhausted { tier: Some(0) }
    );
    let retried = reusable.select(context).await.unwrap();
    assert!(!retried.is_exhausted());
    assert_eq!(retried.proxy_url(), Some(&only));

    let terminal = ProxyConfiguration::tiered_with_options(
        vec![vec![Some(only)]],
        TieredProxyOptions::new().exhaustion_policy(ProxyExhaustionPolicy::MarkExhausted),
    );
    let selected = terminal.select(context).await.unwrap();
    assert_eq!(
        terminal.report_selection(&selected, ProxyOutcome::Blocked),
        ProxyFeedbackResult::Unavailable { tier: Some(0) }
    );
    let exhausted = terminal.select(context).await.unwrap();
    assert!(exhausted.is_exhausted());
    assert!(!exhausted.is_direct());
    assert_eq!(
        terminal.report_selection(&exhausted, ProxyOutcome::Blocked),
        ProxyFeedbackResult::Unavailable { tier: Some(0) }
    );
    assert!(terminal.new_url(context).await.is_err());
    assert!(terminal.new_proxy_info(context).await.is_err());
}

#[tokio::test]
async fn domain_retention_uses_deterministic_lru_eviction() {
    let t0 = Url::parse("http://tier0.example").unwrap();
    let t1 = Url::parse("http://tier1.example").unwrap();
    let config = ProxyConfiguration::tiered_with_options(
        vec![vec![Some(t0.clone())], vec![Some(t1.clone())]],
        TieredProxyOptions::new().max_domains(1),
    );
    let first = request("https://first.example/path");
    let second = request("https://second.example/path");

    let first_selection = config
        .select(ProxyResolveContext::new().request(&first))
        .await
        .unwrap();
    assert_eq!(
        config.report_selection(&first_selection, ProxyOutcome::Blocked),
        ProxyFeedbackResult::Escalated {
            from_tier: 0,
            to_tier: 1
        }
    );
    assert_eq!(
        config
            .select(ProxyResolveContext::new().request(&first))
            .await
            .unwrap()
            .proxy_url(),
        Some(&t1)
    );

    let _ = config
        .select(ProxyResolveContext::new().request(&second))
        .await
        .unwrap();
    assert_eq!(
        config
            .select(ProxyResolveContext::new().request(&first))
            .await
            .unwrap()
            .proxy_url(),
        Some(&t0)
    );
}

#[tokio::test]
async fn legacy_url_feedback_wrappers_still_escalate_and_recover() {
    let t0 = Url::parse("http://tier0.example").unwrap();
    let t1 = Url::parse("http://tier1.example").unwrap();
    let config = ProxyConfiguration::tiered_with_probe_interval(
        vec![vec![Some(t0.clone())], vec![Some(t1.clone())]],
        1,
    );
    let req = request("https://legacy.example/path");
    let context = ProxyResolveContext::new().request(&req);

    assert_eq!(config.new_url(context).await.unwrap(), Some(t0.clone()));
    config.report_blocked(&req.url);
    assert_eq!(config.new_url(context).await.unwrap(), Some(t1));
    config.report_success(&req.url);
    assert_eq!(config.new_url(context).await.unwrap(), Some(t0.clone()));
    config.report_success(&req.url);
    assert_eq!(config.new_url(context).await.unwrap(), Some(t0));
}

#[test]
#[should_panic(expected = "at most 256 tiers")]
fn tier_count_cannot_overflow_proxy_info_metadata() {
    let _ = ProxyConfiguration::tiered(vec![Vec::new(); 257]);
}

#[test]
fn proxy_info_parses_credentials_and_endpoint() {
    let info = ProxyInfo::from_url(Url::parse("http://user:secret@proxy.example:8080").unwrap());
    assert_eq!(info.hostname, "proxy.example");
    assert_eq!(info.port, 8080);
    assert_eq!(info.username.as_deref(), Some("user"));
    assert_eq!(info.password.as_deref(), Some("secret"));
}

#[test]
fn buckets_use_documented_fallbacks() {
    let default_url = Url::parse("http://default.example").unwrap();
    let buckets = ProxyBuckets::new().with_default(ProxyConfiguration::round_robin([default_url]));
    let default = buckets.for_kind(&ProxyKind::Default).unwrap() as *const _;
    assert_eq!(
        buckets.for_kind(&ProxyKind::MediaAsset).unwrap() as *const _,
        default
    );
    assert_eq!(
        buckets
            .for_kind(&ProxyKind::Custom("missing".into()))
            .unwrap() as *const _,
        default
    );
    assert!(ProxyBuckets::new().for_kind(&ProxyKind::Default).is_none());
}

struct MediaStrategy;
impl ProxyStrategy for MediaStrategy {
    fn route(&self, ctx: &ProxyRouteContext<'_>) -> ProxyKind {
        match ctx
            .request
            .url
            .path()
            .rsplit_once('.')
            .map(|(_, extension)| extension)
        {
            Some("jpg" | "png") => ProxyKind::MediaAsset,
            _ => ProxyKind::Default,
        }
    }
}

#[test]
fn strategy_routes_media_extensions() {
    let strategy = MediaStrategy;
    assert_eq!(
        strategy.route(&ProxyRouteContext::new(
            &request("https://example.com/image.jpg"),
            0
        )),
        ProxyKind::MediaAsset
    );
    assert_eq!(
        strategy.route(&ProxyRouteContext::new(
            &request("https://example.com/page"),
            0
        )),
        ProxyKind::Default
    );
}
