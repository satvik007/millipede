# Sessions and proxies

Sessions give requests a reusable crawling identity: cookies, user data, an error score, a usage
count, and a stable `SessionIdentity`. Its `SessionId` also keys fingerprint selection, proxy
stickiness, browser profile inputs, and the future transport profile. `HttpKind` integrates these
pieces and exposes the selected values as `ctx.session` and `ctx.proxy_info`.

## Session lifecycle

Create a `SessionPool` with `SessionPoolOptions`. Passive option types use `with_*` setters:

```rust
use millipede::{SessionConfig, SessionPool, SessionPoolOptions};

let options = SessionPoolOptions::default()
    .with_max_pool_size(200)
    .with_session_config(
        SessionConfig::default()
            .with_max_usage_count(40)
            .with_max_error_score_scaled(3_000),
    )
    .with_persist_state_key("MY_SESSION_POOL");
let pool = SessionPool::new(options);
```

`pool.session(None).await` checks out a usable session. Passing `Some(&session_id)` requests a
sticky session; if it is unavailable or unusable, the pool selects or creates another. Checkout
records one use. `pool.retire_session(&session_id).await` explicitly retires an entry, while
`session.retire().await` retires the session directly.

A session becomes unusable when it is retired, expires, reaches `max_usage_count`, or reaches its
error-score threshold. `mark_bad()` adds one error point, `mark_good()` subtracts the configured
`error_score_decrement_scaled`, and `is_blocked()` reports whether the threshold has been reached.
The pool removes unusable entries as it checks sessions out.

## Session persistence

Pools are created before crawler storage is necessarily open, so persistence is attached in a
separate step:

```rust
pool.attach_persistence(kvs);
pool.restore().await?;

// At an application durability point:
pool.persist().await?;
```

`attach_persistence` installs the `KeyValueStore`; `restore` replaces the pool from its saved
state; `persist` saves IDs, cookies, scores, usage counts, retirement state, and original expiry.
Without an attached store, both persistence operations return successfully without changing
storage. The default persistence key is `SESSION_POOL_PERSIST_KEY`.

## HTTP builder integration

`HttpKindBuilder` enables sessions by default. Choose one of these configurations:

- `session_pool(SessionPoolOptions)` asks the kind to own a configured pool.
- `shared_session_pool(Arc<SessionPool>)` reuses a pool across crawlers.
- `disable_sessions()` removes session checkout and cookie reuse.
- `session_status_codes(...)` replaces the status-code set that triggers session errors.

`CrawlerBuilder::max_session_rotations` limits session rotations separately from ordinary request
retries.

```rust
let kind = millipede::HttpKind::builder()
    .session_pool(
        millipede::SessionPoolOptions::default()
            .with_max_pool_size(100),
    )
    .session_status_codes([401, 403, 429])
    .build()?;

let crawler = millipede::Crawler::builder(kind)
    .max_session_rotations(5)
    .storage_client(storage)
    .request_handler(handler)
    .build()
    .await?;
```

Blocked responses classified as session errors rotate the identity and count against session
rotations rather than ordinary `max_request_retries`.

## Cookies

Each `Session` owns an authoritative shared `CookieJar`. `Cookie` represents name, value, domain,
path, expiry, secure, HTTP-only, host-only, and optional `SameSite` state. `SameSite` has `Strict`,
`Lax`, and `None` variants.

The jar can build `cookie_header_for` a URL, `store_response_cookies`, `export_cookies`, report
`cookie_count`, serialize with `to_json`, restore with `from_json`, or `clear` its contents.
`Session::set_cookies_from_response` stores response cookies in the session jar.

[ADR-0002](../decisions/ADR-0002-cookie-jar.md) explains why Millipede exposes its own synchronous,
persistable `CookieJar` instead of a reqwest-specific store or an async lock.

## Proxy configuration modes

`ProxyConfiguration` supports four selection shapes:

- `round_robin(urls)` keeps a session (or request without sessions) on one stable endpoint;
  explicit proxy-rotation generations advance through the static list.
- `rotating(urls, RotationStrategy)` selects round-robin or random rotation.
- `tiered(tiers)` starts at a lower tier and escalates a target domain after blocking.
- `custom(resolver)` delegates selection to an async `ProxyResolver`.

`select(context).await` returns a `ProxySelection` containing parsed proxy information plus an
opaque exact-feedback token. Unlike `Option<ProxyInfo>`, it distinguishes a configured direct
route from exhausted tiers. `ProxyResolveContext::new()` can be enriched with `request`,
`session_id`, and `attempt`; `select_with_options` additionally carries a persistent explicit
rotation generation.

```rust
use millipede::{ProxyConfiguration, ProxyOutcome, ProxyResolveContext};

let proxies = ProxyConfiguration::round_robin([
    "http://proxy-a.example:8000".parse()?,
    "http://proxy-b.example:8000".parse()?,
]);
let selection = proxies.select(ProxyResolveContext::new().attempt(0)).await?;
let info = selection.proxy_info();
let feedback = proxies.report_selection(&selection, ProxyOutcome::Success);
```

For tiered configurations, exact blocked feedback escalates the request's domain by one usable
tier. After a configured number of reported successes, one exact lower-tier probe is allowed; only
that probe's token can recover the domain. Duplicate, stale, and foreign feedback is observable in
`ProxyFeedbackResult` and cannot mutate newer state.

`report_selection_with_disposition` separates the factual `ProxyOutcome` from whether it may
change tiers. `RecordOnly` retains a block or transport failure without escalating, while
`ApplyTransition` lets it advance or exhaust the route. `Abandoned` is reserved for attempts that
never meaningfully evaluated the route and releases an exact recovery probe without learning from
it. `ProxyFeedbackResult::Unavailable` identifies terminal `MarkExhausted` state separately from a
reusable highest tier.

`TieredProxyOptions` bounds retained domains and per-domain outcome history, configures the
successes required for recovery probes, and chooses highest-tier exhaustion behavior. Empty tiers
are skipped, while `None` inside a tier explicitly represents direct access. Session-bound static
and tier endpoints are deterministic. A block policy's `RotateProxy` action supplies an explicit
`ProxySelectionOptions::proxy_rotation` generation without changing the session identity.

Custom resolvers can override `ProxyResolver::resolve_with_options` to consume the same persistent
rotation generation. Existing resolvers remain compatible through its default implementation.

`new_url`, `new_proxy_info`, `report_blocked`, and `report_success` remain compatibility helpers;
the selection helpers return an error rather than collapsing exhausted tiers into direct access.
Their latest-selection feedback association is intended for sequential compatibility use. New and
concurrent crawler integrations use `ProxySelection` feedback so responses cannot be credited to
the wrong probe.

## Proxy buckets and retry strategy

`ProxyBuckets` associates `ProxyKind` values with configurations. Build it with `new`, then add a
fallback with `with_default`, a media route with `with_media`, and named routes with
`with_custom(name, configuration)`.

```rust
let buckets = millipede::ProxyBuckets::new()
    .with_default(default_proxies)
    .with_media(media_proxies)
    .with_custom("api", api_proxies);
```

`HttpKindBuilder::proxy` installs one `ProxyConfiguration`.
`HttpKindBuilder::proxy_buckets` installs buckets, and `HttpKindBuilder::proxy_strategy` installs a
`ProxyStrategy` that selects a `ProxyKind` from each `ProxyRouteContext`. The resulting
`ProxyInfo`, when present, is available to handlers as `ctx.proxy_info`.

HTTP clients support proxy URLs with embedded credentials. The Chromiumoxide browser provider
rejects proxy URLs containing a username or password before launch because its authentication API
cannot safely restrict those credentials to proxy challenges.

Sessions and proxies also provide the stable seed and route metadata needed for coherent browser
profiles. Continue with [Fingerprinting](./fingerprinting.md) for the v0.2 identity model.
