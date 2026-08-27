# Coherent session identity in v0.2

Every `Session` owns an immutable `SessionIdentity`. Its canonical ID supplies stable keys for
HTTP headers, browser profile inputs, sticky proxy selection, and a future transport-emulation
profile. Restoring the same session ID restores the same identity.

`BrowserFingerprintGenerator::generate_for_identity` returns an `IdentityProfile`: the ordered
HTTP header profile; explicit browser user agent, platform, mobile flag, locale, timezone, and
viewport inputs; and the reserved transport profile key. Legacy seed-based generators remain
available.

## Enabling fingerprinting

Use `HttpKindBuilder::header_generator(true)` for HTTP requests. When the request has no explicit
User-Agent, the selected profile supplies both its browser User-Agent and its companion headers;
the default Millipede User-Agent is not inserted first. The same session selects the same profile
on every attempt.

For browser pages, install a `BrowserFingerprintGenerator` on `BrowserHooks::defaults()` so the
standard bidirectional session-cookie synchronization hooks remain enabled, then pass those hooks
to the browser kind builder. Enable the umbrella crate's `fingerprint` feature to use its
`BrowserFingerprintGenerator` re-export:

```rust
use std::sync::Arc;
use millipede::{
    BrowserFingerprintGenerator, BrowserHooks, BrowserKind, ChromiumoxideProvider,
};

let hooks = BrowserHooks::defaults()
    .with_fingerprint(Arc::new(BrowserFingerprintGenerator::new()));
let kind = BrowserKind::builder(ChromiumoxideProvider)
    .hooks(hooks)
    .build()?;
```

The fingerprint hook stores the full coherent profile in `PageOptions::identity_profile`, merges
its HTTP headers with caller headers, and installs the merged map. Fingerprint-controlled headers
come from the profile so they cannot contradict it; unrelated caller headers such as authorization
and application metadata are preserved. On raw HTTP requests, supplying an explicit User-Agent
opts that request out of generated companion headers.
The built-in Chromiumoxide provider applies the user agent, platform, mobile metrics, viewport,
locale, and timezone through CDP before navigation. Custom providers can implement
`BrowserPage::apply_identity_profile`; its default implementation is a no-op so existing providers
remain source-compatible.

## Limitations

This is coherent identity input, not complete browser impersonation. v0.2 does not spoof
JavaScript-visible navigator, canvas, or WebGL properties and does not provide JA3, JA4, or other
TLS fingerprinting. The stable transport key is reserved for the alternate `HttpClient` planned
for v0.3; it does not claim transport impersonation today. That work is tracked in
[TRACKED-8](../tracked-issues.md#tracked-8-add-tls-level-fingerprinting-through-an-alternate-httpclient).
