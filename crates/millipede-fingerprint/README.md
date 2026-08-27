# millipede-fingerprint

Browser-like header generation and fingerprint hooks for the Millipede web crawler.

[![crates.io](https://img.shields.io/crates/v/millipede-fingerprint.svg)](https://crates.io/crates/millipede-fingerprint) [![docs.rs](https://docs.rs/millipede-fingerprint/badge.svg)](https://docs.rs/millipede-fingerprint) [![license](https://img.shields.io/crates/l/millipede-fingerprint.svg)](https://github.com/satvik007/millipede#license)

This crate gives [Millipede](https://github.com/satvik007/millipede) deterministic browser-like user-agent and companion-header profiles for HTTP sessions and browser hooks, using a curated dataset bundled with the crate. A session identity can also produce matching browser inputs and a stable key for future transport emulation.

## Installation

```toml
[dependencies]
millipede-fingerprint = "0.2"
```

Most users should depend on the umbrella [`millipede`](https://crates.io/crates/millipede) crate instead.

## Example

```rust
use millipede_fingerprint::HeaderGenerator;

let first = HeaderGenerator::new().generate("session-42");
let second = HeaderGenerator::new().generate("session-42");

assert_eq!(first, second);
println!("{}", first.user_agent);
```

For one coherent profile across layers:

```rust
use millipede_fingerprint::{BrowserFingerprintGenerator, SessionId, SessionIdentity};

let identity = SessionIdentity::from_id(SessionId::from("session-42".to_owned()));
let profile = BrowserFingerprintGenerator::new().generate_for_identity(&identity);

assert_eq!(profile.header_profile.user_agent, profile.browser.user_agent);
assert_eq!(profile.transport_profile_key, identity.transport_profile_key());
```

The generated profiles provide inputs for aligning HTTP headers and browser context settings; they do not themselves patch JavaScript-visible properties or claim TLS fingerprint spoofing.

## Part of Millipede

See the [Millipede guide](https://github.com/satvik007/millipede/tree/main/docs/guide) for fingerprint consistency, supported integration points, and limitations.

## License

Licensed under either **MIT OR Apache-2.0** at your option.

Unless you explicitly state otherwise, any contribution intentionally submitted for inclusion in this crate is dual-licensed as above, without any additional terms or conditions.
