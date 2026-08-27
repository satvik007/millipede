#![doc = include_str!("../README.md")]

mod browser_fingerprint;
mod header_generator;
mod identity_profile;

pub use browser_fingerprint::BrowserFingerprintGenerator;
pub use header_generator::{HeaderGenerator, HeaderProfile};
pub use identity_profile::{BrowserProfileInputs, BrowserViewport, IdentityProfile};
pub use millipede_core::session::{SessionId, SessionIdentity};

/// Commonly used fingerprint generation types.
pub mod prelude {
    pub use crate::{
        BrowserFingerprintGenerator, BrowserProfileInputs, BrowserViewport, HeaderGenerator,
        HeaderProfile, IdentityProfile, SessionId, SessionIdentity,
    };
}
