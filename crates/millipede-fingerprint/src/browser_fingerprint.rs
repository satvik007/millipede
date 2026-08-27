use millipede_core::session::SessionIdentity;

use crate::{HeaderGenerator, HeaderProfile, IdentityProfile, identity_profile};

/// Deterministic header and browser-input profiles for HTTP/browser consistency.
///
/// The legacy seed API still returns only [`HeaderProfile`]. [`Self::generate_for_identity`]
/// additionally returns explicit browser inputs and a stable future transport-profile key. The
/// generator does not itself patch navigator, canvas, or WebGL properties and makes no TLS
/// (JA3/JA4) fingerprinting claim.
#[derive(Debug, Clone, Default)]
pub struct BrowserFingerprintGenerator {
    headers: HeaderGenerator,
}

impl BrowserFingerprintGenerator {
    /// Creates a generator backed by the bundled browser header profiles.
    pub fn new() -> Self {
        Self::default()
    }

    /// Generates the header profile selected deterministically by `seed`.
    pub fn generate(&self, seed: &str) -> HeaderProfile {
        self.headers.generate(seed)
    }

    /// Generates coherent HTTP, browser, and transport inputs for `identity`.
    pub fn generate_for_identity(&self, identity: &SessionIdentity) -> IdentityProfile {
        identity_profile::from_header_profile(
            identity,
            self.headers.generate_for_identity(identity),
        )
    }
}

#[cfg(test)]
mod tests {
    use millipede_core::session::{SessionId, SessionIdentity};

    use crate::HeaderGenerator;

    use super::BrowserFingerprintGenerator;

    #[test]
    fn generate_delegates_deterministically() {
        let seed = "session-A";

        assert_eq!(
            BrowserFingerprintGenerator::new().generate(seed),
            HeaderGenerator::new().generate(seed)
        );
    }

    #[test]
    fn identity_profile_is_stable_and_cross_layer_consistent() {
        let identity = SessionIdentity::from_id(SessionId::from("session-restored".to_owned()));
        let restored = SessionIdentity::from_id(identity.id().clone());

        let first = BrowserFingerprintGenerator::new().generate_for_identity(&identity);
        let second = BrowserFingerprintGenerator::new().generate_for_identity(&restored);

        assert_eq!(first, second);
        assert_eq!(first.browser.user_agent, first.header_profile.user_agent);
        assert_eq!(
            first.transport_profile_key,
            identity.transport_profile_key()
        );
        assert!(!first.browser.locale.is_empty());
        assert!(!first.browser.timezone.is_empty());
        assert!(first.browser.viewport.width > 0);
        assert!(first.browser.viewport.height > 0);
    }
}
