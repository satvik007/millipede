use millipede_core::session::SessionIdentity;

use crate::HeaderProfile;

/// Browser viewport dimensions selected as part of a coherent identity profile.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct BrowserViewport {
    /// CSS viewport width in pixels.
    pub width: u32,
    /// CSS viewport height in pixels.
    pub height: u32,
}

/// Explicit browser-context inputs paired with an HTTP header profile.
///
/// These values are configuration inputs for a browser provider. Generating them does not by
/// itself patch JavaScript-visible APIs or claim canvas, WebGL, or TLS impersonation.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct BrowserProfileInputs {
    /// User agent shared with the HTTP [`HeaderProfile`].
    pub user_agent: String,
    /// Client platform, such as `Windows`, `macOS`, `Linux`, or `Android`.
    pub platform: String,
    /// Whether the selected profile represents a mobile browser.
    pub mobile: bool,
    /// Primary browser locale derived from `Accept-Language`.
    pub locale: String,
    /// IANA timezone paired deterministically with the locale and session identity.
    pub timezone: String,
    /// Deterministic viewport appropriate for the mobile/desktop profile class.
    pub viewport: BrowserViewport,
}

/// Coherent HTTP, browser, and future transport inputs for one [`SessionIdentity`].
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct IdentityProfile {
    /// Existing ordered HTTP header profile selected for the identity.
    pub header_profile: HeaderProfile,
    /// Browser initialization inputs consistent with the header profile.
    pub browser: BrowserProfileInputs,
    /// Stable key reserved for selecting a transport-emulation profile.
    pub transport_profile_key: String,
}

pub(crate) fn from_header_profile(
    identity: &SessionIdentity,
    header_profile: HeaderProfile,
) -> IdentityProfile {
    let user_agent = header_profile.user_agent.clone();
    let platform = header_value(&header_profile, "Sec-Ch-Ua-Platform")
        .map(|value| value.trim_matches('"').to_owned())
        .filter(|value| !value.is_empty())
        .unwrap_or_else(|| platform_from_user_agent(&user_agent).to_owned());
    let mobile = header_value(&header_profile, "Sec-Ch-Ua-Mobile").map_or_else(
        || user_agent.contains("Mobile") || user_agent.contains("Android"),
        |value| value.trim() == "?1",
    );
    let locale = header_value(&header_profile, "Accept-Language")
        .and_then(primary_locale)
        .unwrap_or("en-US")
        .to_owned();
    let timezone = timezone_for(&locale, identity.fingerprint_seed()).to_owned();
    let viewport = viewport_for(mobile, identity.fingerprint_seed());

    IdentityProfile {
        header_profile,
        browser: BrowserProfileInputs {
            user_agent,
            platform,
            mobile,
            locale,
            timezone,
            viewport,
        },
        transport_profile_key: identity.transport_profile_key().to_owned(),
    }
}

fn header_value<'a>(profile: &'a HeaderProfile, name: &str) -> Option<&'a str> {
    profile
        .headers
        .iter()
        .find(|(candidate, _)| candidate.eq_ignore_ascii_case(name))
        .map(|(_, value)| value.as_str())
}

fn primary_locale(value: &str) -> Option<&str> {
    value
        .split(',')
        .next()
        .and_then(|value| value.split(';').next())
        .map(str::trim)
        .filter(|value| !value.is_empty())
}

fn platform_from_user_agent(user_agent: &str) -> &'static str {
    if user_agent.contains("Android") {
        "Android"
    } else if user_agent.contains("Windows") {
        "Windows"
    } else if user_agent.contains("Macintosh") {
        "macOS"
    } else if user_agent.contains("Linux") {
        "Linux"
    } else {
        "Unknown"
    }
}

fn timezone_for(locale: &str, seed: &str) -> &'static str {
    const US_TIMEZONES: &[&str] = &[
        "America/New_York",
        "America/Chicago",
        "America/Denver",
        "America/Los_Angeles",
    ];

    if locale.eq_ignore_ascii_case("en-US") {
        US_TIMEZONES[stable_index(seed, "timezone", US_TIMEZONES.len())]
    } else if locale.eq_ignore_ascii_case("en-GB") {
        "Europe/London"
    } else if locale.starts_with("de") {
        "Europe/Berlin"
    } else if locale.starts_with("fr") {
        "Europe/Paris"
    } else if locale.starts_with("ja") {
        "Asia/Tokyo"
    } else {
        "UTC"
    }
}

fn viewport_for(mobile: bool, seed: &str) -> BrowserViewport {
    const MOBILE: &[BrowserViewport] = &[
        BrowserViewport {
            width: 390,
            height: 844,
        },
        BrowserViewport {
            width: 393,
            height: 873,
        },
        BrowserViewport {
            width: 412,
            height: 915,
        },
    ];
    const DESKTOP: &[BrowserViewport] = &[
        BrowserViewport {
            width: 1_365,
            height: 768,
        },
        BrowserViewport {
            width: 1_440,
            height: 900,
        },
        BrowserViewport {
            width: 1_536,
            height: 864,
        },
    ];

    let candidates = if mobile { MOBILE } else { DESKTOP };
    candidates[stable_index(seed, "viewport", candidates.len())]
}

/// Stable FNV-1a selection for identity inputs.
fn stable_index(seed: &str, namespace: &str, len: usize) -> usize {
    let mut hash = 0xcbf29ce484222325_u64;
    for byte in namespace.bytes().chain([0]).chain(seed.bytes()) {
        hash ^= u64::from(byte);
        hash = hash.wrapping_mul(0x100000001b3);
    }
    (hash % len as u64) as usize
}

#[cfg(test)]
mod tests {
    use millipede_core::session::{SessionId, SessionIdentity};

    use super::*;

    fn identity(value: &str) -> SessionIdentity {
        SessionIdentity::from_id(SessionId::from(value.to_owned()))
    }

    #[test]
    fn chromium_hints_feed_matching_browser_inputs() {
        let identity = identity("session-mobile");
        let headers = HeaderProfile {
            user_agent: "Mozilla/5.0 (Linux; Android 15) Mobile".to_owned(),
            headers: vec![
                ("Accept-Language".to_owned(), "en-US,en;q=0.9".to_owned()),
                ("Sec-Ch-Ua-Platform".to_owned(), "\"Android\"".to_owned()),
                ("Sec-Ch-Ua-Mobile".to_owned(), "?1".to_owned()),
            ],
        };

        let profile = from_header_profile(&identity, headers.clone());

        assert_eq!(profile.header_profile, headers);
        assert_eq!(
            profile.browser.user_agent,
            profile.header_profile.user_agent
        );
        assert_eq!(profile.browser.platform, "Android");
        assert!(profile.browser.mobile);
        assert_eq!(profile.browser.locale, "en-US");
        assert_eq!(profile.browser.timezone, "America/Los_Angeles");
        assert_eq!(
            profile.browser.viewport,
            BrowserViewport {
                width: 390,
                height: 844,
            }
        );
        assert_eq!(
            profile.transport_profile_key,
            identity.transport_profile_key()
        );
    }

    #[test]
    fn user_agent_fallbacks_cover_profiles_without_client_hints() {
        let identity = identity("session-firefox");
        let headers = HeaderProfile {
            user_agent:
                "Mozilla/5.0 (Macintosh; Intel Mac OS X 10.15; rv:133.0) Gecko/20100101 Firefox/133.0"
                    .to_owned(),
            headers: vec![("Accept-Language".to_owned(), "en-GB,en;q=0.5".to_owned())],
        };

        let profile = from_header_profile(&identity, headers);

        assert_eq!(profile.browser.platform, "macOS");
        assert!(!profile.browser.mobile);
        assert_eq!(profile.browser.locale, "en-GB");
        assert_eq!(profile.browser.timezone, "Europe/London");
        assert!(profile.browser.viewport.width > profile.browser.viewport.height);
    }
}
