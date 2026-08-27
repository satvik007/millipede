//! Chromiumoxide browser provider lifecycle.

use std::time::Duration;

use async_trait::async_trait;
use chromiumoxide::{Browser, BrowserConfig};
use futures_util::StreamExt;
use millipede_browser::{BrowserError, BrowserProvider, LaunchContext};
use millipede_core::proxy::ProxyInfo;

use crate::{ChromiumLaunchOptions, ChromiumPage};

struct PreparedLaunchProxy {
    argument: String,
    authenticated: bool,
}

fn prepare_launch_proxy(proxy: &ProxyInfo) -> Result<PreparedLaunchProxy, BrowserError> {
    let mut sanitized = proxy.url.clone();
    sanitized.set_username("").map_err(|()| {
        BrowserError::Launch(anyhow::anyhow!(
            "configured proxy URL cannot be sanitized for Chromium"
        ))
    })?;
    sanitized.set_password(None).map_err(|()| {
        BrowserError::Launch(anyhow::anyhow!(
            "configured proxy URL cannot be sanitized for Chromium"
        ))
    })?;
    Ok(PreparedLaunchProxy {
        argument: format!("--proxy-server={sanitized}"),
        authenticated: proxy.username.is_some() || proxy.password.is_some(),
    })
}

fn page_was_already_closed(error: &chromiumoxide::error::CdpError) -> bool {
    if matches!(
        error,
        chromiumoxide::error::CdpError::ChannelSendError(_)
            | chromiumoxide::error::CdpError::NoResponse
            | chromiumoxide::error::CdpError::NotFound
    ) {
        return true;
    }
    let message = error.to_string().to_ascii_lowercase();
    message.contains("no target")
        || message.contains("target closed")
        || message.contains("target not found")
}

/// A launched Chromium process and its CDP event driver.
///
/// Millipede runs browsers headlessly in its tests and CI. Explicit close-and-wait is the normal
/// shutdown path; chromiumoxide's verified kill-on-drop behavior remains a last resort.
pub struct ChromiumBrowser {
    browser: Browser,
    handler_task: tokio::task::JoinHandle<()>,
    _profile_dir: Option<tempfile::TempDir>,
}

/// Chromium CDP provider backed by chromiumoxide.
#[derive(Debug, Default, Clone)]
pub struct ChromiumoxideProvider;

#[async_trait]
impl BrowserProvider for ChromiumoxideProvider {
    type Browser = ChromiumBrowser;
    type Page = ChromiumPage;
    type LaunchOptions = ChromiumLaunchOptions;

    async fn launch(
        &self,
        opts: Self::LaunchOptions,
        ctx: &LaunchContext,
    ) -> Result<Self::Browser, BrowserError> {
        ctx.ensure_proxy_args_preserve_selection(opts.additional_args())?;
        let prepared_proxy = ctx.proxy.as_ref().map(prepare_launch_proxy).transpose()?;
        if prepared_proxy
            .as_ref()
            .is_some_and(|proxy| proxy.authenticated)
        {
            return Err(BrowserError::Launch(anyhow::anyhow!(
                "authenticated proxies are not supported by the Chromiumoxide provider"
            )));
        }
        let executable = opts
            .executable_path()
            .map(ToOwned::to_owned)
            .or_else(crate::discovery::find_browser)
            .ok_or_else(|| BrowserError::BrowserNotFound {
                hint: "set MILLIPEDE_CHROME or install Google Chrome/Chromium".to_owned(),
            })?;

        let (profile_dir, user_data_dir) = if let Some(path) = opts.profile_path() {
            (None, path.to_owned())
        } else {
            let directory = tempfile::Builder::new()
                .prefix("millipede-cdp-profile")
                .tempdir()
                .map_err(|error| BrowserError::Launch(anyhow::Error::new(error)))?;
            let path = directory.path().to_owned();
            (Some(directory), path)
        };

        let mut builder = BrowserConfig::builder()
            .chrome_executable(executable)
            .user_data_dir(user_data_dir)
            .launch_timeout(opts.browser_launch_timeout())
            .request_timeout(opts.cdp_request_timeout());
        if !opts.is_headless() {
            builder = builder.with_head();
        }
        if let Some((width, height)) = opts.viewport() {
            builder = builder.window_size(width, height);
        }
        if let Some(proxy) = prepared_proxy {
            builder = builder.arg(proxy.argument);
        }
        for argument in opts.additional_args().iter().chain(&ctx.extra_args) {
            builder = builder.arg(argument.clone());
        }

        let config = builder
            .build()
            .map_err(|error| BrowserError::Launch(anyhow::anyhow!(error)))?;
        let (browser, mut handler) = Browser::launch(config)
            .await
            .map_err(|error| BrowserError::Launch(anyhow::Error::new(error)))?;
        let handler_task = tokio::spawn(async move {
            while let Some(event) = handler.next().await {
                if event.is_err() {
                    tracing::debug!(?event, "cdp handler event error");
                }
            }
        });

        Ok(ChromiumBrowser {
            browser,
            handler_task,
            _profile_dir: profile_dir,
        })
    }

    async fn new_page(&self, browser: &Self::Browser) -> Result<Self::Page, BrowserError> {
        let page = browser
            .browser
            .new_page("about:blank")
            .await
            .map_err(|error| BrowserError::PageCreate(anyhow::Error::new(error)))?;
        Ok(ChromiumPage::new(page))
    }

    async fn close_page(&self, page: Self::Page) -> Result<(), BrowserError> {
        match page.into_inner().close().await {
            Ok(()) => Ok(()),
            Err(error) if page_was_already_closed(&error) => Ok(()),
            Err(error) => Err(BrowserError::Protocol(anyhow::Error::new(error))),
        }
    }

    async fn close_browser(&self, mut browser: Self::Browser) -> Result<(), BrowserError> {
        let close_error = browser
            .browser
            .close()
            .await
            .err()
            .map(|error| BrowserError::Protocol(anyhow::Error::new(error)));

        if let Err(error) = browser.browser.wait().await {
            tracing::debug!(?error, "failed to wait for Chromium child process");
        }

        let mut handler_task = browser.handler_task;
        if tokio::time::timeout(Duration::from_secs(5), &mut handler_task)
            .await
            .is_err()
        {
            handler_task.abort();
            let _ = handler_task.await;
        }

        if let Some(error) = close_error {
            Err(error)
        } else {
            Ok(())
        }
    }
}

#[cfg(test)]
mod tests {
    use millipede_browser::{BrowserPool, BrowserPoolOptions, PageOptions};
    use millipede_core::proxy::{ProxyConfiguration, ProxyInfo};

    use super::*;

    #[test]
    fn authenticated_proxy_is_sanitized_before_it_can_reach_argv() {
        let proxy = ProxyInfo::from_url(
            url::Url::parse("http://proxy%2Duser:p%40ssword@proxy.example:8080").unwrap(),
        );

        let prepared = prepare_launch_proxy(&proxy).unwrap();

        assert_eq!(
            prepared.argument,
            "--proxy-server=http://proxy.example:8080/"
        );
        assert!(!prepared.argument.contains("proxy%2Duser"));
        assert!(!prepared.argument.contains("p%40ssword"));
        assert!(prepared.authenticated);
    }

    #[test]
    fn password_without_username_is_still_authenticated_and_sanitized() {
        let proxy =
            ProxyInfo::from_url(url::Url::parse("http://:only-secret@proxy.example:8080").unwrap());

        let prepared = prepare_launch_proxy(&proxy).unwrap();

        assert_eq!(
            prepared.argument,
            "--proxy-server=http://proxy.example:8080/"
        );
        assert!(!prepared.argument.contains("only-secret"));
        assert!(prepared.authenticated);
    }

    #[test]
    fn unauthenticated_proxy_is_prepared_for_chromium_argv() {
        let proxy = ProxyInfo::from_url(
            url::Url::parse("http://proxy.example:8080").expect("proxy URL must parse"),
        );

        let prepared = prepare_launch_proxy(&proxy).unwrap();

        assert_eq!(
            prepared.argument,
            "--proxy-server=http://proxy.example:8080/"
        );
        assert!(!prepared.authenticated);
    }

    #[tokio::test]
    async fn authenticated_proxy_is_rejected_before_browser_discovery_without_secret_leakage() {
        let secret = "never-log-this-secret";
        let proxy = ProxyInfo::from_url(
            url::Url::parse(&format!(
                "http://encoded%2Duser:{secret}@proxy.example:8080"
            ))
            .unwrap(),
        );
        let context = LaunchContext::new().proxy(proxy);

        let error = match ChromiumoxideProvider
            .launch(ChromiumLaunchOptions::default(), &context)
            .await
        {
            Ok(_) => panic!("authenticated proxy must be rejected"),
            Err(error) => error,
        };
        let message = error.to_string();

        assert!(matches!(error, BrowserError::Launch(_)));
        assert!(message.contains("authenticated proxies are not supported"));
        assert!(!message.contains(secret));
        assert!(!message.contains("encoded%2Duser"));
    }

    #[tokio::test]
    async fn managed_proxy_rejects_conflicting_native_chromium_args_before_discovery() {
        for argument in [
            "--proxy-server=http://override.example:9000",
            "--no-proxy-server",
        ] {
            let proxy = url::Url::parse("http://managed.example:8080").unwrap();
            let options = BrowserPoolOptions::new()
                .with_launch_options(ChromiumLaunchOptions::default().with_arg(argument))
                .with_proxy(Some(ProxyConfiguration::round_robin([proxy])));
            let pool = BrowserPool::new(ChromiumoxideProvider, options);

            let error = pool.new_page(PageOptions::new()).await.unwrap_err();
            assert!(matches!(&error, BrowserError::Launch(_)));
            assert!(error.to_string().contains("managed proxy selection"));
            pool.shutdown().await.unwrap();
        }
    }
}
