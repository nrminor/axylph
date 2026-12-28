use anyhow::{Context, Result, ensure};
use core::time::Duration;
use reqwest::{Certificate, redirect, retry};
use std::{env, fs};

pub fn verify_session() -> Result<()> {
    let requested = env::var("TRAITS_PROXY_SESSION")
        .context("set TRAITS_PROXY_SESSION and run through the Varlock proxy")?;

    let matches = ["__VARLOCK_PROXY_SESSION_ID", "__VARLOCK_PROXY_SESSION_UUID"]
        .into_iter()
        .flat_map(env::var)
        .any(|id| id == requested);

    let attached = !requested.trim().is_empty()
        && matches
        && env::var("__VARLOCK_PROXY_CHILD").as_deref() == Ok("1");

    ensure!(
        attached,
        "Varlock session mismatch; explicitly attach to the requested session"
    );

    Ok(())
}

pub fn client() -> Result<reqwest::Client> {
    let endpoint = env::var("HTTPS_PROXY").context("missing Varlock HTTPS proxy")?;
    let proxy = session::loopback(&endpoint)?;
    // Varlock provides the isolated session CA here; SSL_CERT_FILE also trusts public CAs.
    let certificate_path = env::var("NODE_EXTRA_CA_CERTS").context("missing Varlock CA path")?;
    let pem = fs::read(certificate_path).context("reading Varlock session CA")?;

    let http = reqwest::Client::builder()
        .https_only(true)
        .no_proxy()
        .proxy(proxy)
        .tls_built_in_root_certs(false)
        .add_root_certificate(Certificate::from_pem(&pem)?)
        .redirect(redirect::Policy::none())
        .retry(retry::never())
        .timeout(Duration::from_secs(90))
        .build()?;

    Ok(http)
}

mod session {
    use anyhow::{Context, Result};
    use core::num::NonZeroU16;
    use reqwest::Proxy;

    pub(super) fn loopback(url: &str) -> Result<Proxy> {
        let port = url
            .strip_prefix("http://127.0.0.1:")
            .context("expected a loopback Varlock HTTPS proxy")?;

        let port: NonZeroU16 = port.parse().context("invalid loopback proxy port")?;
        let endpoint = format!("http://127.0.0.1:{port}");

        Ok(Proxy::https(endpoint)?)
    }
}
