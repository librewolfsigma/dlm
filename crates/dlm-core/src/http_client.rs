//! Shared reqwest client builder + manual redirect follower that strips
//! credentials across origin boundaries (scheme, host, or port changes).

use std::time::Duration;

use crate::config::EngineConfig;
use crate::error::CoreError;
use dlm_proto::HeaderEntry;
use reqwest::header::{
    ACCEPT_ENCODING, AUTHORIZATION, COOKIE, HeaderMap, HeaderName, HeaderValue, LOCATION,
    PROXY_AUTHORIZATION, REFERER, USER_AGENT,
};
use reqwest::{Client, Method, Response, StatusCode};
use url::Url;

#[derive(Debug, Clone)]
pub struct HttpClient {
    /// Default client: protocol negotiated per connection (HTTP/1.1 + HTTP/2).
    inner: Client,
    /// HTTP/1.1-only client so every range worker owns one TCP socket
    /// (IDM-style multi-socket segmented downloads).
    inner_h1: Client,
    max_redirects: usize,
    default_user_agent: String,
    /// Cap on waiting for HTTP response headers after the request is sent.
    /// `reqwest`'s `connect_timeout` only covers the TCP/TLS handshake, so a
    /// server that accepts the socket and then never answers would otherwise
    /// hang every probe and segment request forever (B8).
    header_timeout: Duration,
}

#[derive(Debug)]
pub struct RedirectedResponse {
    pub final_url: Url,
    pub response: Response,
}

impl HttpClient {
    pub fn new(config: &EngineConfig) -> Result<Self, CoreError> {
        let apply_proxy =
            |mut b: reqwest::ClientBuilder| -> Result<reqwest::ClientBuilder, CoreError> {
                match config.proxy.mode {
                    dlm_proto::settings::ProxyMode::None => {
                        b = b.no_proxy();
                    }
                    // Keep reqwest's default system/environment proxy detection.
                    dlm_proto::settings::ProxyMode::System => {}
                    dlm_proto::settings::ProxyMode::Http
                    | dlm_proto::settings::ProxyMode::Socks5 => {
                        let url = config
                            .proxy
                            .endpoint_url()
                            .map_err(|e| CoreError::InvalidUrl(e.to_owned()))?
                            .ok_or_else(|| {
                                CoreError::InvalidUrl("missing proxy endpoint".to_owned())
                            })?;
                        let mut p = reqwest::Proxy::all(&url)
                            .map_err(|e| CoreError::InvalidUrl(format!("bad proxy URL: {e}")))?;
                        if let Some(user) =
                            config.proxy.username.as_deref().filter(|s| !s.is_empty())
                        {
                            let pass = config.proxy.password.as_deref().unwrap_or("");
                            p = p.basic_auth(user, pass);
                        }
                        let bypass = config.proxy.bypass_hosts.trim();
                        if !bypass.is_empty() {
                            p = p.no_proxy(reqwest::NoProxy::from_string(bypass));
                        }
                        b = b.no_proxy().proxy(p);
                    }
                }
                Ok(b)
            };
        let builder = || {
            apply_proxy(
                Client::builder()
                    .connect_timeout(config.connect_timeout)
                    .redirect(reqwest::redirect::Policy::none())
                    .tcp_nodelay(true)
                    .pool_max_idle_per_host(32),
            )
        };
        let inner = builder()?
            .build()
            .map_err(|e| CoreError::Network(format!("failed to build HTTP client: {e}")))?;
        let inner_h1 = builder()?
            .http1_only()
            .build()
            .map_err(|e| CoreError::Network(format!("failed to build HTTP/1.1 client: {e}")))?;
        Ok(Self {
            inner,
            inner_h1,
            max_redirects: config.max_redirects,
            default_user_agent: config.default_user_agent.clone(),
            header_timeout: config.connect_timeout,
        })
    }

    pub fn validate_url(raw: &str) -> Result<Url, CoreError> {
        let url = Url::parse(raw.trim()).map_err(|e| CoreError::InvalidUrl(e.to_string()))?;
        match url.scheme() {
            "http" | "https" => {}
            other => return Err(CoreError::UnsupportedScheme(other.to_owned())),
        }
        if url.host_str().is_none() {
            return Err(CoreError::InvalidUrl("missing host".to_owned()));
        }
        Ok(url)
    }

    pub fn build_headers(
        &self,
        referer: Option<&str>,
        user_agent: Option<&str>,
        custom: &[HeaderEntry],
    ) -> HeaderMap {
        let mut map = HeaderMap::new();
        // Force identity encoding so byte offsets always equal file offsets.
        map.insert(ACCEPT_ENCODING, HeaderValue::from_static("identity"));

        let ua = user_agent
            .filter(|s| !s.trim().is_empty())
            .unwrap_or(&self.default_user_agent);
        if let Ok(v) = HeaderValue::from_str(ua) {
            map.insert(USER_AGENT, v);
        }
        if let Some(r) = referer.filter(|s| !s.trim().is_empty())
            && let Ok(v) = HeaderValue::from_str(r)
        {
            map.insert(REFERER, v);
        }
        for entry in custom {
            if entry.value.contains(['\r', '\n']) {
                continue;
            }
            let Ok(name) = HeaderName::from_bytes(entry.name.trim().as_bytes()) else {
                continue;
            };
            // Never let caller override encoding/host/framing headers dangerously.
            if matches!(
                name.as_str(),
                "accept-encoding" | "host" | "content-length" | "transfer-encoding" | "range"
            ) {
                continue;
            }
            if let Ok(val) = HeaderValue::from_str(&entry.value) {
                map.insert(name, val);
            }
        }
        map
    }

    /// Executes an HTTP request, following redirects manually and stripping
    /// sensitive headers whenever `(scheme, host, port)` changes.
    pub async fn send_following_redirects(
        &self,
        method: Method,
        initial_url: Url,
        base_headers: &HeaderMap,
        extra_headers: &HeaderMap,
    ) -> Result<RedirectedResponse, CoreError> {
        self.send_following_redirects_for(false, method, initial_url, base_headers, extra_headers)
            .await
    }

    /// Same as [`HttpClient::send_following_redirects`] but on the forced
    /// HTTP/1.1-only client when `force_http1` is set (segment workers).
    pub async fn send_following_redirects_for(
        &self,
        force_http1: bool,
        method: Method,
        initial_url: Url,
        base_headers: &HeaderMap,
        extra_headers: &HeaderMap,
    ) -> Result<RedirectedResponse, CoreError> {
        let client = if force_http1 {
            &self.inner_h1
        } else {
            &self.inner
        };
        let mut current_url = initial_url;
        let mut headers = base_headers.clone();
        for (k, v) in extra_headers {
            headers.insert(k.clone(), v.clone());
        }

        for _ in 0..=self.max_redirects {
            let resp = tokio::time::timeout(
                self.header_timeout,
                client
                    .request(method.clone(), current_url.clone())
                    .headers(headers.clone())
                    .send(),
            )
            .await
            .map_err(|_| CoreError::Timeout)?
            .map_err(|e| map_reqwest_err(&e))?;

            let status = resp.status();
            if is_redirect(status) {
                let Some(loc) = resp.headers().get(LOCATION).and_then(|v| v.to_str().ok()) else {
                    return Ok(RedirectedResponse {
                        final_url: current_url,
                        response: resp,
                    });
                };
                let next_url = current_url
                    .join(loc.trim())
                    .map_err(|e| CoreError::InvalidUrl(format!("bad redirect Location: {e}")))?;
                match next_url.scheme() {
                    "http" | "https" => {}
                    other => return Err(CoreError::UnsupportedScheme(other.to_owned())),
                }
                if !same_origin_safe(&current_url, &next_url) {
                    headers.remove(COOKIE);
                    headers.remove(AUTHORIZATION);
                    headers.remove(PROXY_AUTHORIZATION);
                    // strict-origin-when-cross-origin: some CDNs legitimately
                    // check hotlink origin, so keep the bare origin but strip
                    // the path and query of the Referer.
                    if let Some(ref_val) = headers
                        .get(REFERER)
                        .and_then(|v| v.to_str().ok())
                        .map(ToOwned::to_owned)
                        && let Ok(ref_url) = Url::parse(&ref_val)
                        && let Some(host) = ref_url.host_str()
                    {
                        let origin_only = match ref_url.port() {
                            Some(p) => format!("{}://{host}:{p}/", ref_url.scheme()),
                            None => format!("{}://{host}/", ref_url.scheme()),
                        };
                        if let Ok(hv) = HeaderValue::from_str(&origin_only) {
                            headers.insert(REFERER, hv);
                        }
                    }
                }
                current_url = next_url;
                continue;
            }

            return Ok(RedirectedResponse {
                final_url: current_url,
                response: resp,
            });
        }

        Err(CoreError::TooManyRedirects(self.max_redirects))
    }
}

/// Safe origin comparison without calling `Url::origin()` (avoids RUSTSEC-2026-0592).
fn same_origin_safe(a: &Url, b: &Url) -> bool {
    a.scheme() == b.scheme()
        && a.host_str() == b.host_str()
        && a.port_or_known_default() == b.port_or_known_default()
}

const fn is_redirect(status: StatusCode) -> bool {
    matches!(
        status,
        StatusCode::MOVED_PERMANENTLY
            | StatusCode::FOUND
            | StatusCode::SEE_OTHER
            | StatusCode::TEMPORARY_REDIRECT
            | StatusCode::PERMANENT_REDIRECT
    )
}

pub fn map_reqwest_err(err: &reqwest::Error) -> CoreError {
    if err.is_timeout() {
        CoreError::Timeout
    } else {
        CoreError::Network(err.to_string())
    }
}

/// Strips sensitive headers before persisting or logging.
pub fn redact_header_name(name: &str) -> bool {
    matches!(
        name.to_ascii_lowercase().as_str(),
        "cookie" | "authorization" | "proxy-authorization" | "set-cookie"
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::net::TcpListener;

    #[tokio::test]
    async fn silent_server_after_tcp_accept_times_out() -> Result<(), Box<dyn std::error::Error>> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let addr = listener.local_addr()?;
        let srv = tokio::spawn(async move {
            if let Ok((_sock, _)) = listener.accept().await {
                tokio::time::sleep(Duration::from_secs(5)).await;
            }
        });

        let cfg = EngineConfig {
            connect_timeout: Duration::from_millis(150),
            ..EngineConfig::default()
        };
        let client = HttpClient::new(&cfg)?;
        let url = HttpClient::validate_url(&format!("http://{addr}/hang"))?;
        let res = client
            .send_following_redirects(Method::GET, url, &HeaderMap::new(), &HeaderMap::new())
            .await;
        srv.abort();
        assert!(matches!(res, Err(CoreError::Timeout)));
        Ok(())
    }
}
