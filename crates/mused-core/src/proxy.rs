//! HTTP `CONNECT` proxy support for the gateway WebSocket, which (unlike `reqwest`) has none of its own.

use base64::Engine as _;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use url::Url;

use crate::config::EnvMap;
use crate::error::MusedError;

const MAX_CONNECT_RESPONSE: usize = 16 * 1024;

fn env_value(env: Option<&EnvMap>, names: &[&str]) -> Option<String> {
    names.iter().find_map(|name| {
        let raw = match env {
            Some(map) => map.get(*name).cloned(),
            None => std::env::var(name).ok(),
        }?;
        let trimmed = raw.trim().to_string();
        (!trimmed.is_empty()).then_some(trimmed)
    })
}

/// Return `true` if `host` is listed in a `NO_PROXY` value (`*`, exact hosts, or domain suffixes).
fn bypasses_proxy(host: &str, no_proxy: &str) -> bool {
    no_proxy
        .split(',')
        .map(|entry| entry.trim().trim_start_matches('.').to_ascii_lowercase())
        .filter(|entry| !entry.is_empty())
        .any(|entry| entry == "*" || host == entry || host.ends_with(&format!(".{entry}")))
}

/// Resolve the `http://` proxy to reach `target` through, from `HTTPS_PROXY` / `ALL_PROXY` and `NO_PROXY`.
/// Plain `ws://` targets and loopback hosts are always reached directly, as is
/// everything when the proxy is of a kind this cannot speak to (e.g. `socks5://`).
pub fn proxy_for(target: &Url, env: Option<&EnvMap>) -> Result<Option<Url>, MusedError> {
    let host = target.host_str().unwrap_or("").to_ascii_lowercase();
    if target.scheme() != "wss" || matches!(host.as_str(), "" | "localhost" | "127.0.0.1" | "[::1]")
    {
        return Ok(None);
    }
    if env_value(env, &["NO_PROXY", "no_proxy"]).is_some_and(|list| bypasses_proxy(&host, &list)) {
        return Ok(None);
    }
    let Some(raw) = env_value(
        env,
        &["HTTPS_PROXY", "https_proxy", "ALL_PROXY", "all_proxy"],
    ) else {
        return Ok(None);
    };
    let full = if raw.contains("://") {
        raw
    } else {
        format!("http://{raw}")
    };
    // The value may hold a password, so it is never echoed.
    let proxy = match Url::parse(&full) {
        Ok(proxy) => proxy,
        // As `reqwest` does for `muse.ai`.
        Err(url::ParseError::EmptyHost) => {
            tracing::warn!("the configured proxy has no address; connecting directly");
            return Ok(None);
        }
        Err(_) => {
            return Err(MusedError::Config(
                "the configured proxy is not a valid URL".into(),
            ))
        }
    };
    if proxy.scheme() != "http" || proxy.host_str().is_none() {
        tracing::warn!(
            "'{}' proxies are not supported for the Muse gateway; connecting directly (set HTTPS_PROXY to an http:// proxy)",
            proxy.scheme()
        );
        return Ok(None);
    }
    Ok(Some(proxy))
}

/// Open a TCP tunnel to `target` through `proxy`. TLS is negotiated with the target afterwards.
pub async fn connect_through(proxy: &Url, target: &Url) -> Result<TcpStream, MusedError> {
    let failed =
        |what: String| MusedError::gateway_text(-1, format!("proxy connection failed: {what}"));
    let host = proxy.host_str().unwrap_or("").trim_matches(['[', ']']);
    let port = proxy.port_or_known_default().unwrap_or(80);
    let authority = format!(
        "{}:{}",
        target.host_str().unwrap_or(""),
        target.port_or_known_default().unwrap_or(443)
    );

    let mut stream = TcpStream::connect((host, port))
        .await
        .map_err(|e| failed(e.to_string()))?;
    let mut request = format!("CONNECT {authority} HTTP/1.1\r\nHost: {authority}\r\n");
    if !proxy.username().is_empty() || proxy.password().is_some() {
        let decode = |part: &str| {
            url::form_urlencoded::parse(
                format!("v={}", part.replace('+', "%2B").replace('&', "%26")).as_bytes(),
            )
            .next()
            .map(|(_, v)| v.into_owned())
            .unwrap_or_default()
        };
        let credentials = format!(
            "{}:{}",
            decode(proxy.username()),
            decode(proxy.password().unwrap_or(""))
        );
        request.push_str(&format!(
            "Proxy-Authorization: Basic {}\r\n",
            base64::engine::general_purpose::STANDARD.encode(credentials)
        ));
    }
    request.push_str("\r\n");
    stream
        .write_all(request.as_bytes())
        .await
        .map_err(|e| failed(e.to_string()))?;

    // Byte by byte: whatever follows the blank line belongs to the tunnel.
    let mut response = Vec::new();
    while !response.ends_with(b"\r\n\r\n") {
        if response.len() >= MAX_CONNECT_RESPONSE {
            return Err(failed("response is too long".into()));
        }
        let byte = stream
            .read_u8()
            .await
            .map_err(|e| failed(format!("closed before answering ({e})")))?;
        response.push(byte);
    }
    let head = String::from_utf8_lossy(&response);
    let status = head.lines().next().unwrap_or("").to_string();
    if status.split_whitespace().nth(1) != Some("200") {
        return Err(failed(format!("proxy answered '{status}'")));
    }
    Ok(stream)
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::net::TcpListener;

    fn env(pairs: &[(&str, &str)]) -> EnvMap {
        pairs
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect()
    }

    fn resolved(target: &str, pairs: &[(&str, &str)]) -> Option<String> {
        proxy_for(&Url::parse(target).unwrap(), Some(&env(pairs)))
            .unwrap()
            .map(|u| u.to_string())
    }

    #[test]
    fn picks_the_proxy_for_the_target() {
        let gw = "wss://gw.example.com/v1/noise";
        let proxy = ("HTTPS_PROXY", "http://127.0.0.1:7897");
        assert_eq!(resolved(gw, &[]), None);
        assert_eq!(
            resolved(gw, &[proxy]).as_deref(),
            Some("http://127.0.0.1:7897/")
        );
        assert_eq!(
            resolved(gw, &[("all_proxy", "127.0.0.1:1")]).as_deref(),
            Some("http://127.0.0.1:1/")
        );
        assert_eq!(
            resolved(gw, &[proxy, ("ALL_PROXY", "socks5://127.0.0.1:7897")]).as_deref(),
            Some("http://127.0.0.1:7897/")
        );
        for list in [
            "*",
            "example.com",
            ".example.com",
            "localhost, gw.example.com",
        ] {
            assert_eq!(resolved(gw, &[proxy, ("NO_PROXY", list)]), None, "{list}");
        }
        assert!(resolved(gw, &[proxy, ("NO_PROXY", "ample.com,10.0.0.0/8")]).is_some());
        assert_eq!(resolved("ws://127.0.0.1:9/", &[proxy]), None);
        assert_eq!(resolved("wss://localhost/", &[proxy]), None);
    }

    #[test]
    fn goes_direct_past_a_proxy_it_cannot_speak_to_and_never_echoes_it() {
        let gw = "wss://gw.example.com/";
        assert_eq!(resolved(gw, &[("ALL_PROXY", "socks5://127.0.0.1:1")]), None);
        assert_eq!(
            resolved(gw, &[("HTTPS_PROXY", "https://127.0.0.1:1")]),
            None
        );
        assert_eq!(resolved(gw, &[("HTTPS_PROXY", "http://")]), None);
        let err = proxy_for(
            &Url::parse(gw).unwrap(),
            Some(&env(&[("HTTPS_PROXY", "http://me:secret@h:port")])),
        )
        .unwrap_err()
        .to_string();
        assert!(!err.contains("secret"), "{err}");
    }

    async fn fake_proxy(answer: &'static [u8]) -> (Url, tokio::task::JoinHandle<String>) {
        fake_proxy_for("me:p%40ss+1", answer).await
    }

    async fn fake_proxy_for(
        user: &str,
        answer: &'static [u8],
    ) -> (Url, tokio::task::JoinHandle<String>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{user}@{}", listener.local_addr().unwrap());
        let task = tokio::spawn(async move {
            let (mut s, _) = listener.accept().await.unwrap();
            let mut got = Vec::new();
            while !got.ends_with(b"\r\n\r\n") {
                got.push(s.read_u8().await.unwrap());
            }
            s.write_all(answer).await.unwrap();
            String::from_utf8(got).unwrap()
        });
        (Url::parse(&url).unwrap(), task)
    }

    #[tokio::test]
    async fn opens_a_tunnel_and_leaves_its_first_bytes_unread() {
        let (proxy, seen) = fake_proxy(b"HTTP/1.1 200 OK\r\nX: y\r\n\r\nhello").await;
        let target = Url::parse("wss://gw.example.com/v1/noise?auth_token=t").unwrap();
        let mut stream = connect_through(&proxy, &target).await.unwrap();
        let mut rest = String::new();
        stream.read_to_string(&mut rest).await.unwrap();
        assert_eq!(rest, "hello");
        assert_eq!(
            seen.await.unwrap(),
            "CONNECT gw.example.com:443 HTTP/1.1\r\nHost: gw.example.com:443\r\nProxy-Authorization: Basic bWU6cEBzcysx\r\n\r\n"
        );
    }

    #[tokio::test]
    async fn sends_a_password_that_has_no_username() {
        let (proxy, seen) = fake_proxy_for(":token", b"HTTP/1.1 200 OK\r\n\r\n").await;
        let target = Url::parse("wss://gw.example.com/").unwrap();
        connect_through(&proxy, &target).await.unwrap();
        let request = seen.await.unwrap();
        assert!(
            request.contains("Proxy-Authorization: Basic OnRva2Vu\r\n"),
            "{request}"
        );
    }

    #[tokio::test]
    async fn says_what_the_proxy_answered() {
        for answer in [&b"HTTP/1.1 407 Auth Required\r\n\r\n"[..], b"HTTP/1.1 200"] {
            let (proxy, _seen) = fake_proxy(answer).await;
            let target = Url::parse("wss://gw.example.com/").unwrap();
            let err = connect_through(&proxy, &target)
                .await
                .unwrap_err()
                .to_string();
            assert!(err.contains("proxy connection failed"), "{err}");
        }
    }
}
