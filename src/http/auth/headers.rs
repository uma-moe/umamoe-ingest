// Shared auth edge helpers; each service intentionally uses a subset.
#![allow(dead_code)]

use super::{
    AuthRequestContext, Credential, API_KEY_HEADER, API_TOKEN_HEADER, BROWSER_PROOF_COOKIE,
    BROWSER_PROOF_HEADER, BROWSER_PROOF_SOURCE_HEADER, BROWSER_PROOF_TTL_HEADER,
    BROWSER_WARMUP_COOKIE, COMPANION_TOKEN_HEADER,
};
use axum::http::{
    header::{self, SET_COOKIE},
    HeaderMap, HeaderName, HeaderValue, Method,
};
use reqwest::Url;

pub fn requestContext(headers: &HeaderMap, method: &Method, path: &str) -> AuthRequestContext {
    AuthRequestContext {
        method: method.as_str().to_string(),
        path: path.to_string(),
        origin: headerStr(headers, header::ORIGIN.as_str()).map(ToOwned::to_owned),
        referer: headerStr(headers, header::REFERER.as_str()).map(ToOwned::to_owned),
        host: browserContextHost(headers),
        client_ip: clientIp(headers).map(ToOwned::to_owned),
        user_agent: headerStr(headers, header::USER_AGENT.as_str()).map(ToOwned::to_owned),
        warmup_marker: cookieValue(headers, BROWSER_WARMUP_COOKIE).map(ToOwned::to_owned),
        record_usage: extractApiCredential(headers).map(|_| true),
    }
}

pub fn extractApiCredential(headers: &HeaderMap) -> Option<Credential<'_>> {
    headerStr(headers, API_KEY_HEADER)
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(|value| Credential::ApiCredential {
            header_name: API_KEY_HEADER,
            value,
        })
        .or_else(|| {
            headerStr(headers, API_TOKEN_HEADER)
                .map(str::trim)
                .filter(|value| !value.is_empty())
                .map(|value| Credential::ApiCredential {
                    header_name: API_TOKEN_HEADER,
                    value,
                })
        })
}

pub fn extractBearerToken(headers: &HeaderMap) -> Option<&str> {
    let value = headerStr(headers, header::AUTHORIZATION.as_str())?.trim();
    let (scheme, token) = value.split_once(' ')?;
    (scheme.eq_ignore_ascii_case("Bearer") && !token.trim().is_empty()).then_some(token.trim())
}

pub fn extractCompanionToken(headers: &HeaderMap) -> Option<&str> {
    headerStr(headers, COMPANION_TOKEN_HEADER)
        .map(str::trim)
        .filter(|value| !value.is_empty())
}

pub fn extractBrowserProof(headers: &HeaderMap) -> Option<&str> {
    headerStr(headers, BROWSER_PROOF_HEADER)
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .or_else(|| cookieValue(headers, BROWSER_PROOF_COOKIE))
}

pub fn forwardBrowserProofHeaders(source: &HeaderMap, target: &mut HeaderMap) {
    for value in source.get_all(SET_COOKIE).iter() {
        target.append(SET_COOKIE, value.clone());
    }

    for header_name in [
        BROWSER_PROOF_HEADER,
        BROWSER_PROOF_TTL_HEADER,
        BROWSER_PROOF_SOURCE_HEADER,
    ] {
        for value in source.get_all(header_name).iter() {
            target.append(header_name, value.clone());
        }
    }
}

pub fn collectBrowserProofHeaders(
    headers: &reqwest::header::HeaderMap,
) -> Vec<(HeaderName, HeaderValue)> {
    let mut forwarded = Vec::new();

    for value in headers.get_all(reqwest::header::SET_COOKIE).iter() {
        if let Ok(value) = HeaderValue::from_bytes(value.as_bytes()) {
            forwarded.push((header::SET_COOKIE, value));
        }
    }

    copyHeader(
        headers,
        reqwest::header::HeaderName::from_static("x-browser-proof"),
        HeaderName::from_static("x-browser-proof"),
        &mut forwarded,
    );
    copyHeader(
        headers,
        reqwest::header::HeaderName::from_static("x-browser-proof-ttl"),
        HeaderName::from_static("x-browser-proof-ttl"),
        &mut forwarded,
    );
    copyHeader(
        headers,
        reqwest::header::HeaderName::from_static("x-browser-proof-source"),
        HeaderName::from_static("x-browser-proof-source"),
        &mut forwarded,
    );

    forwarded
}

fn copyHeader(
    source: &reqwest::header::HeaderMap,
    source_name: reqwest::header::HeaderName,
    target_name: HeaderName,
    target: &mut Vec<(HeaderName, HeaderValue)>,
) {
    for value in source.get_all(source_name).iter() {
        if let Ok(value) = HeaderValue::from_bytes(value.as_bytes()) {
            target.push((target_name.clone(), value));
        }
    }
}

pub fn browserContextHost(headers: &HeaderMap) -> Option<String> {
    headerStr(headers, header::ORIGIN.as_str())
        .and_then(urlHost)
        .or_else(|| headerStr(headers, header::REFERER.as_str()).and_then(urlHost))
        .or_else(|| headerStr(headers, "X-Original-Host").and_then(publicHeaderHost))
        .or_else(|| headerStr(headers, "X-Forwarded-Host").and_then(publicHeaderHost))
        .or_else(|| headerStr(headers, header::HOST.as_str()).and_then(publicHeaderHost))
}

fn urlHost(value: &str) -> Option<String> {
    let parsed = Url::parse(value).ok()?;
    parsed.host_str().map(ToOwned::to_owned)
}

fn publicHeaderHost(value: &str) -> Option<String> {
    hostHeaderValue(value).filter(|host| !isInternalServiceHost(host))
}

fn hostHeaderValue(value: &str) -> Option<String> {
    let host = value.split(',').next()?.trim();
    if host.is_empty() {
        return None;
    }

    urlHost(host).or_else(|| urlHost(&format!("http://{}", host)))
}

fn isInternalServiceHost(host: &str) -> bool {
    let host = host
        .trim()
        .trim_matches(&['[', ']'][..])
        .to_ascii_lowercase();
    if host.is_empty() {
        return true;
    }

    if host == "host.docker.internal"
        || host == "redis"
        || host.starts_with("umamoe-")
        || host.ends_with(".docker.internal")
    {
        return true;
    }

    if let Ok(ip) = host.parse::<std::net::IpAddr>() {
        return ip.is_loopback()
            || ip.is_unspecified()
            || match ip {
                std::net::IpAddr::V4(ip) => ip.is_private() || ip.is_link_local(),
                std::net::IpAddr::V6(ip) => ip.is_unique_local() || ip.is_unicast_link_local(),
            };
    }

    !host.contains('.') && host != "localhost"
}

pub fn headerStr<'a>(headers: &'a HeaderMap, name: &str) -> Option<&'a str> {
    headers.get(name).and_then(|value| value.to_str().ok())
}

fn clientIp(headers: &HeaderMap) -> Option<&str> {
    headerStr(headers, "CF-Connecting-IP")
        .or_else(|| {
            headerStr(headers, "X-Forwarded-For")
                .and_then(|value| value.split(',').next())
                .map(str::trim)
                .filter(|value| !value.is_empty())
        })
        .or_else(|| headerStr(headers, "X-Real-IP"))
        .or_else(|| forwardedFor(headers))
}

fn forwardedFor(headers: &HeaderMap) -> Option<&str> {
    let forwarded = headerStr(headers, "Forwarded")?;
    forwarded.split(';').find_map(|part| {
        let (key, value) = part.split_once('=')?;
        key.trim()
            .eq_ignore_ascii_case("for")
            .then_some(value.trim().trim_matches('"'))
            .filter(|value| !value.is_empty())
    })
}

fn cookieValue<'a>(headers: &'a HeaderMap, name: &str) -> Option<&'a str> {
    let cookie = headerStr(headers, header::COOKIE.as_str())?;
    cookie.split(';').find_map(|part| {
        let (cookie_name, value) = part.trim().split_once('=')?;
        (cookie_name == name && !value.trim().is_empty()).then_some(value)
    })
}

pub fn shouldSkipApiProtection(method: &Method, path: &str, extra_paths: &[&str]) -> bool {
    *method == Method::OPTIONS
        || matches!(path, "/health" | "/healthz")
        || extra_paths.contains(&path)
}
