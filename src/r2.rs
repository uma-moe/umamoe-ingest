use std::io::Write;
use std::time::Duration;

use chrono::{DateTime, Utc};
use flate2::{write::GzEncoder, Compression};
use hmac::{Hmac, Mac};
use reqwest::{
    header::{HeaderMap, HeaderValue, CONTENT_ENCODING, CONTENT_TYPE, HOST},
    Method, Url,
};
use sha2::{Digest, Sha256};

pub use crate::types::r2::{R2Config, R2Error};
use crate::types::r2::{DEFAULT_REPLAYS_BUCKET, DEFAULT_RUNS_BUCKET};

type HmacSha256 = Hmac<Sha256>;

impl R2Config {
    pub fn fromEnv() -> Option<Self> {
        let endpoint = nonEmptyEnv("R2_ENDPOINT")?;
        let access_key_id = nonEmptyEnv("R2_ACCESS_KEY_ID")?;
        let secret_access_key = nonEmptyEnv("R2_SECRET_ACCESS_KEY")?;

        let parsed = Url::parse(&endpoint).ok()?;
        let host = parsed.host_str()?.to_string();
        let host_with_port = match parsed.port() {
            Some(port) => format!("{host}:{port}"),
            None => host,
        };

        let runs_bucket =
            nonEmptyEnv("R2_RUNS_BUCKET").unwrap_or_else(|| DEFAULT_RUNS_BUCKET.to_string());
        let crashes_bucket =
            nonEmptyEnv("R2_CRASHES_BUCKET").unwrap_or_else(|| runs_bucket.clone());

        Some(Self {
            endpoint: endpoint.trim_end_matches('/').to_string(),
            host: host_with_port,
            access_key_id,
            secret_access_key,
            runs_bucket,
            replays_bucket: nonEmptyEnv("R2_REPLAYS_BUCKET")
                .unwrap_or_else(|| DEFAULT_REPLAYS_BUCKET.to_string()),
            crashes_bucket,
        })
    }
}

#[derive(Clone)]
pub struct R2Client {
    http: reqwest::Client,
    config: R2Config,
}

impl R2Client {
    pub fn fromEnv() -> Option<Self> {
        let config = R2Config::fromEnv()?;
        let http = reqwest::Client::builder()
            .timeout(Duration::from_secs(30))
            .build()
            .ok()?;
        Some(Self { http, config })
    }

    #[cfg(test)]
    pub(crate) fn withConfig(config: R2Config) -> Self {
        Self {
            http: reqwest::Client::new(),
            config,
        }
    }

    pub fn runsBucket(&self) -> &str {
        &self.config.runs_bucket
    }

    pub fn replaysBucket(&self) -> &str {
        &self.config.replays_bucket
    }

    pub fn crashesBucket(&self) -> &str {
        &self.config.crashes_bucket
    }

    pub async fn putObject(
        &self,
        bucket: &str,
        key: &str,
        body: Vec<u8>,
        content_type: &str,
        content_encoding: Option<&str>,
    ) -> Result<(), R2Error> {
        let canonical_uri = buildCanonicalUri(bucket, key);
        let url = format!("{}{}", self.config.endpoint, canonical_uri);
        let mut headers =
            self.signedHeaders(Method::PUT.as_str(), &canonical_uri, &[], &body, Utc::now())?;

        headers.insert(
            CONTENT_TYPE,
            HeaderValue::from_str(content_type)
                .map_err(|e| R2Error::InvalidHeader(e.to_string()))?,
        );
        if let Some(encoding) = content_encoding {
            headers.insert(
                CONTENT_ENCODING,
                HeaderValue::from_str(encoding)
                    .map_err(|e| R2Error::InvalidHeader(e.to_string()))?,
            );
        }

        let resp = self
            .http
            .put(&url)
            .headers(headers)
            .body(body)
            .send()
            .await?;

        if !resp.status().is_success() {
            let status = resp.status().as_u16();
            let text = resp.text().await.unwrap_or_default();
            return Err(R2Error::Upstream { status, body: text });
        }

        Ok(())
    }

    pub async fn deleteObject(&self, bucket: &str, key: &str) -> Result<(), R2Error> {
        let canonical_uri = buildCanonicalUri(bucket, key);
        let url = format!("{}{}", self.config.endpoint, canonical_uri);
        let headers = self.signedHeaders(
            Method::DELETE.as_str(),
            &canonical_uri,
            &[],
            &[],
            Utc::now(),
        )?;

        let resp = self.http.delete(&url).headers(headers).send().await?;
        let status = resp.status();
        if status == reqwest::StatusCode::NOT_FOUND || status.is_success() {
            return Ok(());
        }

        let text = resp.text().await.unwrap_or_default();
        Err(R2Error::Upstream {
            status: status.as_u16(),
            body: text,
        })
    }

    pub async fn listKeys(&self, bucket: &str, prefix: &str) -> Result<Vec<String>, R2Error> {
        let mut keys = Vec::new();
        let mut continuation_token: Option<String> = None;

        loop {
            let mut query_params = vec![
                ("list-type", "2".to_string()),
                ("prefix", prefix.to_string()),
            ];
            if let Some(token) = &continuation_token {
                query_params.push(("continuation-token", token.clone()));
            }

            let canonical_uri = buildCanonicalUri(bucket, "");
            let query_refs: Vec<(&str, &str)> =
                query_params.iter().map(|(k, v)| (*k, v.as_str())).collect();
            let canonical_query = buildCanonicalQuery(&query_refs);
            let url = format!(
                "{}{}?{}",
                self.config.endpoint, canonical_uri, canonical_query
            );
            let headers = self.signedHeaders(
                Method::GET.as_str(),
                &canonical_uri,
                &query_refs,
                &[],
                Utc::now(),
            )?;

            let resp = self.http.get(&url).headers(headers).send().await?;
            let status = resp.status();
            let xml = resp.text().await.unwrap_or_default();
            if !status.is_success() {
                return Err(R2Error::Upstream {
                    status: status.as_u16(),
                    body: xml,
                });
            }

            let (page_keys, next_token) = parseListObjectsV2Xml(&xml);
            keys.extend(page_keys);

            match next_token {
                Some(token) if !token.is_empty() => continuation_token = Some(token),
                _ => break,
            }
        }

        Ok(keys)
    }

    fn signedHeaders(
        &self,
        method: &str,
        canonical_uri: &str,
        query_params: &[(&str, &str)],
        payload: &[u8],
        now: DateTime<Utc>,
    ) -> Result<HeaderMap, R2Error> {
        let amz_date = now.format("%Y%m%dT%H%M%SZ").to_string();
        let date_stamp = now.format("%Y%m%d").to_string();
        let payload_hash = sha256Hex(payload);

        let canonical_query = buildCanonicalQuery(query_params);
        let canonical_headers = format!(
            "host:{}\nx-amz-content-sha256:{}\nx-amz-date:{}\n",
            self.config.host, payload_hash, amz_date
        );
        let signed_headers = "host;x-amz-content-sha256;x-amz-date";

        let canonical_request = format!(
            "{method}\n{canonical_uri}\n{canonical_query}\n{canonical_headers}\n{signed_headers}\n{payload_hash}"
        );

        let credential_scope = format!("{date_stamp}/auto/s3/aws4_request");
        let string_to_sign = format!(
            "AWS4-HMAC-SHA256\n{amz_date}\n{credential_scope}\n{}",
            sha256Hex(canonical_request.as_bytes())
        );

        let signing_key =
            deriveSigningKey(&self.config.secret_access_key, &date_stamp, "auto", "s3");
        let signature = hex::encode(hmacSha256(&signing_key, string_to_sign.as_bytes()));

        let authorization = format!(
            "AWS4-HMAC-SHA256 Credential={}/{credential_scope}, SignedHeaders={signed_headers}, Signature={signature}",
            self.config.access_key_id
        );

        let mut headers = HeaderMap::new();
        headers.insert(
            HOST,
            HeaderValue::from_str(&self.config.host)
                .map_err(|e| R2Error::InvalidHeader(e.to_string()))?,
        );
        headers.insert(
            "x-amz-date",
            HeaderValue::from_str(&amz_date).map_err(|e| R2Error::InvalidHeader(e.to_string()))?,
        );
        headers.insert(
            "x-amz-content-sha256",
            HeaderValue::from_str(&payload_hash)
                .map_err(|e| R2Error::InvalidHeader(e.to_string()))?,
        );
        headers.insert(
            "authorization",
            HeaderValue::from_str(&authorization)
                .map_err(|e| R2Error::InvalidHeader(e.to_string()))?,
        );

        Ok(headers)
    }
}

pub fn gzipBytes(input: &[u8]) -> Result<Vec<u8>, R2Error> {
    let mut encoder = GzEncoder::new(Vec::new(), Compression::default());
    encoder.write_all(input)?;
    Ok(encoder.finish()?)
}

fn nonEmptyEnv(name: &str) -> Option<String> {
    std::env::var(name)
        .ok()
        .map(|v| v.trim().to_string())
        .filter(|v| !v.is_empty())
}

fn sha256Hex(bytes: &[u8]) -> String {
    let mut hasher = Sha256::new();
    hasher.update(bytes);
    hex::encode(hasher.finalize())
}

fn hmacSha256(key: &[u8], msg: &[u8]) -> Vec<u8> {
    let mut mac = HmacSha256::new_from_slice(key).expect("HMAC-SHA256 accepts any key size");
    mac.update(msg);
    mac.finalize().into_bytes().to_vec()
}

fn deriveSigningKey(secret: &str, date_stamp: &str, region: &str, service: &str) -> Vec<u8> {
    let k_date = hmacSha256(format!("AWS4{secret}").as_bytes(), date_stamp.as_bytes());
    let k_region = hmacSha256(&k_date, region.as_bytes());
    let k_service = hmacSha256(&k_region, service.as_bytes());
    hmacSha256(&k_service, b"aws4_request")
}

pub fn buildCanonicalUri(bucket: &str, key: &str) -> String {
    let trimmed_key = key.trim_start_matches('/');
    let encoded_bucket = encodeSegment(bucket);
    if trimmed_key.is_empty() {
        format!("/{encoded_bucket}")
    } else {
        let encoded_key = trimmed_key
            .split('/')
            .map(encodeSegment)
            .collect::<Vec<_>>()
            .join("/");
        format!("/{encoded_bucket}/{encoded_key}")
    }
}

fn buildCanonicalQuery(params: &[(&str, &str)]) -> String {
    if params.is_empty() {
        return String::new();
    }
    let mut encoded: Vec<(String, String)> = params
        .iter()
        .map(|(k, v)| (encodeSegment(k), encodeSegment(v)))
        .collect();
    encoded.sort();
    encoded
        .into_iter()
        .map(|(k, v)| format!("{k}={v}"))
        .collect::<Vec<_>>()
        .join("&")
}

fn encodeSegment(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    for byte in input.bytes() {
        let is_unreserved =
            byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.' | b'~');
        if is_unreserved {
            out.push(byte as char);
        } else {
            out.push('%');
            out.push_str(&format!("{byte:02X}"));
        }
    }
    out
}

fn parseListObjectsV2Xml(xml: &str) -> (Vec<String>, Option<String>) {
    let keys = extractXmlTags(xml, "Key");
    let is_truncated = extractXmlTags(xml, "IsTruncated")
        .into_iter()
        .next()
        .map(|v| v.eq_ignore_ascii_case("true"))
        .unwrap_or(false);
    let next_token = if is_truncated {
        extractXmlTags(xml, "NextContinuationToken")
            .into_iter()
            .next()
    } else {
        None
    };
    (keys, next_token)
}

fn extractXmlTags(xml: &str, tag: &str) -> Vec<String> {
    let open = format!("<{tag}>");
    let close = format!("</{tag}>");
    let mut results = Vec::new();
    let mut rest = xml;
    while let Some(start) = rest.find(&open) {
        let after_open = &rest[start + open.len()..];
        let Some(end) = after_open.find(&close) else {
            break;
        };
        let raw = &after_open[..end];
        results.push(unescapeXml(raw));
        rest = &after_open[end + close.len()..];
    }
    results
}

fn unescapeXml(raw: &str) -> String {
    raw.replace("&amp;", "&")
        .replace("&lt;", "<")
        .replace("&gt;", ">")
        .replace("&quot;", "\"")
        .replace("&apos;", "'")
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::TimeZone;

    #[test]
    fn buildsDeterministicSigV4AuthorizationHeader() {
        let client = R2Client {
            http: reqwest::Client::new(),
            config: R2Config {
                endpoint: "https://acct.r2.cloudflarestorage.com".into(),
                host: "acct.r2.cloudflarestorage.com".into(),
                access_key_id: "AKIA123".into(),
                secret_access_key: "secret123".into(),
                runs_bucket: "umamoe-runs".into(),
                replays_bucket: "umamoe-replays".into(),
                crashes_bucket: "umamoe-runs".into(),
            },
        };
        let ts = Utc.with_ymd_and_hms(2026, 12, 1, 0, 0, 0).unwrap();
        let uri = buildCanonicalUri("umamoe-runs", "u/1/raw/2026-12/test.json.gz");
        let h1 = client.signedHeaders("PUT", &uri, &[], b"abc", ts).unwrap();
        let h2 = client.signedHeaders("PUT", &uri, &[], b"abc", ts).unwrap();
        assert_eq!(h1.get("authorization"), h2.get("authorization"));
        assert!(h1
            .get("authorization")
            .unwrap()
            .to_str()
            .unwrap()
            .starts_with("AWS4-HMAC-SHA256 Credential=AKIA123/20261201/auto/s3/aws4_request,"));
    }

    #[test]
    fn gzipsPayloadWithGzipMagicHeader() {
        let gz = gzipBytes(br#"{"v":1}"#).unwrap();
        assert!(gz.starts_with(&[0x1f, 0x8b]));
    }

    #[test]
    fn parsesListObjectsV2XmlAndPagination() {
        let truncated = r#"<ListBucketResult><IsTruncated>true</IsTruncated><NextContinuationToken>tok%2B1&amp;page=2</NextContinuationToken><Contents><Key>u/1/runs/manual/2026-12/id/turns/001.json.gz</Key></Contents><Contents><Key>u/1/runs/manual/2026-12/id/turns/002.json.gz</Key></Contents></ListBucketResult>"#;
        let (keys, token) = parseListObjectsV2Xml(truncated);
        assert_eq!(
            keys,
            vec![
                "u/1/runs/manual/2026-12/id/turns/001.json.gz",
                "u/1/runs/manual/2026-12/id/turns/002.json.gz"
            ]
        );
        assert_eq!(token.as_deref(), Some("tok%2B1&page=2"));

        let complete = r#"<ListBucketResult><IsTruncated>false</IsTruncated><Contents><Key>u/1/runs/manual/2026-12/id/turns/003.json.gz</Key></Contents></ListBucketResult>"#;
        let (keys, token) = parseListObjectsV2Xml(complete);
        assert_eq!(keys, vec!["u/1/runs/manual/2026-12/id/turns/003.json.gz"]);
        assert_eq!(token, None);
    }

    #[tokio::test]
    async fn listKeysFollowsContinuationTokens() {
        use axum::{extract::Query, http::HeaderMap as AxumHeaderMap, routing::get, Router};
        use std::collections::HashMap;

        let app = Router::new().route(
            "/umamoe-runs",
            get(
                |headers: AxumHeaderMap, Query(params): Query<HashMap<String, String>>| async move {
                    assert_eq!(params.get("list-type").map(String::as_str), Some("2"));
                    assert_eq!(
                        params.get("prefix").map(String::as_str),
                        Some("u/1/runs/manual/2026-12/run/turns/")
                    );
                    assert!(headers
                        .get("authorization")
                        .and_then(|v| v.to_str().ok())
                        .is_some_and(|v| v.starts_with("AWS4-HMAC-SHA256 ")));

                    if params.get("continuation-token").map(String::as_str) == Some("page-2") {
                        r#"<ListBucketResult><IsTruncated>false</IsTruncated><Contents><Key>u/1/runs/manual/2026-12/run/turns/031.json.gz</Key></Contents></ListBucketResult>"#
                    } else {
                        r#"<ListBucketResult><IsTruncated>true</IsTruncated><NextContinuationToken>page-2</NextContinuationToken><Contents><Key>u/1/runs/manual/2026-12/run/turns/001.json.gz</Key></Contents><Contents><Key>u/1/runs/manual/2026-12/run/turns/030.json.gz</Key></Contents></ListBucketResult>"#
                    }
                },
            ),
        );

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        let client = R2Client::withConfig(R2Config {
            endpoint: format!("http://{addr}"),
            host: addr.to_string(),
            access_key_id: "AKIA123".into(),
            secret_access_key: "secret123".into(),
            runs_bucket: "umamoe-runs".into(),
            replays_bucket: "umamoe-replays".into(),
            crashes_bucket: "umamoe-runs".into(),
        });

        let keys = client
            .listKeys("umamoe-runs", "u/1/runs/manual/2026-12/run/turns/")
            .await
            .unwrap();
        server.abort();

        assert_eq!(
            keys,
            vec![
                "u/1/runs/manual/2026-12/run/turns/001.json.gz",
                "u/1/runs/manual/2026-12/run/turns/030.json.gz",
                "u/1/runs/manual/2026-12/run/turns/031.json.gz",
            ]
        );
    }
}
