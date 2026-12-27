use std::time::Duration;

use axum::http::{HeaderMap, HeaderName, HeaderValue};
use uuid::Uuid;

use super::{
    headers, AuthBackend, AuthRequestContext as RequestContext, BrowserProofRequest,
    VerifyInternalResponse, AUTHORIZATION_HEADER, BROWSER_PROOF_HEADER, COMPANION_PROOF_HEADERS,
    COMPANION_TOKEN_HEADER, DEFAULT_BACKEND_INTERNAL_BASE, MAX_BODY_PREVIEW_CHARS,
};

impl AuthBackend {
    pub fn fromEnv() -> Self {
        let base_url = std::env::var("AUTH_BACKEND_INTERNAL_BASE")
            .or_else(|_| std::env::var("BACKEND_INTERNAL_BASE"))
            .unwrap_or_else(|_| DEFAULT_BACKEND_INTERNAL_BASE.to_string());

        Self {
            client: reqwest::Client::builder()
                .timeout(Duration::from_secs(5))
                .build()
                .expect("failed to build authentication backend HTTP client"),
            base_url: base_url.trim_end_matches('/').to_string(),
        }
    }
}

impl VerifyInternalResponse {
    pub(super) fn userId(&self) -> Option<Uuid> {
        self.api_key
            .as_ref()
            .map(|api_key| api_key.user_id)
            .or_else(|| {
                self.browser_proof
                    .as_ref()
                    .and_then(|browser_proof| browser_proof.user_id)
            })
            .or_else(|| self.companion_session.as_ref().map(|s| s.user_id))
            .or(self.user_id)
            .or(self.sub)
    }
}

impl AuthBackend {
    pub(super) async fn verifyCompanionToken(
        &self,
        context: RequestContext,
        companion_token: &str,
    ) -> anyhow::Result<VerifyInternalResponse> {
        let request = self
            .client
            .post(format!("{}/api/auth/verify/internal", self.base_url))
            .header(COMPANION_TOKEN_HEADER, companion_token)
            .json(&context);

        verifyResponse(request.send().await?).await
    }

    pub(super) async fn verifyInstallation(
        &self,
        context: RequestContext,
        headers: &HeaderMap,
    ) -> anyhow::Result<VerifyInternalResponse> {
        let mut request = self
            .client
            .post(format!("{}/api/auth/verify/internal", self.base_url))
            .json(&context);
        for name in COMPANION_PROOF_HEADERS {
            if let Some(value) = headers.get(name) {
                request = request.header(name, value);
            }
        }

        verifyResponse(request.send().await?).await
    }

    pub(super) async fn verifyBearerToken(
        &self,
        context: RequestContext,
        bearer_token: &str,
    ) -> anyhow::Result<VerifyInternalResponse> {
        let request = self
            .client
            .post(format!("{}/api/auth/verify/internal", self.base_url))
            .header(AUTHORIZATION_HEADER, format!("Bearer {bearer_token}"))
            .json(&context);

        verifyResponse(request.send().await?).await
    }

    pub(super) async fn verifyApiCredential(
        &self,
        context: RequestContext,
        header_name: &'static str,
        value: String,
    ) -> anyhow::Result<VerifyInternalResponse> {
        let request = self
            .client
            .post(format!("{}/api/auth/verify/internal", self.base_url))
            .header(header_name, value)
            .json(&context);

        verifyResponse(request.send().await?).await
    }

    pub(super) async fn verifyBrowserProof(
        &self,
        context: RequestContext,
        browser_proof: &str,
    ) -> anyhow::Result<VerifyInternalResponse> {
        let request = self
            .client
            .post(format!("{}/api/auth/verify/internal", self.base_url))
            .header(BROWSER_PROOF_HEADER, browser_proof)
            .json(&context);

        verifyResponse(request.send().await?).await
    }

    pub(super) async fn requestBrowserProof(
        &self,
        context: RequestContext,
    ) -> anyhow::Result<Vec<(HeaderName, HeaderValue)>> {
        let response = self
            .client
            .post(format!("{}/api/auth/browser-proof/internal", self.base_url))
            .json(&BrowserProofRequest {
                origin: context.origin.as_deref(),
                referer: context.referer.as_deref(),
                host: context.host.as_deref(),
                client_ip: context.client_ip.as_deref(),
                user_agent: context.user_agent.as_deref(),
                warmup_marker: context.warmup_marker.as_deref(),
            })
            .send()
            .await?;

        let status = response.status();
        let headers = headers::collectBrowserProofHeaders(response.headers());

        if !status.is_success() {
            anyhow::bail!("browser-proof/internal returned HTTP {status}");
        }

        Ok(headers)
    }
}

async fn verifyResponse(response: reqwest::Response) -> anyhow::Result<VerifyInternalResponse> {
    let status = response.status();
    let body_text = response.text().await?;

    if status != reqwest::StatusCode::OK {
        let parsed = serde_json::from_str::<VerifyInternalResponse>(&body_text).ok();
        if let Some(response) = parsed {
            tracing::warn!(
                status = status.as_u16(),
                valid = response.valid,
                credential = response.credential.as_deref().unwrap_or("<none>"),
                message = response.message.as_deref().unwrap_or("<none>"),
                error = response.error.as_deref().unwrap_or("<none>"),
                has_user_id = response.userId().is_some(),
                "Backend auth verification returned non-OK response"
            );
            return Ok(response);
        }

        tracing::warn!(
            status = status.as_u16(),
            body_preview = %bodyPreview(&body_text),
            "Backend auth verification returned non-OK non-JSON response"
        );
        return Ok(VerifyInternalResponse::invalid());
    }

    let response = serde_json::from_str::<VerifyInternalResponse>(&body_text)?;
    tracing::info!(
        status = status.as_u16(),
        valid = response.valid,
        credential = response.credential.as_deref().unwrap_or("<none>"),
        message = response.message.as_deref().unwrap_or("<none>"),
        error = response.error.as_deref().unwrap_or("<none>"),
        has_user_id = response.userId().is_some(),
        "Backend auth verification response"
    );
    Ok(response)
}

impl VerifyInternalResponse {
    fn invalid() -> Self {
        Self {
            valid: false,
            credential: None,
            message: None,
            error: None,
            user_id: None,
            sub: None,
            api_key: None,
            browser_proof: None,
            companion_session: None,
        }
    }
}

fn bodyPreview(body: &str) -> String {
    body.chars().take(MAX_BODY_PREVIEW_CHARS).collect()
}
