//! The relay's machine identity: auth-service decisions, usage and the wallet.

use std::sync::Mutex;
use std::time::{Duration, Instant};

use http::{StatusCode, header};
use reqwest::{Client, Url, redirect};
use reverse_core::secret::SecretString;
use serde::Deserialize;
use thiserror::Error;

const TOKEN_SCOPE: &str =
    "gateway:gpu:authorize gateway:gpu:attach wallet:read wallet:debit resources:read";
const TIMEOUT: Duration = Duration::from_secs(15);
const TOKEN_TTL: Duration = Duration::from_secs(240);
const AUTHORIZE_PATH: &str = "/api/internal/gateway/gpu/authorize";
const ATTACH_PATH: &str = "/api/internal/gateway/gpu/attach";
const ACCESSIBLE_PATH: &str = "/api/internal/gateway/accessible-resources";
const WALLET_PATH: &str = "/api/internal/wallet/users";

/// A machine call failed.
#[derive(Debug, Error)]
pub enum GpuAuthError {
    /// The HTTP exchange failed.
    #[error("auth-service request failed: {0}")]
    Http(#[from] reqwest::Error),
    /// Discovery answered for another issuer, or is unusable.
    #[error("identity provider discovery is invalid: {0}")]
    Discovery(String),
    /// auth-service answered an unexpected status.
    #[error("auth-service answered {0}")]
    Status(StatusCode),
    /// The answer is not what the contract says.
    #[error("invalid auth-service answer: {0}")]
    Answer(String),
    /// The token request could not be encoded.
    #[error("cannot encode the request: {0}")]
    Encode(String),
}

#[derive(Deserialize)]
struct Discovery {
    issuer: String,
    token_endpoint: String,
}

#[derive(Deserialize)]
struct Grant {
    access_token: String,
    #[serde(default)]
    expires_in: Option<u64>,
}

struct CachedToken {
    token: SecretString,
    expires: Instant,
}

/// Client-credentials identity shared by the GPU tunnel and the public job API.
pub struct MachineClient {
    http: Client,
    issuer: String,
    client_id: String,
    secret: SecretString,
    token: Mutex<Option<CachedToken>>,
    discovery: Mutex<Option<Discovery>>,
}

/// What `attach` returns once the node resource is declared.
#[derive(Debug, Clone)]
pub struct AttachOutcome {
    /// Canonical `gpu://u-<user>/<name>` URI of the declared resource.
    pub resource_uri: String,
}

#[derive(Deserialize)]
struct AttachAnswer {
    #[serde(rename = "resourceUri")]
    resource_uri: String,
}

#[derive(Deserialize)]
struct AccessibleAnswer {
    resources: Vec<AccessibleResource>,
}

#[derive(Deserialize)]
struct AccessibleResource {
    #[serde(rename = "resourceUri")]
    resource_uri: String,
}

/// The fail-closed answer of auth-service for one `(token, resource)` pair.
#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Decision {
    /// `allow` or `deny`.
    pub decision: String,
    /// Signed decision id, present when allowed.
    #[serde(default)]
    pub decision_id: Option<String>,
    /// Application slug the token acts for.
    #[serde(default)]
    pub application_slug: Option<String>,
    /// Canonical resource URI.
    #[serde(default)]
    pub resource_uri: Option<String>,
    /// Resource id used by the usage contract.
    #[serde(default)]
    pub resource_id: Option<String>,
}

/// The wallet as auth-service reports it.
#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WalletView {
    /// Current balance in micro-euros, as a string.
    pub balance: String,
    /// Whether the account ignores the balance.
    pub is_unlimited: bool,
    /// Whether a paid action may start.
    pub can_spend: bool,
    /// Currency.
    pub currency: String,
}

impl MachineClient {
    /// Builds the client; network access happens on the first call.
    pub fn new(
        issuer: &str,
        client_id: String,
        secret: SecretString,
    ) -> Result<Self, reqwest::Error> {
        let http = Client::builder()
            .timeout(TIMEOUT)
            .connect_timeout(TIMEOUT)
            .redirect(redirect::Policy::none())
            .build()?;
        Ok(Self {
            http,
            issuer: issuer.trim_end_matches('/').to_owned(),
            client_id,
            secret,
            token: Mutex::new(None),
            discovery: Mutex::new(None),
        })
    }

    /// Whether the consumer may start a paid job.
    pub async fn wallet(&self, sub: &str) -> Result<WalletView, GpuAuthError> {
        let url = wallet_url(&self.issuer, sub, None)?;
        let response = self.get(&url).await?;
        if response.status() != StatusCode::OK {
            return Err(GpuAuthError::Status(response.status()));
        }
        response
            .json()
            .await
            .map_err(|error| GpuAuthError::Answer(error.to_string()))
    }

    /// Debits the exact provider cost; the key makes the call idempotent.
    pub async fn debit(
        &self,
        sub: &str,
        cost_usd: &str,
        idempotency_key: &str,
        application_slug: &str,
        metadata: Option<serde_json::Value>,
    ) -> Result<(), GpuAuthError> {
        let mut body = serde_json::json!({
            "costUsd": cost_usd,
            "idempotencyKey": idempotency_key,
            "applicationSlug": application_slug,
        });
        if let Some(metadata) = metadata {
            body["metadata"] = metadata;
        }
        let body =
            serde_json::to_vec(&body).map_err(|error| GpuAuthError::Encode(error.to_string()))?;
        let url = wallet_url(&self.issuer, sub, Some("usage"))?;
        let response = self
            .http
            .post(url)
            .bearer_auth(self.token().await?.expose())
            .header(header::CONTENT_TYPE, "application/json")
            .body(body)
            .send()
            .await?;
        match response.status() {
            StatusCode::CREATED | StatusCode::OK => Ok(()),
            status => Err(GpuAuthError::Status(status)),
        }
    }

    /// Declares the node as a user-owned resource; idempotent.
    pub async fn attach(
        &self,
        owner_sub: &str,
        resource_name: &str,
    ) -> Result<AttachOutcome, GpuAuthError> {
        let body = serde_json::to_vec(&serde_json::json!({
            "ownerSub": owner_sub,
            "resourceName": resource_name,
        }))
        .map_err(|error| GpuAuthError::Encode(error.to_string()))?;
        let response = self
            .http
            .post(format!("{}{ATTACH_PATH}", self.issuer))
            .bearer_auth(self.token().await?.expose())
            .header(header::CONTENT_TYPE, "application/json")
            .body(body)
            .send()
            .await?;
        if response.status() != StatusCode::OK {
            return Err(GpuAuthError::Status(response.status()));
        }
        let body: AttachAnswer = response
            .json()
            .await
            .map_err(|error| GpuAuthError::Answer(error.to_string()))?;
        if !reverse_core::wire::valid_gpu_resource_uri(&body.resource_uri) {
            return Err(GpuAuthError::Answer(
                "attach returned an invalid resource URI".to_owned(),
            ));
        }
        Ok(AttachOutcome {
            resource_uri: body.resource_uri,
        })
    }

    /// Lists the GPU resources the forwarded user token may reach.
    pub async fn accessible_resources(
        &self,
        token: &str,
        pool: Option<&str>,
    ) -> Result<Vec<String>, GpuAuthError> {
        let mut body = serde_json::json!({ "token": token, "scheme": "gpu" });
        if let Some(pool) = pool {
            body["pool"] = serde_json::Value::String(pool.to_owned());
        }
        let response = self
            .http
            .post(format!("{}{ACCESSIBLE_PATH}", self.issuer))
            .bearer_auth(self.token().await?.expose())
            .header(header::CONTENT_TYPE, "application/json")
            .body(
                serde_json::to_vec(&body)
                    .map_err(|error| GpuAuthError::Encode(error.to_string()))?,
            )
            .send()
            .await?;
        if response.status() != StatusCode::OK {
            return Err(GpuAuthError::Status(response.status()));
        }
        let answer: AccessibleAnswer = response
            .json()
            .await
            .map_err(|error| GpuAuthError::Answer(error.to_string()))?;
        Ok(answer
            .resources
            .into_iter()
            .map(|resource| resource.resource_uri)
            .filter(|uri| reverse_core::wire::valid_gpu_resource_uri(uri))
            .collect())
    }

    /// Asks auth-service for the fail-closed decision on `(token, resource)`.
    pub async fn authorize(
        &self,
        token: &str,
        resource_uri: &str,
    ) -> Result<Decision, GpuAuthError> {
        let body =
            serde_json::to_vec(&serde_json::json!({ "token": token, "resource": resource_uri }))
                .map_err(|error| GpuAuthError::Encode(error.to_string()))?;
        let response = self
            .http
            .post(format!("{}{AUTHORIZE_PATH}", self.issuer))
            .bearer_auth(self.token().await?.expose())
            .header(header::CONTENT_TYPE, "application/json")
            .body(body)
            .send()
            .await?;
        if response.status() != StatusCode::OK {
            return Err(GpuAuthError::Status(response.status()));
        }
        let decision: Decision = response
            .json()
            .await
            .map_err(|error| GpuAuthError::Answer(error.to_string()))?;
        if decision.decision == "allow"
            && (decision.decision_id.as_deref().is_none_or(str::is_empty)
                || decision
                    .application_slug
                    .as_deref()
                    .is_none_or(str::is_empty)
                || decision.resource_uri.as_deref().is_none_or(str::is_empty)
                || decision.resource_id.as_deref().is_none_or(str::is_empty))
        {
            return Err(GpuAuthError::Answer(
                "an allowed device decision is missing its usage metadata".to_owned(),
            ));
        }
        Ok(decision)
    }

    async fn get(&self, url: &str) -> Result<reqwest::Response, GpuAuthError> {
        Ok(self
            .http
            .get(url)
            .bearer_auth(self.token().await?.expose())
            .send()
            .await?)
    }

    async fn token(&self) -> Result<SecretString, GpuAuthError> {
        {
            let cached = self.token.lock().expect("token cache poisoned");
            if let Some(token) = cached.as_ref()
                && token.expires > Instant::now()
            {
                return Ok(token.token.clone());
            }
        }
        let discovery = self.discovery().await?;
        let body = form_body(&[("grant_type", "client_credentials"), ("scope", TOKEN_SCOPE)])?;
        let grant: Grant = self
            .http
            .post(discovery.token_endpoint)
            .basic_auth(&self.client_id, Some(self.secret.expose()))
            .header(header::CONTENT_TYPE, "application/x-www-form-urlencoded")
            .body(body)
            .send()
            .await?
            .error_for_status()?
            .json()
            .await?;
        let token = SecretString::new(grant.access_token);
        let ttl = grant.expires_in.map_or(TOKEN_TTL, |seconds| {
            let refresh_at = seconds.saturating_sub(5).max(1);
            Duration::from_secs(refresh_at).min(TOKEN_TTL)
        });
        *self.token.lock().expect("token cache poisoned") = Some(CachedToken {
            token: token.clone(),
            expires: Instant::now() + ttl,
        });
        Ok(token)
    }

    async fn discovery(&self) -> Result<Discovery, GpuAuthError> {
        if let Some(discovery) = self
            .discovery
            .lock()
            .expect("discovery cache poisoned")
            .as_ref()
        {
            return Ok(Discovery {
                issuer: discovery.issuer.clone(),
                token_endpoint: discovery.token_endpoint.clone(),
            });
        }
        let discovery: Discovery = self
            .http
            .get(format!("{}/.well-known/openid-configuration", self.issuer))
            .send()
            .await?
            .error_for_status()?
            .json()
            .await?;
        if discovery.issuer.trim_end_matches('/') != self.issuer {
            return Err(GpuAuthError::Discovery("issuer mismatch".to_owned()));
        }
        let endpoint = Url::parse(&discovery.token_endpoint)
            .map_err(|_| GpuAuthError::Discovery("invalid token endpoint".to_owned()))?;
        if endpoint.scheme() != "https" && !is_loopback(endpoint.host_str()) {
            return Err(GpuAuthError::Discovery(
                "the token endpoint must use https".to_owned(),
            ));
        }
        let cached = Discovery {
            issuer: discovery.issuer.clone(),
            token_endpoint: discovery.token_endpoint.clone(),
        };
        *self.discovery.lock().expect("discovery cache poisoned") = Some(discovery);
        Ok(cached)
    }
}

fn form_body(fields: &[(&str, &str)]) -> Result<String, GpuAuthError> {
    let url = Url::parse_with_params("http://form.invalid/", fields)
        .map_err(|error| GpuAuthError::Encode(error.to_string()))?;
    Ok(url.query().unwrap_or_default().to_owned())
}

fn wallet_url(base: &str, sub: &str, suffix: Option<&str>) -> Result<String, GpuAuthError> {
    let mut url = Url::parse(&format!("{base}{WALLET_PATH}/"))
        .map_err(|error| GpuAuthError::Encode(error.to_string()))?;
    url.path_segments_mut()
        .map_err(|_| GpuAuthError::Encode("invalid wallet path".to_owned()))?
        .push(sub);
    if let Some(suffix) = suffix {
        url.path_segments_mut()
            .map_err(|_| GpuAuthError::Encode("invalid wallet path".to_owned()))?
            .push(suffix);
    }
    Ok(url.to_string())
}

fn is_loopback(host: Option<&str>) -> bool {
    match host {
        Some("localhost") => true,
        // `Url::host_str()` keeps the brackets on IPv6 literals.
        Some(host) => host
            .trim_start_matches('[')
            .trim_end_matches(']')
            .parse::<std::net::IpAddr>()
            .is_ok_and(|address| address.is_loopback()),
        None => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn loopback_detection_handles_ipv4_ipv6_and_localhost() {
        assert!(is_loopback(Some("localhost")));
        assert!(is_loopback(Some("127.0.0.1")));
        assert!(is_loopback(Some("[::1]")));
        assert!(!is_loopback(Some("relay.example.com")));
        assert!(!is_loopback(Some("[::2]")));
        assert!(!is_loopback(None));
    }

    #[test]
    fn the_client_credentials_body_carries_every_scope() {
        let body = form_body(&[("grant_type", "client_credentials"), ("scope", TOKEN_SCOPE)])
            .expect("body");
        assert!(body.contains("gateway%3Agpu%3Aauthorize"));
        assert!(body.contains("wallet%3Adebit"));
    }
}
