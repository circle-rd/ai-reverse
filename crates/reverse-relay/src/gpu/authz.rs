//! The relay's machine identity: auth-service decisions, usage and the wallet.

use std::sync::Mutex;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use http::{StatusCode, header};
use reqwest::{Client, Url, redirect};
use reverse_core::secret::SecretString;
use serde::Deserialize;
use thiserror::Error;

const TOKEN_SCOPE: &str = "gateway:gpu:authorize gateway:gpu:attach wallet:read wallet:debit";
const TIMEOUT: Duration = Duration::from_secs(15);
const TOKEN_TTL: Duration = Duration::from_secs(240);
const AUTHORIZE_PATH: &str = "/api/internal/gateway/gpu/authorize";
const ATTACH_PATH: &str = "/api/internal/gateway/gpu/attach";
const POOLS_SYNC_PATH: &str = "/api/internal/gateway/gpu/pools/sync";
const USAGE_PATH: &str = "/api/internal/gateway/usage";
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

/// The fail-closed answer of auth-service for one `(token, pool)` pair.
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
    ) -> Result<(), GpuAuthError> {
        let url = wallet_url(&self.issuer, sub, Some("usage"))?;
        let body = serde_json::to_vec(&serde_json::json!({
            "costUsd": cost_usd,
            "idempotencyKey": idempotency_key,
            "applicationSlug": application_slug,
        }))
        .map_err(|error| GpuAuthError::Encode(error.to_string()))?;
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

    /// Fails closed unless the node owner belongs to the team.
    pub async fn attach(&self, owner_sub: &str, team_slug: &str) -> Result<(), GpuAuthError> {
        let body = serde_json::to_vec(&serde_json::json!({
            "ownerSub": owner_sub,
            "teamSlug": team_slug,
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
        match response.status() {
            StatusCode::OK => Ok(()),
            status => Err(GpuAuthError::Status(status)),
        }
    }

    /// Declares the pool in auth-service; idempotent.
    pub async fn sync_pool(&self, team_slug: &str) -> Result<(), GpuAuthError> {
        let body = serde_json::to_vec(&serde_json::json!({
            "pools": [ { "teamSlug": team_slug } ],
        }))
        .map_err(|error| GpuAuthError::Encode(error.to_string()))?;
        let response = self
            .http
            .post(format!("{}{POOLS_SYNC_PATH}", self.issuer))
            .bearer_auth(self.token().await?.expose())
            .header(header::CONTENT_TYPE, "application/json")
            .body(body)
            .send()
            .await?;
        match response.status() {
            StatusCode::OK => Ok(()),
            status => Err(GpuAuthError::Status(status)),
        }
    }

    /// Asks auth-service for the fail-closed decision on `(token, pool)`.
    pub async fn authorize(&self, token: &str, pool: &str) -> Result<Decision, GpuAuthError> {
        let body = serde_json::to_vec(&serde_json::json!({ "token": token, "pool": pool }))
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

    /// Records the provider cost of a finished job; retries are idempotent server-side.
    pub async fn record_usage(
        &self,
        decision_id: &str,
        resource_id: &str,
        resource_uri: &str,
        lease_id: &str,
        provider_sub: &str,
        cost_usd: &str,
    ) -> Result<(), GpuAuthError> {
        let request_id = sha256_hex(lease_id.as_bytes());
        let body = serde_json::to_vec(&serde_json::json!({
            "decisionId": decision_id,
            "resourceId": resource_id,
            "resourceUri": resource_uri,
            "requestId": request_id,
            "occurredAt": rfc3339_now(),
            "usageSource": "provider",
            "costUsd": cost_usd,
            "promptTokens": null,
            "completionTokens": null,
            "totalTokens": null,
            "providerSub": provider_sub,
        }))
        .map_err(|error| GpuAuthError::Encode(error.to_string()))?;
        for attempt in 1..=3 {
            let response = self
                .http
                .post(format!("{}{USAGE_PATH}", self.issuer))
                .bearer_auth(self.token().await?.expose())
                .header(header::CONTENT_TYPE, "application/json")
                .body(body.clone())
                .send()
                .await;
            match response {
                Ok(response) if response.status().is_success() => return Ok(()),
                Ok(response) => {
                    if attempt == 3 {
                        return Err(GpuAuthError::Status(response.status()));
                    }
                }
                Err(error) => {
                    if attempt == 3 {
                        return Err(GpuAuthError::Http(error));
                    }
                }
            }
            tokio::time::sleep(Duration::from_millis(300 * attempt)).await;
        }
        Err(GpuAuthError::Answer(
            "the usage could not be recorded".to_owned(),
        ))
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

/// SHA-256 of the lease id, the 64-hex request id the usage contract wants.
#[must_use]
pub fn sha256_hex(bytes: &[u8]) -> String {
    let digest = ring::digest::digest(&ring::digest::SHA256, bytes);
    digest.as_ref().iter().map(|b| format!("{b:02x}")).collect()
}

/// `YYYY-MM-DDTHH:MM:SSZ` from the wall clock, without a calendar dependency.
#[must_use]
pub fn rfc3339_now() -> String {
    let seconds = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |duration| duration.as_secs());
    let days = i64::try_from(seconds / 86_400).unwrap_or(0);
    let time = seconds % 86_400;
    let (year, month, day) = civil_from_days(days);
    format!(
        "{year:04}-{month:02}-{day:02}T{:02}:{:02}:{:02}Z",
        time / 3600,
        (time % 3600) / 60,
        time % 60
    )
}

/// Howard Hinnant's `civil_from_days`, valid for the accounting window.
fn civil_from_days(days: i64) -> (i64, u32, u32) {
    let z = days + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    (if m <= 2 { y + 1 } else { y }, m as u32, d as u32)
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
    fn the_usage_request_id_is_the_sha256_of_the_lease() {
        let id = sha256_hex(b"lease-1");
        assert_eq!(id.len(), 64);
        assert!(id.bytes().all(|b| b.is_ascii_hexdigit()));
    }

    #[test]
    fn the_timestamp_is_an_rfc3339_utc_instant() {
        let now = rfc3339_now();
        assert_eq!(now.len(), 20);
        assert!(now.ends_with('Z'));
        assert_eq!(now.as_bytes()[4], b'-');
        assert_eq!(now.as_bytes()[10], b'T');
    }

    #[test]
    fn the_client_credentials_body_carries_every_scope() {
        let body = form_body(&[("grant_type", "client_credentials"), ("scope", TOKEN_SCOPE)])
            .expect("body");
        assert!(body.contains("gateway%3Agpu%3Aauthorize"));
        assert!(body.contains("wallet%3Adebit"));
    }
}
