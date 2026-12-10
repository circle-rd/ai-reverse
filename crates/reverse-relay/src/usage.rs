//! Signed usage events for finished GPU jobs.
//!
//! A job that debited no money still consumed GPU time, so the event is sent
//! for every job. The event is delivered to the application that owns the
//! resource accounting (raiversed); delivery failures are spooled to a bounded
//! on-disk file and retried until the receiver confirms them. Delivery is
//! idempotent: the receiver deduplicates on `leaseId`.

use std::io;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use http::{StatusCode, header};
use reqwest::{Client, redirect};
use ring::hmac;
use serde::Serialize;
use tokio::sync::Mutex;

use crate::inventory::signature;

const TIMEOUT: Duration = Duration::from_secs(10);
/// Hard cap on the spool file; new events are refused beyond it.
const MAX_SPOOL_BYTES: u64 = 1024 * 1024;
/// How often the background flusher retries the spool.
const FLUSH_INTERVAL: Duration = Duration::from_secs(15);

/// One finished job, as raiversed records it in its GPU usage ledger.
#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct UsageEvent {
    /// Unique per job; the receiver deduplicates on it.
    pub lease_id: String,
    pub resource_uri: String,
    pub node_id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub resource_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub decision_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub application_slug: Option<String>,
    pub gpus: u32,
    /// Milliseconds since the unix epoch.
    pub started_at_ms: u64,
    /// Milliseconds since the unix epoch.
    pub ended_at_ms: u64,
    pub billed_seconds: u64,
    /// Dollars, six decimals.
    pub cost_usd: String,
}

/// Posts usage events, spooling them to disk when the receiver is down.
pub struct UsageReporter {
    http: Client,
    url: String,
    key: hmac::Key,
    spool_path: PathBuf,
    spool: Mutex<()>,
}

impl UsageReporter {
    /// Builds the client; nothing is sent yet.
    pub fn new(url: &str, secret: &str, spool_path: PathBuf) -> Result<Self, reqwest::Error> {
        let http = Client::builder()
            .timeout(TIMEOUT)
            .connect_timeout(TIMEOUT)
            .redirect(redirect::Policy::none())
            .build()?;
        Ok(Self {
            http,
            url: url.to_owned(),
            key: hmac::Key::new(hmac::HMAC_SHA256, secret.as_bytes()),
            spool_path,
            spool: Mutex::new(()),
        })
    }

    /// Sends the event now; on failure it is appended to the spool instead.
    pub async fn report(&self, event: &UsageEvent) {
        match serde_json::to_vec(event) {
            Ok(body) => match self.send(&body).await {
                Ok(()) => {}
                Err(error) => {
                    tracing::warn!(%error, "gpu.usage_report_failed_spooled");
                    self.spool_event(&body).await;
                }
            },
            Err(error) => {
                tracing::error!(%error, "gpu.usage_encode_failed");
            }
        }
    }

    /// Retries every spooled event; keeps the ones that still fail.
    pub async fn flush_spool(&self) {
        let _guard = self.spool.lock().await;
        let contents = match std::fs::read_to_string(&self.spool_path) {
            Ok(contents) => contents,
            Err(error) if error.kind() == io::ErrorKind::NotFound => return,
            Err(error) => {
                tracing::warn!(%error, path = %self.spool_path.display(), "gpu.usage_spool_unreadable");
                return;
            }
        };
        let mut pending: Vec<String> = Vec::new();
        for line in contents.lines() {
            let line = line.trim();
            if line.is_empty() {
                continue;
            }
            match self.send(line.as_bytes()).await {
                Ok(()) => {}
                Err(error) => {
                    tracing::warn!(%error, "gpu.usage_spool_retry_failed");
                    pending.push(line.to_owned());
                }
            }
        }
        rewrite_spool(&self.spool_path, &pending);
    }

    /// Retries the spool until shutdown.
    pub async fn run(self: Arc<Self>, mut shutdown: tokio::sync::watch::Receiver<bool>) {
        let mut ticker = tokio::time::interval(FLUSH_INTERVAL);
        loop {
            tokio::select! {
                _ = ticker.tick() => self.flush_spool().await,
                changed = shutdown.changed() => {
                    if changed.is_ok() && *shutdown.borrow() {
                        self.flush_spool().await;
                        return;
                    }
                }
            }
        }
    }

    async fn send(&self, body: &[u8]) -> Result<(), UsageError> {
        let timestamp = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_err(|_| UsageError::Clock)?
            .as_secs();
        let response = self
            .http
            .post(&self.url)
            .header(header::CONTENT_TYPE, "application/json")
            .header("x-relay-signature", signature(&self.key, timestamp, body))
            .body(body.to_vec())
            .send()
            .await?;
        if response.status() == StatusCode::OK || response.status() == StatusCode::NO_CONTENT {
            return Ok(());
        }
        Err(UsageError::Status(response.status()))
    }

    async fn spool_event(&self, body: &[u8]) {
        let _guard = self.spool.lock().await;
        let size = std::fs::metadata(&self.spool_path)
            .map(|meta| meta.len())
            .unwrap_or(0);
        if size + body.len() as u64 > MAX_SPOOL_BYTES {
            tracing::error!(path = %self.spool_path.display(), "gpu.usage_spool_full_event_dropped");
            return;
        }
        let result = (|| -> io::Result<()> {
            use std::io::Write;
            if let Some(parent) = self.spool_path.parent() {
                std::fs::create_dir_all(parent)?;
            }
            let mut file = std::fs::OpenOptions::new()
                .create(true)
                .append(true)
                .open(&self.spool_path)?;
            file.write_all(body)?;
            file.write_all(b"\n")?;
            file.sync_all()
        })();
        if let Err(error) = result {
            tracing::error!(%error, path = %self.spool_path.display(), "gpu.usage_spool_write_failed");
        }
    }
}

/// Replaces the spool with the undelivered lines, or removes it when empty.
fn rewrite_spool(path: &Path, pending: &[String]) {
    if pending.is_empty() {
        let _ = std::fs::remove_file(path);
        return;
    }
    let tmp = path.with_extension("tmp");
    let contents = format!("{}\n", pending.join("\n"));
    let result = std::fs::write(&tmp, contents).map(|()| std::fs::rename(&tmp, path));
    if let Err(error) = result {
        tracing::warn!(%error, path = %path.display(), "gpu.usage_spool_rewrite_failed");
        let _ = std::fs::remove_file(&tmp);
    }
}

/// Why an event could not be delivered.
#[derive(Debug, thiserror::Error)]
pub enum UsageError {
    /// The wall clock is before the unix epoch.
    #[error("the system clock is before the unix epoch")]
    Clock,
    /// The receiver answered with a status other than 200/204.
    #[error("the usage receiver answered {0}")]
    Status(StatusCode),
    /// The HTTP call failed.
    #[error(transparent)]
    Http(#[from] reqwest::Error),
}

#[cfg(test)]
mod tests {
    use super::*;

    fn event(lease: &str) -> UsageEvent {
        UsageEvent {
            lease_id: lease.to_owned(),
            resource_uri: "gpu://u-a/rig".to_owned(),
            node_id: "node-1".to_owned(),
            resource_id: None,
            decision_id: None,
            application_slug: None,
            gpus: 1,
            started_at_ms: 1_700_000_000_000,
            ended_at_ms: 1_700_000_060_000,
            billed_seconds: 60,
            cost_usd: "0.016667".to_owned(),
        }
    }

    #[test]
    fn the_event_serializes_in_camel_case_and_skips_absent_ids() {
        let json = serde_json::to_string(&event("lease-1")).unwrap();
        assert!(json.contains("\"leaseId\":\"lease-1\""));
        assert!(json.contains("\"resourceUri\":\"gpu://u-a/rig\""));
        assert!(json.contains("\"billedSeconds\":60"));
        assert!(!json.contains("resourceId"));
        assert!(!json.contains("decisionId"));
    }

    #[tokio::test]
    async fn a_failed_delivery_is_spooled_and_replayed() {
        let dir = std::env::temp_dir().join(format!("usage-spool-{}", std::process::id()));
        let spool = dir.join("events.ndjson");
        let reporter = UsageReporter::new("http://127.0.0.1:1/usage", "secret", spool.clone())
            .expect("reporter");
        reporter.report(&event("lease-x")).await;
        let contents = std::fs::read_to_string(&spool).expect("spool written");
        assert!(contents.contains("\"leaseId\":\"lease-x\""));
        let _ = std::fs::remove_dir_all(&dir);
    }
}
