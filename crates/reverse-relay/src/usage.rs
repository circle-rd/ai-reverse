//! Signed usage events for finished GPU jobs.
//!
//! Every job that accrued a cost is reported to the application that owns the resource
//! accounting (raiversed); a delivery failure is spooled to a bounded on-disk file and
//! retried until the receiver confirms it. Delivery is idempotent: the receiver
//! deduplicates on `leaseId`.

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
/// Bound on the flush that runs while the relay shuts down.
const FINAL_FLUSH_TIMEOUT: Duration = Duration::from_secs(5);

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
    /// Serializes every access to the spool file. It is taken inside the blocking
    /// operations, never across an `await`: a flush cancelled by its timeout cannot let an
    /// append slip between the read of the batch and the rewrite that follows.
    spool: Arc<std::sync::Mutex<()>>,
    /// Serializes flushes, so two of them cannot deliver the same lines twice.
    flushing: Mutex<()>,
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
            spool: Arc::new(std::sync::Mutex::new(())),
            flushing: Mutex::new(()),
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
        let _flushing = self.flushing.lock().await;
        // The batch is read under the file lock and delivered without it, so a failing
        // receiver cannot block the jobs that are still reporting.
        let read = {
            let lock = self.spool.clone();
            let path = self.spool_path.clone();
            blocking(move || {
                let _guard = lock.lock().expect("the spool lock is never poisoned");
                read_spool(&path)
            })
            .await
        };
        let (batch, consumed) = match read {
            Ok(Some(contents)) => (lines_of(&contents), contents.len()),
            Ok(None) => return,
            Err(error) => {
                tracing::warn!(%error, path = %self.spool_path.display(), "gpu.usage_spool_unreadable");
                return;
            }
        };
        let mut pending: Vec<String> = Vec::new();
        for line in &batch {
            match self.send(line.as_bytes()).await {
                Ok(()) => {}
                Err(error) => {
                    tracing::warn!(%error, "gpu.usage_spool_retry_failed");
                    pending.push(line.clone());
                }
            }
        }
        // The commit keeps what failed plus every event spooled while the batch was in
        // flight, and it runs to completion even when this future is dropped.
        let committed = {
            let lock = self.spool.clone();
            let path = self.spool_path.clone();
            blocking(move || {
                let _guard = lock.lock().expect("the spool lock is never poisoned");
                let appended = match read_spool(&path)? {
                    Some(contents) => contents.get(consumed..).unwrap_or_default().to_owned(),
                    None => String::new(),
                };
                let mut keep = pending;
                keep.extend(lines_of(&appended));
                replace_spool(&path, &keep)
            })
            .await
        };
        if let Err(error) = committed {
            tracing::warn!(%error, path = %self.spool_path.display(), "gpu.usage_spool_rewrite_failed");
        }
    }

    /// Retries the spool until shutdown.
    pub async fn run(self: Arc<Self>, mut shutdown: tokio::sync::watch::Receiver<bool>) {
        let mut ticker = tokio::time::interval(FLUSH_INTERVAL);
        loop {
            tokio::select! {
                _ = ticker.tick() => self.flush_spool().await,
                changed = shutdown.changed() => {
                    // A closed channel means every sender is gone: nothing is left to serve.
                    if changed.is_err() || *shutdown.borrow() {
                        if tokio::time::timeout(FINAL_FLUSH_TIMEOUT, self.flush_spool()).await.is_err() {
                            tracing::warn!("gpu.usage_final_flush_timeout");
                        }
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
        let lock = self.spool.clone();
        let path = self.spool_path.clone();
        let body = body.to_vec();
        match blocking(move || {
            let _guard = lock.lock().expect("the spool lock is never poisoned");
            append_spooled(&path, &body)
        })
        .await
        {
            Ok(true) => {}
            Ok(false) => tracing::error!(
                path = %self.spool_path.display(),
                "gpu.usage_spool_full_event_dropped"
            ),
            Err(error) => tracing::error!(
                %error,
                path = %self.spool_path.display(),
                "gpu.usage_spool_write_failed"
            ),
        }
    }
}

/// The non-empty lines of a spool file.
fn lines_of(contents: &str) -> Vec<String> {
    contents
        .lines()
        .map(str::trim)
        .filter(|line| !line.is_empty())
        .map(str::to_owned)
        .collect()
}

/// Appends one event; `Ok(false)` when the cap would be exceeded.
fn append_spooled(path: &Path, body: &[u8]) -> io::Result<bool> {
    use std::io::Write;

    let size = std::fs::metadata(path).map(|meta| meta.len()).unwrap_or(0);
    // The newline is stored with the event, so it counts against the cap.
    if size + body.len() as u64 + 1 > MAX_SPOOL_BYTES {
        return Ok(false);
    }
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent)?;
    }
    let mut file = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(path)?;
    file.write_all(body)?;
    file.write_all(b"\n")?;
    file.sync_all()?;
    Ok(true)
}

/// Replaces the spool with the undelivered lines, or removes it when empty.
fn replace_spool(path: &Path, pending: &[String]) -> io::Result<()> {
    use std::io::Write;

    if pending.is_empty() {
        return match std::fs::remove_file(path) {
            Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
            other => other,
        };
    }
    let tmp = path.with_extension("tmp");
    let result = (|| {
        let mut file = std::fs::File::create(&tmp)?;
        file.write_all(format!("{}\n", pending.join("\n")).as_bytes())?;
        // Without the sync, a crash right after the rename can leave an empty spool.
        file.sync_all()?;
        std::fs::rename(&tmp, path)
    })();
    if result.is_err() {
        let _ = std::fs::remove_file(&tmp);
    }
    result
}

/// Reads the spool; `None` when it does not exist.
fn read_spool(path: &Path) -> io::Result<Option<String>> {
    match std::fs::read_to_string(path) {
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
        other => other.map(Some),
    }
}

/// Runs one filesystem operation off the async workers.
async fn blocking<T, F>(operation: F) -> io::Result<T>
where
    F: FnOnce() -> io::Result<T> + Send + 'static,
    T: Send + 'static,
{
    match tokio::task::spawn_blocking(operation).await {
        Ok(result) => result,
        Err(error) => Err(io::Error::other(format!("spool task failed: {error}"))),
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
    use std::convert::Infallible;

    use bytes::Bytes;
    use http::{Request, Response};
    use http_body_util::BodyExt;
    use hyper::body::Incoming;
    use hyper::service::service_fn;
    use hyper_util::rt::TokioIo;
    use reverse_core::body::full;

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

    /// A receiver that answers 204 and keeps every body it was sent.
    async fn receiver() -> (String, Arc<std::sync::Mutex<Vec<String>>>) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind");
        let addr = listener.local_addr().expect("addr");
        let received = Arc::new(std::sync::Mutex::new(Vec::new()));
        let seen = received.clone();
        tokio::spawn(async move {
            while let Ok((stream, _)) = listener.accept().await {
                let seen = seen.clone();
                tokio::spawn(async move {
                    let service = service_fn(move |request: Request<Incoming>| {
                        let seen = seen.clone();
                        async move {
                            let body = request
                                .into_body()
                                .collect()
                                .await
                                .expect("body")
                                .to_bytes();
                            seen.lock()
                                .expect("received")
                                .push(String::from_utf8_lossy(&body).into_owned());
                            Ok::<_, Infallible>(
                                Response::builder()
                                    .status(StatusCode::NO_CONTENT)
                                    .body(full(Bytes::new()))
                                    .expect("response"),
                            )
                        }
                    });
                    let _ = hyper::server::conn::http1::Builder::new()
                        .serve_connection(TokioIo::new(stream), service)
                        .await;
                });
            }
        });
        (format!("http://{addr}/usage"), received)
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
    async fn a_failed_delivery_is_spooled() {
        let dir = tempfile::tempdir().expect("temp dir");
        let spool = dir.path().join("events.ndjson");
        let reporter = UsageReporter::new("http://127.0.0.1:1/usage", "secret", spool.clone())
            .expect("reporter");
        reporter.report(&event("lease-x")).await;
        let contents = std::fs::read_to_string(&spool).expect("spool written");
        assert!(contents.contains("\"leaseId\":\"lease-x\""));
    }

    #[tokio::test]
    async fn a_spooled_event_is_replayed_when_the_receiver_answers() {
        let dir = tempfile::tempdir().expect("temp dir");
        let spool = dir.path().join("events.ndjson");
        let offline = UsageReporter::new("http://127.0.0.1:1/usage", "secret", spool.clone())
            .expect("reporter");
        offline.report(&event("lease-replay")).await;
        assert!(spool.exists(), "the failed delivery is spooled");

        let (url, received) = receiver().await;
        let reporter = UsageReporter::new(&url, "secret", spool.clone()).expect("reporter");
        reporter.flush_spool().await;

        let bodies = received.lock().expect("received");
        assert_eq!(bodies.len(), 1);
        assert!(bodies[0].contains("\"leaseId\":\"lease-replay\""));
        assert!(!spool.exists(), "a delivered event leaves no spool");
    }

    #[tokio::test]
    async fn the_spool_refuses_an_event_that_would_exceed_its_cap() {
        let dir = tempfile::tempdir().expect("temp dir");
        let spool = dir.path().join("events.ndjson");
        std::fs::write(&spool, vec![b'x'; MAX_SPOOL_BYTES as usize]).expect("filled spool");
        let reporter = UsageReporter::new("http://127.0.0.1:1/usage", "secret", spool.clone())
            .expect("reporter");
        reporter.report(&event("lease-full")).await;
        assert_eq!(
            std::fs::metadata(&spool).expect("spool").len(),
            MAX_SPOOL_BYTES
        );
    }
}
