//! The `/_agent/gpu*` surface served through the relay tunnel.

use std::convert::Infallible;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use http::{Method, Request, Response, StatusCode, header};
use http_body_util::{BodyExt, Limited};
use hyper::body::Incoming;
use reverse_agent::tunnel::{HandlerFuture, TunnelHandler};
use reverse_core::body::{ProxyBody, empty, full};
use reverse_core::forward::error_response;
use reverse_core::wire::{
    GPU_CANCEL_SUFFIX, GPU_INFO_PATH, GPU_JOBS_PATH, GpuEvent, GpuInfo, GpuJobRequest,
    PythonVersion,
};

use crate::events;
use crate::jobs::{CancelOutcome, JobManager, JobRejection};

/// Routes relay-initiated GPU requests. It is only reachable through the
/// tunnel; the relay has already verified the user token.
pub struct GpuHandler {
    info: Arc<GpuInfo>,
    manager: Arc<JobManager>,
    max_job_bytes: usize,
}

impl GpuHandler {
    /// Builds the handler for a node description and its job manager.
    #[must_use]
    pub fn new(info: Arc<GpuInfo>, manager: Arc<JobManager>, max_job_bytes: usize) -> Self {
        Self {
            info,
            manager,
            max_job_bytes,
        }
    }

    /// The device indexes this node offers, for request validation.
    #[must_use]
    pub fn indexes(&self) -> Vec<u32> {
        self.info.gpus.iter().map(|gpu| gpu.index).collect()
    }

    async fn route(&self, request: Request<Incoming>) -> Response<ProxyBody> {
        match (request.method(), request.uri().path()) {
            (&Method::GET, GPU_INFO_PATH) => match serde_json::to_vec(&*self.info) {
                Ok(json) => json_response(StatusCode::OK, json),
                Err(_) => error_response(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "internal",
                    "internal error",
                ),
            },
            (&Method::POST, GPU_JOBS_PATH) => self.submit(request).await,
            (&Method::POST, path) => match job_id(path) {
                Some(id) => self.cancel(id).await,
                None => not_found(),
            },
            _ => not_found(),
        }
    }

    async fn submit(&self, request: Request<Incoming>) -> Response<ProxyBody> {
        let body = Limited::new(request.into_body(), self.max_job_bytes);
        let bytes = match body.collect().await {
            Ok(collected) => collected.to_bytes(),
            Err(_) => {
                return error_response(
                    StatusCode::PAYLOAD_TOO_LARGE,
                    "job_too_large",
                    "the job body exceeds the node limit",
                );
            }
        };
        let job: GpuJobRequest = match serde_json::from_slice(&bytes) {
            Ok(job) => job,
            Err(_) => {
                return error_response(
                    StatusCode::BAD_REQUEST,
                    "invalid_job",
                    "the job request is invalid",
                );
            }
        };
        if let Some(version) = job.python_version
            && !offers_python(&self.info.python_versions, version)
        {
            return error_response(
                StatusCode::BAD_REQUEST,
                "unsupported_python",
                "the node does not offer this Python runtime",
            );
        }
        let indexes = self.indexes();
        match self.manager.start(job, &indexes).await {
            Ok(events) => ndjson(events),
            Err(JobRejection::Busy) => error_response(
                StatusCode::TOO_MANY_REQUESTS,
                "node_busy",
                "the node is at capacity",
            ),
            Err(JobRejection::Duplicate) => error_response(
                StatusCode::CONFLICT,
                "lease_running",
                "the lease is already running",
            ),
            Err(JobRejection::Invalid(_)) => error_response(
                StatusCode::BAD_REQUEST,
                "invalid_job",
                "the job request is invalid",
            ),
        }
    }

    async fn cancel(&self, id: &str) -> Response<ProxyBody> {
        match self
            .manager
            .cancel_and_wait(id, std::time::Duration::from_secs(30))
            .await
        {
            CancelOutcome::Done => {
                let mut response = Response::new(empty());
                *response.status_mut() = StatusCode::NO_CONTENT;
                response
            }
            CancelOutcome::TimedOut => error_response(
                StatusCode::GATEWAY_TIMEOUT,
                "cancel_timeout",
                "the job did not stop in time",
            ),
            CancelOutcome::Unknown => {
                error_response(StatusCode::NOT_FOUND, "unknown_lease", "unknown lease")
            }
        }
    }
}

impl TunnelHandler for GpuHandler {
    fn on_disconnect(&self) -> Pin<Box<dyn Future<Output = ()> + Send + '_>> {
        let manager = self.manager.clone();
        Box::pin(async move {
            let cancelled = manager.cancel_all(std::time::Duration::from_secs(15)).await;
            if cancelled > 0 {
                tracing::warn!(cancelled, "gpu.tunnel_lost_jobs_cancelled");
            }
        })
    }

    fn handle(&self, request: Request<Incoming>) -> HandlerFuture {
        let info = self.info.clone();
        let manager = self.manager.clone();
        let max = self.max_job_bytes;
        Box::pin(async move {
            let handler = GpuHandler::new(info, manager, max);
            let response = handler.route(request).await;
            Ok::<Response<ProxyBody>, Infallible>(response)
        })
    }
}

/// `/_agent/gpu/jobs/{id}/cancel` → `{id}`, when the prefix and suffix match.
fn job_id(path: &str) -> Option<&str> {
    let rest = path.strip_prefix(GPU_JOBS_PATH)?.strip_prefix('/')?;
    let id = rest.strip_suffix(GPU_CANCEL_SUFFIX)?;
    (!id.is_empty() && !id.contains('/')).then_some(id)
}

/// Whether this node offers the runtime a job asks for.
fn offers_python(offered: &[PythonVersion], version: PythonVersion) -> bool {
    offered.contains(&version)
}

fn ndjson(events: tokio::sync::mpsc::Receiver<GpuEvent>) -> Response<ProxyBody> {
    let mut response = Response::new(events::body(events));
    response.headers_mut().insert(
        header::CONTENT_TYPE,
        header::HeaderValue::from_static("application/x-ndjson"),
    );
    response.headers_mut().insert(
        header::CACHE_CONTROL,
        header::HeaderValue::from_static("no-store"),
    );
    response
}

fn json_response(status: StatusCode, json: Vec<u8>) -> Response<ProxyBody> {
    let mut response = Response::new(full(json));
    *response.status_mut() = status;
    response.headers_mut().insert(
        header::CONTENT_TYPE,
        header::HeaderValue::from_static("application/json"),
    );
    response
}

fn not_found() -> Response<ProxyBody> {
    error_response(
        StatusCode::NOT_FOUND,
        "route_not_allowed",
        "route is not served by this node",
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::jobs::JobManager;
    use reverse_core::wire::{GpuDevice, GpuInfo, PythonVersion};

    fn info() -> Arc<GpuInfo> {
        Arc::new(GpuInfo {
            resource_name: "rig-a".to_owned(),
            gpus: vec![GpuDevice {
                index: 0,
                name: "Fake".to_owned(),
                vram_mb: 24 * 1024,
            }],
            max_jobs: 1,
            python_versions: vec![PythonVersion::Py314],
            hardware: None,
        })
    }

    #[tokio::test]
    async fn on_disconnect_cancels_running_jobs() {
        use crate::jobs::{JobRuntime, JobSpec, RuntimeError};
        use reverse_core::wire::GpuJobRequest;
        use std::sync::atomic::{AtomicBool, Ordering};
        use tokio::sync::{mpsc, watch};
        struct Hang {
            cancelled: Arc<AtomicBool>,
        }
        impl JobRuntime for Hang {
            fn run(
                &self,
                _spec: JobSpec,
                events: mpsc::Sender<reverse_core::wire::GpuEvent>,
                cancel: watch::Receiver<bool>,
            ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<(), RuntimeError>> + Send>>
            {
                let cancelled = self.cancelled.clone();
                Box::pin(async move {
                    let _ = events
                        .send(reverse_core::wire::GpuEvent::Started { lease_secs: 0 })
                        .await;
                    let mut cancel = cancel;
                    loop {
                        if *cancel.borrow() {
                            cancelled.store(true, Ordering::SeqCst);
                            return Err(RuntimeError::Cancelled);
                        }
                        if cancel.changed().await.is_err() {
                            cancelled.store(true, Ordering::SeqCst);
                            return Err(RuntimeError::Cancelled);
                        }
                    }
                })
            }
        }
        let cancelled = Arc::new(AtomicBool::new(false));
        let manager = Arc::new(JobManager::new(
            Arc::new(Hang {
                cancelled: cancelled.clone(),
            }),
            crate::jobs::JobLimits {
                max_code_bytes: 1024,
                max_jobs: 1,
                max_timeout: std::time::Duration::from_secs(60),
                max_gpus: 1,
                default_python: PythonVersion::Py314,
            },
        ));
        let handler = GpuHandler::new(info(), manager.clone(), 1024);
        manager
            .start(
                GpuJobRequest {
                    code: "return 1".to_owned(),
                    args: "W1tdLHt9XQ".to_owned(),
                    gpus: 1,
                    timeout_secs: 30,
                    lease_id: "lease-1".to_owned(),
                    gpu_indexes: vec![0],
                    python_version: None,
                },
                &[0],
            )
            .await
            .expect("admit");
        handler.on_disconnect().await;
        assert!(cancelled.load(Ordering::SeqCst));
    }

    #[test]
    fn the_cancel_path_parses_only_its_own_shape() {
        assert_eq!(job_id("/_agent/gpu/jobs/lease-1/cancel"), Some("lease-1"));
        assert_eq!(job_id("/_agent/gpu/jobs//cancel"), None);
        assert_eq!(job_id("/_agent/gpu/jobs/a/b/cancel"), None);
        assert_eq!(job_id("/_agent/gpu/jobs/lease-1"), None);
        assert_eq!(job_id("/_agent/gpu"), None);
    }

    #[test]
    fn a_node_answers_only_for_the_runtimes_it_offers() {
        let offered = [PythonVersion::Py312, PythonVersion::Py314];
        assert!(offers_python(&offered, PythonVersion::Py312));
        assert!(offers_python(&offered, PythonVersion::Py314));
        assert!(!offers_python(&offered, PythonVersion::Py313));
        assert!(!offers_python(&[], PythonVersion::Py314));
    }
}
