//! The public GPU job surface: `POST /gpu/v1/jobs` and cancels.

use std::convert::Infallible;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use futures_util::stream;
use http::{Method, Request, Response, StatusCode, header};
use http_body_util::{BodyExt, Limited, StreamBody};
use hyper::body::Incoming;
use reverse_core::body::{BodyError, ProxyBody, empty, full};
use reverse_core::forward::error_response;
use reverse_core::wire::{
    GPU_AUTO_URI, GPU_CANCEL_ROUTE_PREFIX, GPU_JOBS_PATH, GPU_JOBS_ROUTE, GpuJobRequest,
    GpuJobSubmission, TUNNEL_AUTHORITY, X_RAIVERSED_PYTHON, valid_gpu_resource_uri,
};
use tokio::sync::mpsc;

use crate::auth::AuthState;
use crate::gpu::authz::{Decision, MachineClient};
use crate::gpu::billing;
use crate::gpu::registry::{AcquireError, GpuAsk, GpuLimits, GpuRegistry, GpuRoute};
use crate::usage::UsageReporter;

const MAX_GPUS_PER_JOB: u32 = 8;
const DEFAULT_TIMEOUT_SECS: u64 = 300;
const SUBMIT_TIMEOUT: Duration = Duration::from_secs(10);
const JOB_ID_MAX: usize = 128;

/// State of the public GPU API.
pub struct GpuApiState {
    /// Verifies consumer tokens.
    pub auth: Arc<AuthState>,
    /// Connected nodes and leases.
    pub registry: Arc<GpuRegistry>,
    /// Admission limits.
    pub limits: GpuLimits,
    /// auth-service and wallet client.
    pub machine: Arc<MachineClient>,
    /// Scope a consumer token must carry.
    pub scope: String,
    /// How long a submission waits for a free node.
    pub queue_wait: Duration,
    /// Billing period.
    pub billing_tick: Duration,
    /// Hard cap on a job timeout.
    pub lease_cap: Duration,
    /// Largest public job body.
    pub max_job_bytes: usize,
    /// Idle bound on reading the public job body.
    pub body_timeout: Duration,
    /// Top-up page, included in a 402 answer.
    pub topup_url: Option<String>,
    /// Reports finished jobs to the application that bills them.
    pub usage: Arc<UsageReporter>,
}

/// Routes a GPU request; `None` when the path is not the GPU API.
pub async fn handle(
    request: Request<Incoming>,
    state: Arc<GpuApiState>,
) -> Option<Result<Response<ProxyBody>, Infallible>> {
    let method = request.method().clone();
    let path = request.uri().path().to_owned();
    let response = if method == Method::POST && path == GPU_JOBS_ROUTE {
        submit(request, state).await
    } else if method == Method::DELETE {
        match lease_of(&path) {
            Some(lease) => cancel(request, state, lease).await,
            None => not_found(),
        }
    } else {
        not_found()
    };
    Some(Ok(response))
}

async fn submit(request: Request<Incoming>, state: Arc<GpuApiState>) -> Response<ProxyBody> {
    let (consumer, token) = match state
        .auth
        .authenticate_consumer(request.headers(), &state.scope)
        .await
    {
        Ok(identity) => identity,
        Err(error) => {
            tracing::info!(%error, "gpu.consumer_rejected");
            return unauthorized();
        }
    };
    let body = match tokio::time::timeout(
        state.body_timeout,
        Limited::new(request.into_body(), state.max_job_bytes).collect(),
    )
    .await
    {
        Ok(Ok(collected)) => collected.to_bytes(),
        Ok(Err(_)) => {
            return error_response(
                StatusCode::PAYLOAD_TOO_LARGE,
                "job_too_large",
                "the job body exceeds the relay limit",
            );
        }
        Err(_) => {
            return error_response(
                StatusCode::REQUEST_TIMEOUT,
                "request_timeout",
                "the job body was not received in time",
            );
        }
    };
    let submission: GpuJobSubmission = match serde_json::from_slice(&body) {
        Ok(submission) => submission,
        Err(_) => {
            return error_response(
                StatusCode::BAD_REQUEST,
                "invalid_job",
                "the job request is invalid",
            );
        }
    };
    if submission.gpus == 0 || submission.gpus > MAX_GPUS_PER_JOB {
        return error_response(
            StatusCode::BAD_REQUEST,
            "invalid_job",
            "gpus must be between 1 and 8",
        );
    }
    let candidates = match resolve_candidates(&state, &token, &submission).await {
        Ok(candidates) => candidates,
        Err(response) => return response,
    };
    let timeout = submission
        .timeout_secs
        .unwrap_or(DEFAULT_TIMEOUT_SECS)
        .clamp(1, state.lease_cap.as_secs());
    let Some(lease_id) = new_lease_id() else {
        return error_response(
            StatusCode::INTERNAL_SERVER_ERROR,
            "internal",
            "internal error",
        );
    };
    let ask = GpuAsk {
        gpus: submission.gpus,
        python: submission.python_version,
    };
    // An auto job falls back to the next candidate when the resource it ranked first filled
    // up in between; an explicit resource keeps its own answers.
    let mut granted: Option<(String, Decision, GpuRoute)> = None;
    let mut python_missing: Option<String> = None;
    let mut wallet_checked = false;
    let mut checked = 0_usize;
    let mut denied = 0_usize;
    let mut authorize_failed = false;
    for (index, resource) in candidates.resources.iter().enumerate() {
        if submission.gpus > state.registry.max_gpus(resource) {
            if !candidates.auto {
                return error_response(
                    StatusCode::BAD_REQUEST,
                    "gpus_exceed_resource_limit",
                    "the resource owner allows fewer GPUs per job",
                );
            }
            continue;
        }
        let decision = match state.machine.authorize(&token, resource).await {
            Ok(decision) => {
                checked += 1;
                decision
            }
            Err(error) => {
                tracing::warn!(%error, resource = %resource, "gpu.authorize_failed");
                authorize_failed = true;
                if !candidates.auto {
                    return error_response(
                        StatusCode::BAD_GATEWAY,
                        "authorization_unavailable",
                        "the resource could not be checked",
                    );
                }
                continue;
            }
        };
        if decision.decision != "allow" {
            denied += 1;
            if !candidates.auto {
                return error_response(
                    StatusCode::FORBIDDEN,
                    "denied",
                    "the resource denied the job",
                );
            }
            continue;
        }
        if !wallet_checked {
            let wallet = match state.machine.wallet(&consumer.sub).await {
                Ok(wallet) => wallet,
                Err(error) => {
                    tracing::warn!(%error, resource = %resource, "gpu.wallet_unavailable");
                    return error_response(
                        StatusCode::BAD_GATEWAY,
                        "wallet_unavailable",
                        "the wallet could not be checked",
                    );
                }
            };
            if !wallet.can_spend {
                return insufficient(&state, &wallet.balance);
            }
            wallet_checked = true;
        }
        // Only the best candidate waits for capacity; a later one is a fallback.
        let wait = if index == 0 {
            state.queue_wait
        } else {
            Duration::ZERO
        };
        match state
            .registry
            .acquire_with_python(resource, ask, &consumer.sub, &lease_id, state.limits, wait)
            .await
        {
            Ok(route) => {
                granted = Some((resource.clone(), decision, route));
                break;
            }
            Err(AcquireError::PythonUnavailable) => python_missing = Some(resource.clone()),
            Err(AcquireError::UnknownResource | AcquireError::Full) => {}
            Err(
                AcquireError::QueueFull | AcquireError::PerUserLimit | AcquireError::TooManyGpus,
            ) => {
                return error_response(
                    StatusCode::TOO_MANY_REQUESTS,
                    "resource_busy",
                    "the resource has no capacity for this caller now",
                );
            }
        }
    }
    let Some((resource, decision, route)) = granted else {
        return match (candidates.auto, python_missing) {
            (false, Some(resource)) => python_unavailable(&state, &resource),
            (false, None) => resource_unavailable(),
            // An auto job that never found a resource says why: a check that could not be
            // made is not a lack of capacity.
            (true, _) if authorize_failed => error_response(
                StatusCode::BAD_GATEWAY,
                "authorization_unavailable",
                "the resources could not be checked",
            ),
            (true, _) if checked > 0 && denied == checked => error_response(
                StatusCode::FORBIDDEN,
                "denied",
                "the resources denied the job",
            ),
            (true, _) => gpu_unavailable(),
        };
    };
    let mut sender = route.sender.clone();
    let job = GpuJobRequest {
        lease_id: lease_id.clone(),
        code: submission.code,
        args: submission.args,
        gpus: submission.gpus,
        timeout_secs: timeout,
        gpu_indexes: route.gpus.clone(),
        python_version: submission.python_version,
    };
    let payload = match serde_json::to_vec(&job) {
        Ok(payload) => payload,
        Err(_) => {
            return error_response(
                StatusCode::INTERNAL_SERVER_ERROR,
                "internal",
                "internal error",
            );
        }
    };
    let outgoing = match Request::builder()
        .method(Method::POST)
        .uri(format!("http://{TUNNEL_AUTHORITY}{GPU_JOBS_PATH}"))
        .header(header::CONTENT_TYPE, "application/json")
        .body(full(Bytes::from(payload)))
    {
        Ok(outgoing) => outgoing,
        Err(_) => {
            return error_response(
                StatusCode::INTERNAL_SERVER_ERROR,
                "internal",
                "internal error",
            );
        }
    };
    let response = match tokio::time::timeout(SUBMIT_TIMEOUT, sender.send_request(outgoing)).await {
        Ok(Ok(response)) if response.status() == StatusCode::OK => response,
        Ok(Ok(response)) if response.status() == StatusCode::BAD_REQUEST => {
            return error_response(
                StatusCode::BAD_REQUEST,
                "invalid_job",
                "the GPU node rejected the job",
            );
        }
        Ok(Ok(_)) | Ok(Err(_)) | Err(_) => {
            // The node may have started the sandbox before the failure; do not
            // leak it onto the GPUs, release the lease once the node stops it.
            tracing::warn!(resource = %resource, %lease_id, "gpu.node_submit_failed");
            let _ = billing::send_cancel(&route.sender, &lease_id).await;
            return error_response(
                StatusCode::BAD_GATEWAY,
                "node_unavailable",
                "the GPU node could not start the job",
            );
        }
    };

    let (stop, stopped) = mpsc::channel(1);
    let streaming = finishing(response.into_body(), stop);
    let Some(application_slug) = decision.application_slug.clone() else {
        tracing::error!(resource = %resource, %lease_id, "gpu.authorize_allow_without_application");
        return error_response(
            StatusCode::BAD_GATEWAY,
            "authorization_unavailable",
            "the resource could not be checked",
        );
    };
    let price = state
        .registry
        .price(&resource)
        .and_then(|raw| raw.parse::<f64>().ok())
        .filter(|price| *price > 0.0);
    let plan = billing::BillingPlan {
        wallet: state.machine.clone(),
        consumer: consumer.sub.clone(),
        application_slug,
        decision: decision.clone(),
        lease_id: lease_id.clone(),
        node_id: route.node_id.clone(),
        gpus: job.gpus as usize,
        route,
        price,
        billing_tick: state.billing_tick,
        usage: state.usage.clone(),
        started_at_ms: std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_millis() as u64)
            .unwrap_or(0),
    };
    tokio::spawn(billing::billing(plan, stopped));
    tracing::info!(resource = %resource, %lease_id, user = %consumer.sub, gpus = job.gpus, "gpu.job_started");

    let mut answer = Response::new(streaming);
    answer.headers_mut().insert(
        header::CONTENT_TYPE,
        header::HeaderValue::from_static("application/x-ndjson"),
    );
    answer.headers_mut().insert(
        header::CACHE_CONTROL,
        header::HeaderValue::from_static("no-store"),
    );
    if let Some(version) = submission.python_version {
        answer.headers_mut().insert(
            header::HeaderName::from_static(X_RAIVERSED_PYTHON),
            header::HeaderValue::from_static(version.as_str()),
        );
    }
    answer
}

async fn cancel(
    request: Request<Incoming>,
    state: Arc<GpuApiState>,
    lease_id: &str,
) -> Response<ProxyBody> {
    let (consumer, _token) = match state
        .auth
        .authenticate_consumer(request.headers(), &state.scope)
        .await
    {
        Ok(identity) => identity,
        Err(_) => return unauthorized(),
    };
    let Some(found) = state.registry.lease(lease_id) else {
        return error_response(StatusCode::NOT_FOUND, "unknown_lease", "unknown lease");
    };
    if found.owner_sub != consumer.sub {
        return error_response(StatusCode::NOT_FOUND, "unknown_lease", "unknown lease");
    }
    let cancelled = billing::send_cancel(&found.sender, lease_id).await;
    if !cancelled {
        return error_response(
            StatusCode::BAD_GATEWAY,
            "node_unavailable",
            "the GPU node did not accept the cancellation",
        );
    }
    let mut response = Response::new(empty());
    *response.status_mut() = StatusCode::ACCEPTED;
    response
}

/// Completes a body from a node, signalling the billing task when it ends. A
/// dropped body drops the sender, which the task treats as a disconnected client.
fn finishing(body: Incoming, stop: mpsc::Sender<()>) -> ProxyBody {
    let frames = stream::unfold((body, stop), |(mut body, stop)| async move {
        match body.frame().await {
            None => {
                let _ = stop.send(()).await;
                None
            }
            Some(Ok(frame)) => Some((Ok::<_, BodyError>(frame), (body, stop))),
            Some(Err(error)) => Some((Err(BodyError::Stream(error)), (body, stop))),
        }
    });
    StreamBody::new(frames).boxed_unsync()
}

/// Validates the `context` field of a GPU job: `mine` (default), `worldwide`, or `org:<id>`.
fn context_pool(context: Option<&str>) -> Result<Option<&str>, ()> {
    match context {
        None | Some("mine") => Ok(Some("@user")),
        Some("worldwide") => Ok(None),
        Some(value) => match value.strip_prefix("org:") {
            Some(id)
                if !id.is_empty()
                    && id.len() <= 128
                    && id
                        .bytes()
                        .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_') =>
            {
                Ok(Some(id))
            }
            _ => Err(()),
        },
    }
}

/// The resources a job may run on, best first.
struct Candidates {
    resources: Vec<String>,
    /// Whether the caller asked for `gpu://auto`, so a filled resource falls back.
    auto: bool,
}

/// Picks the resources for a job: the explicit URI as-is, or every accessible online resource
/// that can serve it, cheapest first.
async fn resolve_candidates(
    state: &GpuApiState,
    token: &str,
    submission: &GpuJobSubmission,
) -> Result<Candidates, Response<ProxyBody>> {
    if submission.resource != GPU_AUTO_URI {
        if valid_gpu_resource_uri(&submission.resource) {
            return Ok(Candidates {
                resources: vec![submission.resource.clone()],
                auto: false,
            });
        }
        return Err(error_response(
            StatusCode::BAD_REQUEST,
            "invalid_resource",
            "the resource must be a gpu://u-<user>/<name> URI or gpu://auto",
        ));
    }
    let pool_filter = match context_pool(submission.context.as_deref()) {
        Ok(pool) => pool,
        Err(()) => {
            return Err(error_response(
                StatusCode::BAD_REQUEST,
                "invalid_context",
                "context must be 'mine', 'worldwide' or 'org:<id>'",
            ));
        }
    };
    let accessible = match state.machine.accessible_resources(token, pool_filter).await {
        Ok(candidates) => candidates,
        Err(error) => {
            tracing::warn!(%error, "gpu.accessible_resources_failed");
            return Err(error_response(
                StatusCode::BAD_GATEWAY,
                "authorization_unavailable",
                "the caller's resources could not be listed",
            ));
        }
    };
    if accessible.is_empty() {
        return Err(error_response(
            StatusCode::FORBIDDEN,
            "no_accessible_gpu",
            "no GPU resource is shared with you in this context",
        ));
    }
    let ranked = state
        .registry
        .rank_auto(&accessible, submission.gpus, submission.python_version);
    if ranked.is_empty() {
        return Err(gpu_unavailable());
    }
    Ok(Candidates {
        resources: ranked,
        auto: true,
    })
}

fn lease_of(path: &str) -> Option<&str> {
    let lease = path.strip_prefix(GPU_CANCEL_ROUTE_PREFIX)?;
    (!lease.is_empty()
        && lease.len() <= JOB_ID_MAX
        && !lease.contains('/')
        && lease
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_')))
    .then_some(lease)
}

fn new_lease_id() -> Option<String> {
    let mut bytes = [0_u8; 16];
    ring::rand::SecureRandom::fill(&ring::rand::SystemRandom::new(), &mut bytes).ok()?;
    Some(bytes.iter().map(|b| format!("{b:02x}")).collect())
}

fn unauthorized() -> Response<ProxyBody> {
    let mut response = error_response(
        StatusCode::UNAUTHORIZED,
        "invalid_token",
        "the access token is missing, invalid, expired or lacks the GPU scope",
    );
    response.headers_mut().insert(
        header::WWW_AUTHENTICATE,
        header::HeaderValue::from_static("Bearer"),
    );
    response
}

fn insufficient(state: &GpuApiState, balance: &str) -> Response<ProxyBody> {
    let body = serde_json::json!({
        "canSpend": false,
        "balance": balance,
        "topupUrl": state.topup_url,
        "reason": "insufficient_funds",
    });
    let mut response = Response::new(full(Bytes::from(body.to_string())));
    *response.status_mut() = StatusCode::PAYMENT_REQUIRED;
    response.headers_mut().insert(
        header::CONTENT_TYPE,
        header::HeaderValue::from_static("application/json"),
    );
    response
}

fn resource_unavailable() -> Response<ProxyBody> {
    let mut response = error_response(
        StatusCode::SERVICE_UNAVAILABLE,
        "resource_unavailable",
        "no GPU node is connected to this resource",
    );
    response
        .headers_mut()
        .insert(header::RETRY_AFTER, header::HeaderValue::from_static("5"));
    response
}

fn gpu_unavailable() -> Response<ProxyBody> {
    error_response(
        StatusCode::SERVICE_UNAVAILABLE,
        "gpu_unavailable",
        "no accessible GPU resource has capacity right now",
    )
}

fn python_unavailable(state: &GpuApiState, resource: &str) -> Response<ProxyBody> {
    let available = state.registry.available_python_versions(resource);
    let versions: Vec<&str> = available.iter().map(|version| version.as_str()).collect();
    let message = if versions.is_empty() {
        "the resource does not offer any Python runtime".to_owned()
    } else {
        format!(
            "the resource does not offer this Python runtime; available: {}",
            versions.join(", ")
        )
    };
    let body = serde_json::json!({
        "error": {
            "message": message,
            "type": "reverse_error",
            "param": null,
            "code": "python_unavailable",
            "available": versions,
        }
    });
    let mut response = Response::new(full(Bytes::from(body.to_string())));
    *response.status_mut() = StatusCode::UNPROCESSABLE_ENTITY;
    response.headers_mut().insert(
        header::CONTENT_TYPE,
        header::HeaderValue::from_static("application/json"),
    );
    response
}

fn not_found() -> Response<ProxyBody> {
    error_response(StatusCode::NOT_FOUND, "not_found", "not found")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_submit_route_is_exactly_jobs() {
        assert_eq!(GPU_JOBS_ROUTE, "/gpu/v1/jobs");
    }

    #[test]
    fn the_cancel_route_rejects_paths_and_slashes() {
        assert_eq!(lease_of("/gpu/v1/jobs/abc"), Some("abc"));
        assert_eq!(lease_of("/gpu/v1/jobs/a/b"), None);
        assert_eq!(lease_of("/gpu/v1/jobs/"), None);
    }

    #[test]
    fn the_context_accepts_the_chat_contexts() {
        assert_eq!(context_pool(None), Ok(Some("@user")));
        assert_eq!(context_pool(Some("mine")), Ok(Some("@user")));
        assert_eq!(context_pool(Some("worldwide")), Ok(None));
        assert_eq!(context_pool(Some("org:acme")), Ok(Some("acme")));
        assert_eq!(context_pool(Some("org:a_b-c-1")), Ok(Some("a_b-c-1")));
        assert!(context_pool(Some("org:")).is_err());
        assert!(context_pool(Some("org:a b")).is_err());
        assert!(context_pool(Some("org:../etc")).is_err());
        assert!(context_pool(Some("weird")).is_err());
    }

    #[test]
    fn lease_ids_are_128_bit_hex() {
        let id = new_lease_id().expect("lease");
        assert_eq!(id.len(), 32);
        assert!(id.bytes().all(|b| b.is_ascii_hexdigit()));
    }
}
