//! The public GPU job surface: `POST /gpu/v1/pools/{slug}/jobs` and cancels.

use std::convert::Infallible;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::Bytes;
use futures_util::stream;
use http::{Method, Request, Response, StatusCode, header};
use http_body_util::{BodyExt, Limited, StreamBody};
use hyper::body::Incoming;
use reverse_core::body::{BodyError, ProxyBody, empty, full};
use reverse_core::forward::error_response;
use reverse_core::wire::{
    GPU_CANCEL_ROUTE_PREFIX, GPU_CANCEL_SUFFIX, GPU_JOBS_PATH, GPU_JOBS_SUFFIX,
    GPU_POOLS_ROUTE_PREFIX, GpuJobRequest, GpuJobSubmission, TUNNEL_AUTHORITY, valid_pool_slug,
};
use tokio::sync::mpsc;
use tokio::time::{MissedTickBehavior, interval};

use crate::auth::AuthState;
use crate::gpu::authz::{Decision, GpuAuthError, MachineClient};
use crate::gpu::registry::{AcquireError, GpuLimits, GpuRegistry, GpuRoute};

const MAX_GPUS_PER_JOB: u32 = 8;
const DEFAULT_TIMEOUT_SECS: u64 = 300;
const SUBMIT_TIMEOUT: Duration = Duration::from_secs(10);
// The node waits for the sandbox to exit before accepting a cancellation.
const CANCEL_TIMEOUT: Duration = Duration::from_secs(35);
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
}

/// Routes a GPU request; `None` when the path is not the GPU API.
pub async fn handle(
    request: Request<Incoming>,
    state: Arc<GpuApiState>,
) -> Option<Result<Response<ProxyBody>, Infallible>> {
    let method = request.method().clone();
    let path = request.uri().path().to_owned();
    let response = if method == Method::POST {
        match pool_of(&path) {
            Some(pool) => submit(request, state, pool).await,
            None => not_found(),
        }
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

async fn submit(
    request: Request<Incoming>,
    state: Arc<GpuApiState>,
    pool: &str,
) -> Response<ProxyBody> {
    let (consumer, token) = match state
        .auth
        .authenticate_consumer(request.headers(), &state.scope)
        .await
    {
        Ok(identity) => identity,
        Err(error) => {
            tracing::info!(%error, pool, "gpu.consumer_rejected");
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
        Ok(Err(_)) | Err(_) => {
            return error_response(
                StatusCode::PAYLOAD_TOO_LARGE,
                "job_too_large",
                "the job body exceeds the relay limit",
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
    if submission.gpus > state.registry.max_gpus(pool) {
        return error_response(
            StatusCode::BAD_REQUEST,
            "gpus_exceed_pool_limit",
            "the pool owner allows fewer GPUs per job",
        );
    }
    let timeout = submission
        .timeout_secs
        .unwrap_or(DEFAULT_TIMEOUT_SECS)
        .clamp(1, state.lease_cap.as_secs());

    let decision = match state.machine.authorize(&token, pool).await {
        Ok(decision) => decision,
        Err(error) => {
            tracing::warn!(%error, pool, "gpu.authorize_failed");
            return error_response(
                StatusCode::BAD_GATEWAY,
                "authorization_unavailable",
                "the pool could not be checked",
            );
        }
    };
    if decision.decision != "allow" {
        return error_response(StatusCode::FORBIDDEN, "denied", "the pool denied the job");
    }
    let wallet = match state.machine.wallet(&consumer.sub).await {
        Ok(wallet) => wallet,
        Err(error) => {
            tracing::warn!(%error, pool, "gpu.wallet_unavailable");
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

    let Some(lease_id) = new_lease_id() else {
        return error_response(
            StatusCode::INTERNAL_SERVER_ERROR,
            "internal",
            "internal error",
        );
    };
    let route = match state
        .registry
        .acquire(
            pool,
            submission.gpus,
            &consumer.sub,
            &lease_id,
            state.limits,
            state.queue_wait,
        )
        .await
    {
        Ok(route) => route,
        Err(AcquireError::UnknownPool | AcquireError::Full) => return pool_unavailable(),
        Err(AcquireError::QueueFull | AcquireError::PerUserLimit | AcquireError::TooManyGpus) => {
            return error_response(
                StatusCode::TOO_MANY_REQUESTS,
                "pool_busy",
                "the pool has no capacity for this caller now",
            );
        }
    };
    let mut sender = route.sender.clone();
    let job = GpuJobRequest {
        lease_id: lease_id.clone(),
        code: submission.code,
        args: submission.args,
        gpus: submission.gpus,
        timeout_secs: timeout,
        gpu_indexes: route.gpus.clone(),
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
            tracing::warn!(pool, %lease_id, "gpu.node_submit_failed");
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
        tracing::error!(pool, %lease_id, "gpu.authorize_allow_without_application");
        return error_response(
            StatusCode::BAD_GATEWAY,
            "authorization_unavailable",
            "the pool could not be checked",
        );
    };
    let price = state
        .registry
        .price(
            decision
                .resource_uri
                .as_deref()
                .and_then(pool_of_uri)
                .unwrap_or_default(),
        )
        .and_then(|raw| raw.parse::<f64>().ok())
        .filter(|price| *price > 0.0);
    let plan = BillingPlan {
        wallet: state.machine.clone(),
        consumer: consumer.sub.clone(),
        application_slug,
        decision: decision.clone(),
        lease_id: lease_id.clone(),
        provider_sub: route.node_owner_sub.clone(),
        gpus: job.gpus as usize,
        route,
        price,
        billing_tick: state.billing_tick,
    };
    tokio::spawn(billing(plan, stopped));
    tracing::info!(pool, %lease_id, user = %consumer.sub, gpus = job.gpus, "gpu.job_started");

    let mut answer = Response::new(streaming);
    answer.headers_mut().insert(
        header::CONTENT_TYPE,
        header::HeaderValue::from_static("application/x-ndjson"),
    );
    answer.headers_mut().insert(
        header::CACHE_CONTROL,
        header::HeaderValue::from_static("no-store"),
    );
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
    let uri = format!("http://{TUNNEL_AUTHORITY}{GPU_JOBS_PATH}/{lease_id}{GPU_CANCEL_SUFFIX}");
    let cancelled = match Request::builder()
        .method(Method::POST)
        .uri(uri)
        .body(empty())
    {
        Ok(outgoing) => {
            tokio::time::timeout(CANCEL_TIMEOUT, found.sender.clone().send_request(outgoing))
                .await
                .ok()
                .and_then(Result::ok)
                .is_some_and(|response| response.status().is_success())
        }
        Err(_) => false,
    };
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

struct BillingPlan {
    wallet: Arc<dyn Wallet>,
    consumer: String,
    application_slug: String,
    decision: Decision,
    lease_id: String,
    provider_sub: String,
    gpus: usize,
    route: GpuRoute,
    price: Option<f64>,
    billing_tick: Duration,
}

/// The two wallet operations the billing loop needs; `MachineClient` is the
/// production implementation, tests substitute a scripted one.
pub(crate) trait Wallet: Send + Sync {
    fn debit<'a>(
        &'a self,
        sub: &'a str,
        cost_usd: &'a str,
        idempotency_key: &'a str,
        application_slug: &'a str,
    ) -> Pin<Box<dyn Future<Output = Result<(), GpuAuthError>> + Send + 'a>>;

    fn record_usage<'a>(
        &'a self,
        decision_id: &'a str,
        resource_id: &'a str,
        resource_uri: &'a str,
        lease_id: &'a str,
        provider_sub: &'a str,
        cost_usd: &'a str,
    ) -> Pin<Box<dyn Future<Output = Result<(), GpuAuthError>> + Send + 'a>>;
}

impl Wallet for MachineClient {
    fn debit<'a>(
        &'a self,
        sub: &'a str,
        cost_usd: &'a str,
        idempotency_key: &'a str,
        application_slug: &'a str,
    ) -> Pin<Box<dyn Future<Output = Result<(), GpuAuthError>> + Send + 'a>> {
        Box::pin(self.debit(sub, cost_usd, idempotency_key, application_slug))
    }

    fn record_usage<'a>(
        &'a self,
        decision_id: &'a str,
        resource_id: &'a str,
        resource_uri: &'a str,
        lease_id: &'a str,
        provider_sub: &'a str,
        cost_usd: &'a str,
    ) -> Pin<Box<dyn Future<Output = Result<(), GpuAuthError>> + Send + 'a>> {
        Box::pin(self.record_usage(
            decision_id,
            resource_id,
            resource_uri,
            lease_id,
            provider_sub,
            cost_usd,
        ))
    }
}

/// Consecutive failed debit ticks tolerated before the job is stopped.
const MAX_DEBIT_FAILURES: u32 = 3;

async fn billing(plan: BillingPlan, mut stopped: mpsc::Receiver<()>) {
    let price = plan.price;
    let started = Instant::now();
    let mut billed_secs: u64 = 0;
    let mut accrued_cost = 0.0_f64;
    let mut carry = 0.0_f64;
    let mut consecutive_failures: u32 = 0;
    let mut ticker = interval(plan.billing_tick);
    ticker.set_missed_tick_behavior(MissedTickBehavior::Delay);
    let _ = ticker.tick().await;
    let normal = loop {
        tokio::select! {
            _ = ticker.tick() => {
                let (next, cost) = charge(&plan, started, billed_secs, price);
                let amount = carry + cost;
                if amount < 0.000_001 {
                    carry = amount;
                    billed_secs = next;
                    continue;
                }
                if debit(&plan, billed_secs, next, amount).await {
                    accrued_cost += amount;
                    carry = 0.0;
                    billed_secs = next;
                    consecutive_failures = 0;
                    continue;
                }
                consecutive_failures += 1;
                // Transient wallet outages get a few strikes; only a persistent
                // failure stops the job, so one flaky tick cannot kill a run.
                if consecutive_failures >= MAX_DEBIT_FAILURES {
                    tracing::warn!(lease = %plan.lease_id, "gpu.debit_failed_cancel");
                    break false;
                }
            }
            message = stopped.recv() => break message.is_some(),
        }
    };
    let (final_target, rest) = charge(&plan, started, billed_secs, price);
    let amount = carry + rest;
    if amount >= 0.000_001 {
        // The GPU time was consumed whether or not the debit lands.
        accrued_cost += amount;
        let _ = debit(&plan, billed_secs, final_target, amount).await;
    }
    billed_secs = final_target;
    if !normal {
        cancel_node(&plan).await;
    }
    if accrued_cost > 0.0 {
        record_usage(&plan, accrued_cost).await;
    }
    tracing::info!(
        lease = %plan.lease_id,
        billed_secs,
        normal,
        "gpu.job_finished"
    );
}

fn charge(plan: &BillingPlan, started: Instant, billed: u64, price: Option<f64>) -> (u64, f64) {
    let target = started.elapsed().as_secs_f64().ceil() as u64;
    if target <= billed {
        return (billed, 0.0);
    }
    let seconds = target - billed;
    let cost = price.map_or(0.0, |price| {
        seconds as f64 * plan.gpus as f64 * price / 3600.0
    });
    (target, cost)
}

async fn debit(plan: &BillingPlan, from_secs: u64, to_secs: u64, cost: f64) -> bool {
    // Window-scoped: retrying a window reuses the same key, so a response
    // lost after a commit cannot be charged twice.
    let key = format!("gpu:{}:{from_secs}-{to_secs}", plan.lease_id);
    let cost = format!("{cost:.6}");
    for attempt in 1..=3 {
        match plan
            .wallet
            .debit(&plan.consumer, &cost, &key, &plan.application_slug)
            .await
        {
            Ok(()) => return true,
            Err(error) if attempt < 3 => {
                tracing::warn!(%error, lease = %plan.lease_id, attempt, "gpu.debit_retry");
                tokio::time::sleep(Duration::from_millis(500 * attempt)).await;
            }
            Err(error) => {
                tracing::warn!(%error, lease = %plan.lease_id, "gpu.debit_failed");
            }
        }
    }
    false
}

async fn record_usage(plan: &BillingPlan, cost: f64) {
    let (Some(decision), Some(resource_id), Some(resource_uri)) = (
        plan.decision.decision_id.as_deref(),
        plan.decision.resource_id.as_deref(),
        plan.decision.resource_uri.as_deref(),
    ) else {
        return;
    };
    let cost = format!("{cost:.6}");
    if let Err(error) = plan
        .wallet
        .record_usage(
            decision,
            resource_id,
            resource_uri,
            &plan.lease_id,
            &plan.provider_sub,
            &cost,
        )
        .await
    {
        tracing::warn!(%error, lease = %plan.lease_id, "gpu.usage_failed");
    }
}

async fn cancel_node(plan: &BillingPlan) {
    let uri = format!(
        "http://{TUNNEL_AUTHORITY}{GPU_JOBS_PATH}/{}{GPU_CANCEL_SUFFIX}",
        plan.lease_id
    );
    if let Ok(outgoing) = Request::builder()
        .method(Method::POST)
        .uri(uri)
        .body(empty())
    {
        let _ = tokio::time::timeout(
            SUBMIT_TIMEOUT,
            plan.route.sender.clone().send_request(outgoing),
        )
        .await;
    }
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

fn pool_of(path: &str) -> Option<&str> {
    let pool = path
        .strip_prefix(GPU_POOLS_ROUTE_PREFIX)?
        .strip_suffix(GPU_JOBS_SUFFIX)?;
    valid_pool_slug(pool).then_some(pool)
}

fn pool_of_uri(uri: &str) -> Option<&str> {
    uri.strip_prefix("gpu://")
        .filter(|slug| valid_pool_slug(slug))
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

fn pool_unavailable() -> Response<ProxyBody> {
    let mut response = error_response(
        StatusCode::SERVICE_UNAVAILABLE,
        "pool_unavailable",
        "no GPU node is connected to this pool",
    );
    response
        .headers_mut()
        .insert(header::RETRY_AFTER, header::HeaderValue::from_static("5"));
    response
}

fn not_found() -> Response<ProxyBody> {
    error_response(StatusCode::NOT_FOUND, "not_found", "not found")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_pool_route_is_exactly_pools_slug_jobs() {
        assert_eq!(pool_of("/gpu/v1/pools/team-a/jobs"), Some("team-a"));
        assert_eq!(pool_of("/gpu/v1/pools/Team-a/jobs"), None);
        assert_eq!(pool_of("/gpu/v1/pools/team-a"), None);
        assert_eq!(pool_of("/gpu/v1/pools//jobs"), None);
    }

    #[test]
    fn the_cancel_route_rejects_paths_and_slashes() {
        assert_eq!(lease_of("/gpu/v1/jobs/abc"), Some("abc"));
        assert_eq!(lease_of("/gpu/v1/jobs/a/b"), None);
        assert_eq!(lease_of("/gpu/v1/jobs/"), None);
    }

    #[test]
    fn a_pool_uri_yields_the_team_slug() {
        assert_eq!(pool_of_uri("gpu://team-a"), Some("team-a"));
        assert_eq!(pool_of_uri("llm://team-a"), None);
    }

    #[test]
    fn lease_ids_are_128_bit_hex() {
        let id = new_lease_id().expect("lease");
        assert_eq!(id.len(), 32);
        assert!(id.bytes().all(|b| b.is_ascii_hexdigit()));
    }
}

#[cfg(test)]
mod billing_tests {
    use super::*;
    use std::collections::VecDeque;
    use std::sync::Mutex;

    use hyper::server::conn::http2;
    use hyper::service::service_fn;
    use hyper_util::rt::{TokioExecutor, TokioIo};
    use reverse_core::wire::GpuDevice;

    use crate::gpu::registry::{GpuLimits, GpuRegistry, TunnelSender};

    #[derive(Default)]
    struct ScriptedWallet {
        script: Mutex<VecDeque<bool>>,
        keys: Mutex<Vec<String>>,
        usage: Mutex<Vec<(String, String)>>,
        default: bool,
    }

    impl ScriptedWallet {
        fn scripted(outcomes: &[bool]) -> Self {
            Self {
                script: Mutex::new(outcomes.iter().copied().collect()),
                keys: Mutex::new(Vec::new()),
                usage: Mutex::new(Vec::new()),
                default: true,
            }
        }
    }

    impl Wallet for ScriptedWallet {
        fn debit<'a>(
            &'a self,
            _sub: &'a str,
            cost_usd: &'a str,
            idempotency_key: &'a str,
            _application_slug: &'a str,
        ) -> Pin<Box<dyn Future<Output = Result<(), GpuAuthError>> + Send + 'a>> {
            Box::pin(async move {
                self.keys
                    .lock()
                    .expect("keys")
                    .push(format!("{idempotency_key}={cost_usd}"));
                let ok = self
                    .script
                    .lock()
                    .expect("script")
                    .pop_front()
                    .unwrap_or(self.default);
                if ok {
                    Ok(())
                } else {
                    Err(GpuAuthError::Status(StatusCode::SERVICE_UNAVAILABLE))
                }
            })
        }

        fn record_usage<'a>(
            &'a self,
            _decision_id: &'a str,
            _resource_id: &'a str,
            _resource_uri: &'a str,
            lease_id: &'a str,
            _provider_sub: &'a str,
            cost_usd: &'a str,
        ) -> Pin<Box<dyn Future<Output = Result<(), GpuAuthError>> + Send + 'a>> {
            Box::pin(async move {
                self.usage
                    .lock()
                    .expect("usage")
                    .push((lease_id.to_owned(), cost_usd.to_owned()));
                Ok(())
            })
        }
    }

    struct NodeStub {
        recorded: Arc<std::sync::Mutex<Vec<String>>>,
        _task: tokio::task::JoinHandle<()>,
    }

    /// A fake node endpoint on one end of a duplex; records request paths.
    async fn node_stub() -> (TunnelSender, NodeStub) {
        let (client, server) = tokio::io::duplex(1024);
        let recorded = Arc::new(std::sync::Mutex::new(Vec::new()));
        let seen = recorded.clone();
        let task = tokio::spawn(async move {
            let service = service_fn(move |request: Request<Incoming>| {
                let seen = seen.clone();
                async move {
                    seen.lock()
                        .expect("recorded")
                        .push(request.uri().path().to_string());
                    Ok::<_, Infallible>(
                        Response::builder()
                            .status(StatusCode::OK)
                            .body(full(Bytes::new()))
                            .expect("response"),
                    )
                }
            });
            let _ = http2::Builder::new(TokioExecutor::new())
                .serve_connection(TokioIo::new(server), service)
                .await;
        });
        let (sender, connection) =
            hyper::client::conn::http2::handshake::<_, TokioIo<_>, ProxyBody>(
                TokioExecutor::new(),
                TokioIo::new(client),
            )
            .await
            .expect("handshake");
        tokio::spawn(async move {
            let _ = connection.await;
        });
        (
            sender,
            NodeStub {
                recorded,
                _task: task,
            },
        )
    }

    async fn test_route() -> (GpuRoute, NodeStub) {
        let (sender, stub) = node_stub().await;
        let registry = GpuRegistry::new();
        let _node = registry.attach(
            "team-a".to_owned(),
            "node-1".to_owned(),
            "owner-sub".to_owned(),
            vec![GpuDevice {
                index: 0,
                name: "GPU".to_owned(),
                vram_mb: 24_576,
            }],
            1,
            sender,
        );
        let limits = GpuLimits {
            max_per_user: 1,
            max_queue: 1,
        };
        let route = registry
            .try_acquire("team-a", 1, "consumer-sub", "lease-1", limits)
            .expect("lease must be granted");
        // Keep the node registered for the lifetime of the route.
        std::mem::forget(_node);
        (route, stub)
    }

    fn plan(wallet: Arc<ScriptedWallet>, route: GpuRoute) -> BillingPlan {
        BillingPlan {
            wallet,
            consumer: "consumer-sub".to_owned(),
            application_slug: "demo".to_owned(),
            decision: Decision {
                decision: "allow".to_owned(),
                decision_id: Some("decision-1".to_owned()),
                application_slug: Some("demo".to_owned()),
                resource_uri: Some("gpu://team-a".to_owned()),
                resource_id: Some("res-1".to_owned()),
            },
            lease_id: "lease-1".to_owned(),
            provider_sub: "owner-sub".to_owned(),
            gpus: 1,
            route,
            price: Some(3600.0), // 1 credit per GPU-second
            billing_tick: Duration::from_millis(20),
        }
    }

    #[tokio::test]
    async fn a_transient_debit_failure_does_not_stop_the_job() {
        let wallet = Arc::new(ScriptedWallet::scripted(&[false]));
        let (route, stub) = test_route().await;
        let plan = plan(wallet.clone(), route);
        let (stop, stopped) = mpsc::channel(1);
        let task = tokio::spawn(billing(plan, stopped));
        tokio::time::sleep(Duration::from_millis(2_400)).await;
        let _ = stop.send(()).await;
        task.await.expect("billing task");
        let keys = wallet.keys.lock().expect("keys");
        assert!(
            keys.len() >= 2,
            "expected repeated billing attempts: {keys:?}"
        );
        assert_eq!(keys[0], "gpu:lease-1:0-1=1.000000");
        // The retried window reuses the same idempotency key.
        assert_eq!(keys[1], "gpu:lease-1:0-1=1.000000");
        assert!(
            !stub
                .recorded
                .lock()
                .expect("recorded")
                .iter()
                .any(|path| path.ends_with("/cancel")),
            "a transient failure must not cancel the job"
        );
        let usage = wallet.usage.lock().expect("usage");
        assert_eq!(usage.len(), 1);
    }

    #[tokio::test]
    async fn persistent_debit_failure_cancels_the_job() {
        let wallet = Arc::new(ScriptedWallet::default());
        wallet
            .script
            .lock()
            .expect("script")
            .extend(std::iter::repeat_n(false, 8));
        let (route, stub) = test_route().await;
        let plan = plan(wallet.clone(), route);
        let (stop, stopped) = mpsc::channel(1);
        let task = tokio::spawn(billing(plan, stopped));
        let deadline = Instant::now() + Duration::from_secs(15);
        loop {
            if stub
                .recorded
                .lock()
                .expect("recorded")
                .iter()
                .any(|path| path == "/_agent/gpu/jobs/lease-1/cancel")
            {
                break;
            }
            if Instant::now() > deadline {
                panic!("the job was not cancelled after repeated debit failures");
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        let _ = stop.send(()).await;
        task.await.expect("billing task");
        let keys = wallet.keys.lock().expect("keys");
        assert!(
            keys.len() >= 3,
            "expected at least three attempts: {keys:?}"
        );
    }
}
