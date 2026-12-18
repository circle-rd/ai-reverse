//! Billing for GPU jobs: per-window wallet debits, usage records and the
//! release of the lease once the node has confirmed the sandbox is over.
//!
//! Amounts are debited once per window with an idempotency key derived from the
//! window, so a retried debit can never charge twice. The amounts accumulated
//! for the usage record are the exact (six-decimal) values that were debited.

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use http::{Method, Request};
use tokio::sync::mpsc;
use tokio::time::{MissedTickBehavior, interval};

use reverse_core::body::empty;
use reverse_core::wire::{GPU_CANCEL_SUFFIX, GPU_JOBS_PATH, TUNNEL_AUTHORITY};

use crate::gpu::authz::{Decision, GpuAuthError, MachineClient};
use crate::gpu::registry::{GpuRoute, TunnelSender};
use crate::usage::{UsageEvent, UsageReporter};

// The node waits for the sandbox to exit before accepting a cancellation.
const CANCEL_TIMEOUT: Duration = Duration::from_secs(35);

pub(crate) struct BillingPlan {
    pub wallet: Arc<dyn Wallet>,
    pub usage: Arc<dyn UsageSink>,
    pub consumer: String,
    pub application_slug: String,
    pub decision: Decision,
    pub lease_id: String,
    pub node_id: String,
    pub gpus: usize,
    pub route: GpuRoute,
    pub price: Option<f64>,
    pub billing_tick: Duration,
    pub started_at_ms: u64,
}

/// The wallet operation the billing loop needs; `MachineClient` is the
/// production implementation, tests substitute a scripted one.
pub(crate) trait Wallet: Send + Sync {
    fn debit<'a>(
        &'a self,
        sub: &'a str,
        cost_usd: &'a str,
        idempotency_key: &'a str,
        application_slug: &'a str,
        metadata: Option<serde_json::Value>,
    ) -> Pin<Box<dyn Future<Output = Result<(), GpuAuthError>> + Send + 'a>>;
}

impl Wallet for MachineClient {
    fn debit<'a>(
        &'a self,
        sub: &'a str,
        cost_usd: &'a str,
        idempotency_key: &'a str,
        application_slug: &'a str,
        metadata: Option<serde_json::Value>,
    ) -> Pin<Box<dyn Future<Output = Result<(), GpuAuthError>> + Send + 'a>> {
        Box::pin(self.debit(sub, cost_usd, idempotency_key, application_slug, metadata))
    }
}

/// Where finished-job usage events go; production ships them to raiversed,
/// spooled on disk when it is down.
pub(crate) trait UsageSink: Send + Sync {
    fn record<'a>(&'a self, event: UsageEvent) -> Pin<Box<dyn Future<Output = ()> + Send + 'a>>;
}

impl UsageSink for UsageReporter {
    fn record<'a>(&'a self, event: UsageEvent) -> Pin<Box<dyn Future<Output = ()> + Send + 'a>> {
        Box::pin(async move {
            self.report(&event).await;
        })
    }
}

/// Consecutive failed debit ticks tolerated before the job is stopped.
pub(crate) const MAX_DEBIT_FAILURES: u32 = 3;

/// Smallest amount that is worth a wallet call.
const MIN_DEBIT: f64 = 0.000_001;

/// Consecutive failed windows waiting to be retried before the job stops.
type PendingDebit = (u64, u64, f64);

pub(crate) async fn billing(plan: BillingPlan, mut stopped: mpsc::Receiver<()>) {
    let price = plan.price;
    let started = Instant::now();
    let started_at_ms = plan.started_at_ms;
    let mut billed_secs: u64 = 0;
    let mut accrued_cost = 0.0_f64;
    let mut carry = 0.0_f64;
    let mut pending: Option<PendingDebit> = None;
    let mut consecutive_failures: u32 = 0;
    let mut ticker = interval(plan.billing_tick);
    ticker.set_missed_tick_behavior(MissedTickBehavior::Delay);
    let _ = ticker.tick().await;
    let normal = loop {
        tokio::select! {
            _ = ticker.tick() => {
                if let Some((from, to, amount)) = pending {
                    match debit(&plan, from, to, amount).await {
                        Ok(charged) => {
                            accrued_cost = round6(accrued_cost + charged);
                            carry = 0.0;
                            billed_secs = to;
                            pending = None;
                            consecutive_failures = 0;
                        }
                        Err(()) => {
                            consecutive_failures += 1;
                            if consecutive_failures >= MAX_DEBIT_FAILURES {
                                tracing::warn!(lease = %plan.lease_id, "gpu.debit_failed_cancel");
                                break false;
                            }
                        }
                    }
                    continue;
                }
                let (next, fresh) = charge(&plan, started, billed_secs, price);
                let amount = carry + fresh;
                if amount < MIN_DEBIT {
                    carry = amount;
                    billed_secs = next;
                    continue;
                }
                match debit(&plan, billed_secs, next, amount).await {
                    Ok(charged) => {
                        accrued_cost = round6(accrued_cost + charged);
                        carry = 0.0;
                        billed_secs = next;
                        consecutive_failures = 0;
                    }
                    Err(_) => {
                        consecutive_failures += 1;
                        pending = Some((billed_secs, next, amount));
                        if consecutive_failures >= MAX_DEBIT_FAILURES {
                            tracing::warn!(lease = %plan.lease_id, "gpu.debit_failed_cancel");
                            break false;
                        }
                    }
                }
            }
            message = stopped.recv() => break message.is_some(),
        }
    };

    // Final settlement: the GPU seconds were consumed whether or not the debit
    // lands. A window that still owes money is settled with the same key.
    if let Some((from, to, amount)) = pending.take() {
        match debit(&plan, from, to, amount).await {
            Ok(charged) => accrued_cost = round6(accrued_cost + charged),
            Err(()) => accrued_cost = round6(accrued_cost + round6(amount)),
        }
        billed_secs = to;
    } else {
        let (final_target, rest) = charge(&plan, started, billed_secs, price);
        let amount = carry + rest;
        if amount >= MIN_DEBIT {
            accrued_cost = round6(accrued_cost + round6(amount));
            let _ = debit(&plan, billed_secs, final_target, amount).await;
            billed_secs = final_target;
        }
    }

    // A job that accrued no cost is not a provider usage record: the receiver's ledger
    // books one row per event, so a free job would enter the provider accounting with a
    // zero cost.
    if accrued_cost > 0.0 {
        record_usage(&plan, billed_secs, accrued_cost, started_at_ms).await;
    }
    if !normal {
        if cancel_node(&plan).await {
            tracing::info!(lease = %plan.lease_id, "gpu.node_cancel_confirmed");
        } else {
            // The node may still be running the job: retain the lease so the
            // devices are not handed to another job. An operator must reconcile
            // the node; its next disconnect releases the lease.
            tracing::error!(lease = %plan.lease_id, "gpu.cancel_unconfirmed_lease_retained");
            std::mem::forget(plan.route.guard);
            return;
        }
    }
    tracing::info!(lease = %plan.lease_id, billed_secs, normal, "gpu.job_finished");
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

fn round6(value: f64) -> f64 {
    (value * 1e6).round() / 1e6
}

async fn debit(plan: &BillingPlan, from_secs: u64, to_secs: u64, cost: f64) -> Result<f64, ()> {
    // Window-scoped: retrying a window reuses the same key, so a response lost
    // after a commit cannot be charged twice.
    let key = format!("gpu:{}:{from_secs}-{to_secs}", plan.lease_id);
    let cost_text = format!("{cost:.6}");
    let metadata = serde_json::json!({
        "kind": "gpu",
        "resource": plan.decision.resource_uri,
        "gpuSeconds": (to_secs - from_secs).to_string(),
        "gpus": plan.gpus.to_string(),
    });
    for attempt in 1..=3 {
        match plan
            .wallet
            .debit(
                &plan.consumer,
                &cost_text,
                &key,
                &plan.application_slug,
                Some(metadata.clone()),
            )
            .await
        {
            Ok(()) => return Ok(cost_text.parse().unwrap_or(0.0)),
            Err(error) if attempt < 3 => {
                tracing::warn!(%error, lease = %plan.lease_id, attempt, "gpu.debit_retry");
                tokio::time::sleep(Duration::from_millis(500 * attempt as u64)).await;
            }
            Err(error) => {
                tracing::warn!(%error, lease = %plan.lease_id, "gpu.debit_failed");
            }
        }
    }
    Err(())
}

async fn record_usage(
    plan: &BillingPlan,
    billed_seconds: u64,
    accrued_cost: f64,
    started_at_ms: u64,
) {
    let Some(resource_uri) = plan.decision.resource_uri.as_deref() else {
        tracing::error!(lease = %plan.lease_id, "gpu.usage_without_resource");
        return;
    };
    let ended_at_ms = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(started_at_ms, |d| d.as_millis() as u64);
    plan.usage
        .record(UsageEvent {
            lease_id: plan.lease_id.clone(),
            resource_uri: resource_uri.to_owned(),
            node_id: plan.node_id.clone(),
            resource_id: plan.decision.resource_id.clone(),
            decision_id: plan.decision.decision_id.clone(),
            application_slug: Some(plan.application_slug.clone()),
            gpus: u32::try_from(plan.gpus).unwrap_or(u32::MAX),
            started_at_ms,
            ended_at_ms,
            billed_seconds,
            cost_usd: format!("{accrued_cost:.6}"),
        })
        .await;
}

/// Sends a cancellation to the node and waits for its confirmation: the node
/// stops the sandbox before it answers, so a success means the GPU is free.
pub(crate) async fn send_cancel(sender: &TunnelSender, lease_id: &str) -> bool {
    let uri = format!("http://{TUNNEL_AUTHORITY}{GPU_JOBS_PATH}/{lease_id}{GPU_CANCEL_SUFFIX}");
    let outgoing = Request::builder()
        .method(Method::POST)
        .uri(uri)
        .body(empty());
    let Ok(outgoing) = outgoing else {
        return false;
    };
    match tokio::time::timeout(CANCEL_TIMEOUT, sender.clone().send_request(outgoing)).await {
        Ok(Ok(response)) => response.status().is_success(),
        _ => false,
    }
}

async fn cancel_node(plan: &BillingPlan) -> bool {
    send_cancel(&plan.route.sender, &plan.lease_id).await
}

#[cfg(test)]
mod billing_tests {
    use super::*;
    use std::collections::VecDeque;
    use std::sync::Mutex;

    use bytes::Bytes;
    use http::{Request, Response, StatusCode};
    use hyper::body::Incoming;
    use reverse_core::body::{ProxyBody, full};
    use std::convert::Infallible;

    use hyper::server::conn::http2;
    use hyper::service::service_fn;
    use hyper_util::rt::{TokioExecutor, TokioIo};
    use reverse_core::wire::{GpuDevice, GpuInfo, PythonVersion};

    use crate::gpu::registry::{GpuLimits, GpuRegistry, TunnelSender};

    #[derive(Default)]
    struct ScriptedWallet {
        script: Mutex<VecDeque<bool>>,
        keys: Mutex<Vec<String>>,
        default: bool,
    }

    impl ScriptedWallet {
        fn scripted(outcomes: &[bool]) -> Self {
            Self {
                script: Mutex::new(outcomes.iter().copied().collect()),
                keys: Mutex::new(Vec::new()),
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
            _metadata: Option<serde_json::Value>,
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
    }

    #[derive(Default)]
    struct ScriptedUsage {
        events: Mutex<Vec<UsageEvent>>,
    }

    impl UsageSink for ScriptedUsage {
        fn record<'a>(
            &'a self,
            event: UsageEvent,
        ) -> Pin<Box<dyn Future<Output = ()> + Send + 'a>> {
            Box::pin(async move {
                self.events.lock().expect("events").push(event);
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
        let registry = GpuRegistry::new(std::time::Duration::from_secs(3600));
        let info = GpuInfo {
            resource_name: "rig".to_owned(),
            gpus: vec![GpuDevice {
                index: 0,
                name: "GPU".to_owned(),
                vram_mb: 24_576,
            }],
            max_jobs: 1,
            python_versions: vec![PythonVersion::Py314],
            hardware: None,
        };
        let _node = registry.attach(
            &info,
            "gpu://u-a/rig".to_owned(),
            "node-1".to_owned(),
            "owner-sub".to_owned(),
            sender,
        );
        let limits = GpuLimits {
            max_per_user: 1,
            max_queue: 1,
        };
        let route = registry
            .try_acquire("gpu://u-a/rig", 1, "consumer-sub", "lease-1", limits)
            .expect("lease must be granted");
        // Keep the node registered for the lifetime of the route.
        std::mem::forget(_node);
        (route, stub)
    }

    fn plan(
        wallet: Arc<ScriptedWallet>,
        usage: Arc<ScriptedUsage>,
        route: GpuRoute,
    ) -> BillingPlan {
        BillingPlan {
            wallet,
            usage,
            consumer: "consumer-sub".to_owned(),
            application_slug: "demo".to_owned(),
            decision: Decision {
                decision: "allow".to_owned(),
                decision_id: Some("decision-1".to_owned()),
                application_slug: Some("demo".to_owned()),
                resource_uri: Some("gpu://u-a/rig".to_owned()),
                resource_id: Some("res-1".to_owned()),
            },
            lease_id: "lease-1".to_owned(),
            node_id: "node-1".to_owned(),
            gpus: 1,
            route,
            price: Some(3600.0), // 1 credit per GPU-second
            billing_tick: Duration::from_millis(20),
            started_at_ms: 1_700_000_000_000,
        }
    }

    #[tokio::test]
    async fn a_transient_debit_failure_does_not_stop_the_job() {
        let wallet = Arc::new(ScriptedWallet::scripted(&[false]));
        let (route, stub) = test_route().await;
        let usage = Arc::new(ScriptedUsage::default());
        let plan = plan(wallet.clone(), usage.clone(), route);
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
        let events = usage.events.lock().expect("events");
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].resource_uri, "gpu://u-a/rig");
        assert_eq!(events[0].lease_id, "lease-1");
    }

    #[tokio::test]
    async fn the_usage_event_covers_the_window_of_the_final_debit() {
        let wallet = Arc::new(ScriptedWallet::default());
        let (route, _stub) = test_route().await;
        let usage = Arc::new(ScriptedUsage::default());
        let mut plan = plan(wallet.clone(), usage.clone(), route);
        // No tick fires before the stop, so the whole job is settled at the end.
        plan.billing_tick = Duration::from_secs(3600);
        let (stop, stopped) = mpsc::channel(1);
        let task = tokio::spawn(billing(plan, stopped));
        let _ = stop.send(()).await;
        task.await.expect("billing task");
        let keys = wallet.keys.lock().expect("keys");
        let last = keys.last().expect("the final settlement debits a window");
        let window = last
            .trim_start_matches("gpu:lease-1:")
            .split('=')
            .next()
            .expect("window");
        let to: u64 = window
            .split('-')
            .nth(1)
            .expect("to")
            .parse()
            .expect("seconds");
        let events = usage.events.lock().expect("events");
        assert_eq!(events.len(), 1);
        assert_eq!(
            events[0].billed_seconds, to,
            "the event must report the seconds that were charged"
        );
    }

    #[tokio::test]
    async fn a_free_job_records_no_provider_usage() {
        let wallet = Arc::new(ScriptedWallet::default());
        let (route, _stub) = test_route().await;
        let usage = Arc::new(ScriptedUsage::default());
        let mut plan = plan(wallet.clone(), usage.clone(), route);
        plan.price = None;
        let (stop, stopped) = mpsc::channel(1);
        let task = tokio::spawn(billing(plan, stopped));
        let _ = stop.send(()).await;
        task.await.expect("billing task");
        assert!(wallet.keys.lock().expect("keys").is_empty());
        assert!(usage.events.lock().expect("events").is_empty());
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
        let usage = Arc::new(ScriptedUsage::default());
        let plan = plan(wallet.clone(), usage.clone(), route);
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
