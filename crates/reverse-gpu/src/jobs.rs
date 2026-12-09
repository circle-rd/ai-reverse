//! Job admission, cancellation and the streaming contract with a runtime.

use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::time::{Duration, Instant};

use reverse_core::wire::{GpuEvent, GpuJobRequest, GpuRequestError, PythonVersion};
use thiserror::Error;

use tokio::sync::{Mutex, Semaphore, mpsc, watch};

/// One validated job handed to a runtime.
#[derive(Debug, Clone)]
pub struct JobSpec {
    /// Relay lease identifier; also the job id used for cancellation.
    pub lease_id: String,
    /// Function source to execute.
    pub code: String,
    /// Decoded safe-codec arguments.
    pub args: Vec<u8>,
    /// Python runtime selected for the sandbox.
    pub python_version: PythonVersion,
    /// Devices granted by the relay.
    pub gpu_indexes: Vec<u32>,
    /// Hard wall-clock limit.
    pub timeout: Duration,
}

/// Why a runtime ended without a normal completion.
#[derive(Debug, Error)]
pub enum RuntimeError {
    /// The job already reported its own error event (for example the user's exception);
    /// nothing more to report.
    #[error("the job reported its own error")]
    JobReported,

    /// The container or process could not start.
    #[error("cannot start the sandbox: {0}")]
    Spawn(String),
    /// It started and then failed.
    #[error("the sandbox failed: {0}")]
    Failed(String),
    /// Cancellation was requested.
    #[error("the job was cancelled")]
    Cancelled,
}

/// Starts one sandbox and forwards its events. The implementation never sees a
/// user token, identity or IP and must destroy everything it started.
pub trait JobRuntime: Send + Sync + 'static {
    /// Runs the job, emits events, and returns when the sandbox is gone.
    fn run(
        &self,
        spec: JobSpec,
        events: mpsc::Sender<GpuEvent>,
        cancel: watch::Receiver<bool>,
    ) -> Pin<Box<dyn Future<Output = Result<(), RuntimeError>> + Send>>;

    /// Best-effort teardown for the paths where `run` no longer owns the
    /// sandbox (a dropped timeout future). The default does nothing.
    fn reap(&self, lease_id: &str) -> Pin<Box<dyn Future<Output = ()> + Send>> {
        let _ = lease_id;
        Box::pin(async {})
    }
}

/// Admission limits enforced before a container starts.
#[derive(Debug, Clone, Copy)]
pub struct JobLimits {
    /// Largest function source.
    pub max_code_bytes: usize,
    /// Concurrent jobs the node accepts.
    pub max_jobs: u32,
    /// Hard timeout ceiling.
    pub max_timeout: Duration,
    /// Largest GPU count one job may request.
    pub max_gpus: u32,
    /// Runtime used when the request does not name one.
    pub default_python: PythonVersion,
}

struct JobHandle {
    cancel: watch::Sender<bool>,
    done: watch::Sender<bool>,
}

/// What happened after a cancellation request.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CancelOutcome {
    /// The job finished (or was stopped) within the wait bound.
    Done,
    /// The job did not finish within the wait bound.
    TimedOut,
    /// No running job had that lease id.
    Unknown,
}

/// Why a job was refused.
#[derive(Debug, Error)]
pub enum JobRejection {
    /// Every slot is taken; the relay should queue or try another node.
    #[error("the node is at capacity")]
    Busy,
    /// The lease id is already running.
    #[error("the lease is already running")]
    Duplicate,
    /// The request is invalid.
    #[error(transparent)]
    Invalid(#[from] GpuRequestError),
}

/// Owns the slots and the runnable jobs of one node.
pub struct JobManager {
    runtime: Arc<dyn JobRuntime>,
    limits: JobLimits,
    slots: Arc<Semaphore>,
    running: Arc<Mutex<HashMap<String, JobHandle>>>,
}

impl JobManager {
    /// Builds a manager for `runtime` with the configured limits.
    #[must_use]
    pub fn new(runtime: Arc<dyn JobRuntime>, limits: JobLimits) -> Self {
        Self {
            runtime,
            slots: Arc::new(Semaphore::new(limits.max_jobs as usize)),
            limits,
            running: Arc::new(Mutex::new(HashMap::new())),
        }
    }

    /// Validates, admits and starts the job. The returned receiver is the
    /// NDJSON event stream; dropping it does not cancel the job (the relay
    /// cancels explicitly or the timeout kills it).
    pub async fn start(
        &self,
        request: GpuJobRequest,
        available: &[u32],
    ) -> Result<mpsc::Receiver<GpuEvent>, JobRejection> {
        request.validate(
            self.limits.max_code_bytes,
            self.limits.max_gpus,
            self.limits.max_timeout.as_secs(),
            available,
        )?;
        let permit = match self.slots.clone().try_acquire_owned() {
            Ok(permit) => permit,
            Err(_) => return Err(JobRejection::Busy),
        };
        let (cancel, cancel_rx) = watch::channel(false);
        let (done, _) = watch::channel(false);
        {
            let mut running = self.running.lock().await;
            if running.contains_key(&request.lease_id) {
                return Err(JobRejection::Duplicate);
            }
            running.insert(
                request.lease_id.clone(),
                JobHandle {
                    cancel,
                    done: done.clone(),
                },
            );
        }
        let args = match request.decode_args() {
            Ok(args) => args,
            Err(error) => {
                self.running.lock().await.remove(&request.lease_id);
                return Err(JobRejection::Invalid(error));
            }
        };
        let (events, receiver) = mpsc::channel(64);
        let spec = JobSpec {
            lease_id: request.lease_id.clone(),
            code: request.code,
            args,
            python_version: request.python_version.unwrap_or(self.limits.default_python),
            gpu_indexes: request.gpu_indexes,
            timeout: Duration::from_secs(request.timeout_secs),
        };
        let runtime = self.runtime.clone();
        let running = self.running.clone();
        tokio::spawn(async move {
            run_job(runtime, running, spec, events, cancel_rx, done).await;
            drop(permit);
        });
        Ok(receiver)
    }

    /// Requests cancellation and waits (bounded) until the sandbox is gone.
    pub async fn cancel_and_wait(&self, lease_id: &str, wait: Duration) -> CancelOutcome {
        let target = {
            let running = self.running.lock().await;
            running
                .get(lease_id)
                .map(|handle| (handle.done.subscribe(), handle.cancel.clone()))
        };
        match target {
            Some((mut done, cancel)) => {
                let _ = cancel.send(true);
                match tokio::time::timeout(wait, done.changed()).await {
                    Ok(Ok(())) | Ok(Err(_)) => CancelOutcome::Done,
                    Err(_) => CancelOutcome::TimedOut,
                }
            }
            None => CancelOutcome::Unknown,
        }
    }

    /// Cancels every running job and waits (bounded) for their sandboxes to
    /// stop. Used when the tunnel drops: the relay can no longer bill, track
    /// or cancel the jobs, so the GPUs must be released here.
    pub async fn cancel_all(&self, wait: Duration) -> usize {
        let handles: Vec<(watch::Sender<bool>, watch::Receiver<bool>)> = {
            let mut running = self.running.lock().await;
            running
                .drain()
                .map(|(_, handle)| (handle.cancel, handle.done.subscribe()))
                .collect()
        };
        let count = handles.len();
        if count == 0 {
            return 0;
        }
        let mut waiters: Vec<watch::Receiver<bool>> =
            handles.iter().map(|(_, done)| done.clone()).collect();
        for (cancel, _) in &handles {
            let _ = cancel.send(true);
        }
        let wait_all = async move {
            for waiter in waiters.iter_mut() {
                // Err means the sender was dropped: the job is over.
                let _ = waiter.changed().await;
            }
        };
        if tokio::time::timeout(wait, wait_all).await.is_err() {
            tracing::warn!(count, "gpu.cancel_all_timeout");
        }
        count
    }
}

async fn run_job(
    runtime: Arc<dyn JobRuntime>,
    running: Arc<Mutex<HashMap<String, JobHandle>>>,
    spec: JobSpec,
    events: mpsc::Sender<GpuEvent>,
    cancel: watch::Receiver<bool>,
    done: watch::Sender<bool>,
) {
    let started = Instant::now();
    let outcome = tokio::time::timeout(
        spec.timeout,
        runtime.run(spec.clone(), events.clone(), cancel.clone()),
    )
    .await;
    match outcome {
        Ok(Ok(())) => {}
        Ok(Err(RuntimeError::Cancelled)) => {
            send(&events, cancelled_error()).await;
        }
        Ok(Err(RuntimeError::JobReported)) => {
            // The sandbox already sent a detailed error event.
        }
        Ok(Err(error)) => {
            tracing::warn!(%error, lease = %spec.lease_id, "job.runtime_failed");
            send(&events, sandbox_error()).await;
        }
        Err(_) => {
            // Dropping the run future only kills the podman client; the
            // sandbox itself would keep the GPU.
            runtime.reap(&spec.lease_id).await;
            send(&events, timeout_error()).await;
        }
    }
    let billed = started.elapsed().as_secs_f64().ceil() as u64;
    send(
        &events,
        GpuEvent::Done {
            billed_seconds: billed,
        },
    )
    .await;
    running.lock().await.remove(&spec.lease_id);
    let _ = done.send(true);
}

/// Terminal events must not block cleanup forever behind a stalled stream.
const EVENT_SEND_TIMEOUT: Duration = Duration::from_secs(10);

async fn send(events: &mpsc::Sender<GpuEvent>, event: GpuEvent) {
    match tokio::time::timeout(EVENT_SEND_TIMEOUT, events.send(event)).await {
        Ok(Ok(())) => {}
        Ok(Err(_)) => {
            tracing::debug!("gpu.event_dropped_no_consumer");
        }
        Err(_) => {
            tracing::warn!("gpu.event_dropped_timeout");
        }
    }
}

fn timeout_error() -> GpuEvent {
    GpuEvent::Error {
        ename: "TimeoutError".to_owned(),
        evalue: "the job exceeded its timeout".to_owned(),
        traceback: Vec::new(),
    }
}

fn cancelled_error() -> GpuEvent {
    GpuEvent::Error {
        ename: "CancelledError".to_owned(),
        evalue: "the job was cancelled".to_owned(),
        traceback: Vec::new(),
    }
}

fn sandbox_error() -> GpuEvent {
    GpuEvent::Error {
        ename: "SandboxError".to_owned(),
        evalue: "the sandbox failed".to_owned(),
        traceback: Vec::new(),
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicBool, Ordering};

    use super::*;

    struct Scripted {
        cancel_seen: Arc<AtomicBool>,
        hang: bool,
    }

    impl JobRuntime for Scripted {
        fn run(
            &self,
            _spec: JobSpec,
            events: mpsc::Sender<GpuEvent>,
            cancel: watch::Receiver<bool>,
        ) -> Pin<Box<dyn Future<Output = Result<(), RuntimeError>> + Send>> {
            let cancel_seen = self.cancel_seen.clone();
            let hang = self.hang;
            Box::pin(async move {
                let _ = events.send(GpuEvent::Started { lease_secs: 0 }).await;
                let _ = events
                    .send(GpuEvent::Stdout {
                        text: "ok".to_owned(),
                    })
                    .await;
                if hang {
                    loop {
                        if *cancel.borrow() {
                            cancel_seen.store(true, Ordering::SeqCst);
                            return Err(RuntimeError::Cancelled);
                        }
                        tokio::time::sleep(Duration::from_millis(5)).await;
                    }
                }
                Ok(())
            })
        }
    }

    fn request() -> GpuJobRequest {
        GpuJobRequest {
            code: "return 1".to_owned(),
            args: "W1tdLHt9XQ".to_owned(),
            gpus: 1,
            timeout_secs: 30,
            lease_id: "lease-1".to_owned(),
            gpu_indexes: vec![0],
            python_version: None,
        }
    }

    fn limits(max_jobs: u32) -> JobLimits {
        JobLimits {
            max_code_bytes: 1024,
            max_jobs,
            max_timeout: Duration::from_secs(60),
            max_gpus: 2,
            default_python: PythonVersion::Py314,
        }
    }

    async fn collect(mut rx: mpsc::Receiver<GpuEvent>) -> Vec<GpuEvent> {
        let mut out = Vec::new();
        while let Some(event) = rx.recv().await {
            out.push(event);
        }
        out
    }

    #[tokio::test]
    async fn a_job_streams_started_events_and_done() {
        let manager = JobManager::new(
            Arc::new(Scripted {
                cancel_seen: Arc::new(AtomicBool::new(false)),
                hang: false,
            }),
            limits(1),
        );
        let rx = manager.start(request(), &[0]).await.expect("admit");
        let events = collect(rx).await;
        assert!(matches!(events.first(), Some(GpuEvent::Started { .. })));
        assert!(matches!(events.last(), Some(GpuEvent::Done { .. })));
        assert!(events.iter().any(|e| matches!(e, GpuEvent::Stdout { .. })));
    }

    #[tokio::test]
    async fn an_absent_runtime_uses_the_node_default() {
        struct Versioned {
            seen: mpsc::UnboundedSender<PythonVersion>,
        }
        impl JobRuntime for Versioned {
            fn run(
                &self,
                spec: JobSpec,
                events: mpsc::Sender<GpuEvent>,
                _cancel: watch::Receiver<bool>,
            ) -> Pin<Box<dyn Future<Output = Result<(), RuntimeError>> + Send>> {
                let seen = self.seen.clone();
                Box::pin(async move {
                    let _ = seen.send(spec.python_version);
                    let _ = events.send(GpuEvent::Started { lease_secs: 0 }).await;
                    Ok(())
                })
            }
        }
        let (seen_tx, mut seen_rx) = mpsc::unbounded_channel();
        let manager = JobManager::new(Arc::new(Versioned { seen: seen_tx }), limits(1));
        let _events = collect(manager.start(request(), &[0]).await.expect("admit")).await;
        assert_eq!(seen_rx.recv().await, Some(PythonVersion::Py314));
    }

    #[tokio::test]
    async fn an_explicit_runtime_is_preserved() {
        struct Versioned {
            seen: mpsc::UnboundedSender<PythonVersion>,
        }
        impl JobRuntime for Versioned {
            fn run(
                &self,
                spec: JobSpec,
                events: mpsc::Sender<GpuEvent>,
                _cancel: watch::Receiver<bool>,
            ) -> Pin<Box<dyn Future<Output = Result<(), RuntimeError>> + Send>> {
                let seen = self.seen.clone();
                Box::pin(async move {
                    let _ = seen.send(spec.python_version);
                    let _ = events.send(GpuEvent::Started { lease_secs: 0 }).await;
                    Ok(())
                })
            }
        }
        let (seen_tx, mut seen_rx) = mpsc::unbounded_channel();
        let manager = JobManager::new(Arc::new(Versioned { seen: seen_tx }), limits(1));
        let mut request = request();
        request.python_version = Some(PythonVersion::Py312);
        let _events = collect(manager.start(request, &[0]).await.expect("admit")).await;
        assert_eq!(seen_rx.recv().await, Some(PythonVersion::Py312));
    }

    #[tokio::test]
    async fn a_timed_out_job_is_reaped() {
        struct NeverRuntime {
            reaped: mpsc::UnboundedSender<String>,
        }
        impl JobRuntime for NeverRuntime {
            fn run(
                &self,
                _spec: JobSpec,
                _events: mpsc::Sender<GpuEvent>,
                _cancel: watch::Receiver<bool>,
            ) -> Pin<Box<dyn Future<Output = Result<(), RuntimeError>> + Send>> {
                Box::pin(std::future::pending())
            }
            fn reap(&self, lease_id: &str) -> Pin<Box<dyn Future<Output = ()> + Send>> {
                let seen = self.reaped.clone();
                let lease = lease_id.to_owned();
                Box::pin(async move {
                    let _ = seen.send(lease);
                })
            }
        }
        let (reaped_tx, mut reaped_rx) = mpsc::unbounded_channel();
        let manager = JobManager::new(Arc::new(NeverRuntime { reaped: reaped_tx }), limits(1));
        let mut request = request();
        request.timeout_secs = 1;
        let rx = manager.start(request, &[0]).await.expect("admit");
        let _events = collect(rx).await;
        let reaped = tokio::time::timeout(Duration::from_secs(5), reaped_rx.recv())
            .await
            .expect("reap must be called on the timeout path");
        assert_eq!(reaped.as_deref(), Some("lease-1"));
    }

    #[tokio::test]
    async fn cancelling_reaches_the_runtime_and_ends_with_an_error() {
        let seen = Arc::new(AtomicBool::new(false));
        let manager = JobManager::new(
            Arc::new(Scripted {
                cancel_seen: seen.clone(),
                hang: true,
            }),
            limits(1),
        );
        let rx = manager.start(request(), &[0]).await.expect("admit");
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert_eq!(
            manager
                .cancel_and_wait("lease-1", Duration::from_secs(1))
                .await,
            CancelOutcome::Done
        );
        let events = collect(rx).await;
        assert!(seen.load(Ordering::SeqCst));
        assert!(
            events
                .iter()
                .any(|e| matches!(e, GpuEvent::Error { ename, .. } if ename == "CancelledError"))
        );
        assert!(matches!(events.last(), Some(GpuEvent::Done { .. })));
    }

    #[tokio::test]
    async fn capacity_and_duplicates_are_refused() {
        let manager = JobManager::new(
            Arc::new(Scripted {
                cancel_seen: Arc::new(AtomicBool::new(false)),
                hang: true,
            }),
            limits(1),
        );
        let first = manager.start(request(), &[0]).await.expect("admit");
        assert!(matches!(
            manager.start(request(), &[0]).await,
            Err(JobRejection::Busy)
        ));
        let mut other = request();
        other.lease_id = "lease-2".to_owned();
        assert!(matches!(
            manager.start(other, &[0]).await,
            Err(JobRejection::Busy)
        ));
        manager
            .cancel_and_wait("lease-1", Duration::from_secs(1))
            .await;
        drop(first);
    }

    #[tokio::test]
    async fn a_duplicate_lease_is_refused_without_spending_a_slot() {
        let manager = JobManager::new(
            Arc::new(Scripted {
                cancel_seen: Arc::new(AtomicBool::new(false)),
                hang: true,
            }),
            limits(2),
        );
        let _first = manager.start(request(), &[0]).await.expect("admit");
        assert!(matches!(
            manager.start(request(), &[0]).await,
            Err(JobRejection::Duplicate)
        ));
    }

    #[tokio::test]
    async fn bad_indexes_are_refused_before_admission() {
        let manager = JobManager::new(
            Arc::new(Scripted {
                cancel_seen: Arc::new(AtomicBool::new(false)),
                hang: false,
            }),
            limits(1),
        );
        assert!(matches!(
            manager.start(request(), &[1]).await,
            Err(JobRejection::Invalid(GpuRequestError::BadIndexes(1)))
        ));
    }
}
