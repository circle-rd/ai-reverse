//! GPU node: shares the machine's GPUs as a resource through the relay.

pub mod config;
mod events;
mod handler;
mod info;
mod jobs;
mod runtime;

use std::sync::Arc;

use reverse_agent::error::TunnelError;
use reverse_agent::tunnel;
use reverse_core::wire::GpuInfo;
use thiserror::Error;
use tokio::sync::watch;

pub use config::GpuConfig;

use crate::handler::GpuHandler;
use crate::jobs::{JobLimits, JobManager, JobRuntime};
use crate::runtime::{FakeRuntime, PodmanRuntime};

/// Why the node could not start.
#[derive(Debug, Error)]
pub enum RunError {
    /// The host does not expose the configured devices.
    #[error(transparent)]
    Info(#[from] info::GpuInfoError),
    /// The tunnel could not start or ended with an error.
    #[error(transparent)]
    Tunnel(#[from] TunnelError),
    /// The device probe task itself crashed.
    #[error("the GPU probe task crashed: {0}")]
    Probe(String),
}

/// Runs the GPU node until `shutdown` flips to `true`.
pub async fn run(config: GpuConfig, shutdown: watch::Receiver<bool>) -> Result<(), RunError> {
    let probe_config = (
        config.resource_name.clone(),
        config.max_jobs,
        config.allowed_indexes.clone(),
    );
    let python_versions: Vec<_> = config.images.keys().copied().collect();
    let identity = info::HostIdentity {
        host_id: config.host_id,
        hostname: config.hostname,
    };
    let info = info::probe(
        &probe_config.0,
        probe_config.1,
        &probe_config.2,
        &python_versions,
        identity,
    )
    .await
    .map(Arc::new)
    .map_err(RunError::Info)?;
    let runtime: Arc<dyn JobRuntime> = match config.runtime {
        config::RuntimeKind::Podman => Arc::new(PodmanRuntime::new(
            config.images.clone(),
            config.memory_mb,
            config.cpus,
            config.pids,
            config.tmpfs_mb,
        )),
        config::RuntimeKind::Fake => Arc::new(FakeRuntime),
    };
    let manager = Arc::new(JobManager::new(
        runtime,
        JobLimits {
            max_code_bytes: config.max_code_bytes,
            max_jobs: config.max_jobs,
            max_timeout: config.max_timeout,
            max_gpus: u32::try_from(info.gpus.len()).unwrap_or(u32::MAX),
            default_python: config.default_python,
        },
    ));
    let handler = Arc::new(GpuHandler::new(info.clone(), manager, config.max_job_bytes));
    tracing::info!(
        resource = %config.resource_name,
        gpus = %gpu_summary(&info),
        max_jobs = config.max_jobs,
        "gpu.starting"
    );
    let node = Arc::new(config.node);
    tunnel::run_with(node, handler, shutdown).await?;
    Ok(())
}

fn gpu_summary(info: &GpuInfo) -> String {
    info.gpus
        .iter()
        .map(|gpu| format!("{}:{}", gpu.index, gpu.name))
        .collect::<Vec<_>>()
        .join(",")
}
