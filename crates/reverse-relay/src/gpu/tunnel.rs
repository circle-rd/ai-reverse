//! A GPU node's tunnel: fetch its description, declare its resource, register.

use std::sync::Arc;
use std::time::Duration;

use http::{Method, Request, StatusCode, header};
use http_body_util::{BodyExt, Limited};
use hyper::client::conn::http2;
use hyper::upgrade::Upgraded;
use hyper_util::rt::{TokioExecutor, TokioTimer};
use reverse_core::body::{ProxyBody, empty};
use reverse_core::shutdown::triggered;
use reverse_core::wire::{
    GPU_INFO_PATH, GpuInfo, PythonVersion, TUNNEL_AUTHORITY, valid_resource_name,
};

use crate::auth::Identity;
use crate::error::TunnelError;
use crate::gpu::GpuRuntime;
use crate::tunnel_server::TunnelState;

const KEEP_ALIVE_INTERVAL: Duration = Duration::from_secs(15);
const KEEP_ALIVE_TIMEOUT: Duration = Duration::from_secs(10);
const INFO_TIMEOUT: Duration = Duration::from_secs(10);
const MAX_INFO_BYTES: usize = 64 * 1024;
const MAX_GPUS_PER_NODE: usize = 64;
const MAX_JOBS_PER_NODE: u32 = 64;

/// Runs one GPU node's tunnel until it closes.
pub async fn run(
    upgraded: Upgraded,
    identity: &Identity,
    state: &TunnelState,
    runtime: Arc<GpuRuntime>,
) -> Result<(), TunnelError> {
    let (sender, connection) = http2::Builder::new(TokioExecutor::new())
        .timer(TokioTimer::new())
        .keep_alive_interval(KEEP_ALIVE_INTERVAL)
        .keep_alive_timeout(KEEP_ALIVE_TIMEOUT)
        .keep_alive_while_idle(true)
        .adaptive_window(true)
        .handshake::<_, ProxyBody>(upgraded)
        .await
        .map_err(TunnelError::Handshake)?;

    tokio::pin!(connection);
    let info = tokio::select! {
        info = fetch_info(&sender) => info?,
        result = &mut connection => return result.map_err(TunnelError::Connection),
    };
    validate_info(&info)?;
    let declaration = match runtime
        .machine
        .attach(&identity.sub, &info.resource_name)
        .await
    {
        Ok(declaration) => declaration,
        Err(error) => {
            tracing::warn!(user = %identity.account, resource = %info.resource_name, %error, "gpu.attach_refused");
            return Err(TunnelError::Gpu(
                "the resource could not be declared".to_owned(),
            ));
        }
    };
    let resource_uri = declaration.resource_uri;

    let node_id = identity.node_id();
    let lease = runtime.registry.attach(
        &info,
        resource_uri.clone(),
        node_id.clone(),
        identity.sub.clone(),
        sender,
    );
    tracing::info!(
        user = %identity.account,
        resource = %resource_uri,
        node_id = %node_id,
        gpus = info.gpus.len(),
        "gpu.node_registered"
    );
    let mut shutdown = state.shutdown.clone();
    tokio::select! {
        result = &mut connection => result.map_err(TunnelError::Connection),
        () = lease.replaced() => Ok(()),
        () = triggered(&mut shutdown) => Ok(()),
    }
}

async fn fetch_info(
    sender: &hyper::client::conn::http2::SendRequest<ProxyBody>,
) -> Result<GpuInfo, TunnelError> {
    let request = Request::builder()
        .method(Method::GET)
        .uri(format!("http://{TUNNEL_AUTHORITY}{GPU_INFO_PATH}"))
        .header(header::ACCEPT, "application/json")
        .body(empty())?;
    let response = tokio::time::timeout(INFO_TIMEOUT, sender.clone().send_request(request))
        .await
        .map_err(|_| TunnelError::Gpu("the node did not answer the node probe".to_owned()))?
        .map_err(TunnelError::Handshake)?;
    if response.status() != StatusCode::OK {
        return Err(TunnelError::Gpu(format!(
            "the node answered the node probe with {}",
            response.status()
        )));
    }
    let body = tokio::time::timeout(
        INFO_TIMEOUT,
        Limited::new(response.into_body(), MAX_INFO_BYTES).collect(),
    )
    .await
    .map_err(|_| TunnelError::Gpu("the node did not finish the node probe".to_owned()))?
    .map_err(|_| TunnelError::Gpu("the node probe body is unreadable or too large".to_owned()))?
    .to_bytes();
    serde_json::from_slice(&body)
        .map_err(|_| TunnelError::Gpu("the node probe is not valid JSON".to_owned()))
}

fn validate_info(info: &GpuInfo) -> Result<(), TunnelError> {
    if !valid_resource_name(&info.resource_name) {
        return Err(TunnelError::Gpu("invalid resource name".to_owned()));
    }
    if info.gpus.is_empty() || info.gpus.len() > MAX_GPUS_PER_NODE {
        return Err(TunnelError::Gpu("invalid GPU list".to_owned()));
    }
    if info.max_jobs == 0 || info.max_jobs > MAX_JOBS_PER_NODE {
        return Err(TunnelError::Gpu("invalid max jobs".to_owned()));
    }
    if info.python_versions.is_empty() || info.python_versions.len() > PythonVersion::ALL.len() {
        return Err(TunnelError::Gpu("invalid Python runtime list".to_owned()));
    }
    let mut seen = Vec::new();
    for version in &info.python_versions {
        if seen.contains(version) {
            return Err(TunnelError::Gpu("duplicate Python runtime".to_owned()));
        }
        seen.push(*version);
    }
    let mut seen = Vec::new();
    for gpu in &info.gpus {
        if seen.contains(&gpu.index) {
            return Err(TunnelError::Gpu("duplicate GPU index".to_owned()));
        }
        seen.push(gpu.index);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use reverse_core::wire::GpuDevice;

    fn info() -> GpuInfo {
        GpuInfo {
            resource_name: "rig-a".to_owned(),
            gpus: vec![GpuDevice {
                index: 0,
                name: "GPU".to_owned(),
                vram_mb: 1024,
            }],
            max_jobs: 2,
            python_versions: vec![PythonVersion::Py314],
            hardware: None,
        }
    }

    #[test]
    fn a_gpu_info_is_validated_before_use() {
        assert!(validate_info(&info()).is_ok());
        let mut bad = info();
        bad.resource_name = "Rig-a".to_owned();
        assert!(validate_info(&bad).is_err());
        let mut bad = info();
        bad.gpus.clear();
        assert!(validate_info(&bad).is_err());
        let mut bad = info();
        bad.gpus.push(bad.gpus[0].clone());
        assert!(validate_info(&bad).is_err());
        let mut bad = info();
        bad.max_jobs = 0;
        assert!(validate_info(&bad).is_err());
        let mut bad = info();
        bad.python_versions.clear();
        assert!(validate_info(&bad).is_err());
        let mut bad = info();
        bad.python_versions.push(PythonVersion::Py314);
        assert!(validate_info(&bad).is_err());
    }
}
