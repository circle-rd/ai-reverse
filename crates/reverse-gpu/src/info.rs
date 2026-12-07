//! What this node offers its pool, read once at startup.

use std::path::Path;
use std::process::Command;

use reverse_agent::hardware;
use reverse_core::wire::{GpuDevice, GpuInfo, HardwareKind};
use thiserror::Error;

/// Why the node cannot describe a coherent set of devices.
#[derive(Debug, Error)]
pub enum GpuInfoError {
    /// The host exposes no NVIDIA GPU.
    #[error("no NVIDIA GPU was found on this host")]
    NoGpu,
    /// An allowed index does not map to a detected device.
    #[error("GPU index {0} is not present")]
    MissingIndex(u32),
    /// The driver tools could not describe the devices.
    #[error("the NVIDIA driver could not describe its devices")]
    Driver,
}

/// Builds the pool description for the configured devices.
///
/// `nvidia-smi` is the only source that preserves the real device index and its
/// memory. Unified-memory GB10 hosts whose driver reports `Unknown` fall back to
/// one `NVIDIA GB10` device per configured index with their share of system RAM.
pub fn probe(team: &str, max_jobs: u32, allowed: &[u32]) -> Result<GpuInfo, GpuInfoError> {
    let detected = hardware::detect(Path::new("/"));
    let devices = match nvidia_smi_devices() {
        Some(devices) if !devices.is_empty() => devices,
        _ if detected.kind == HardwareKind::DgxSpark => {
            let share = if allowed.is_empty() {
                0
            } else {
                detected.memory_mb / u64::try_from(allowed.len()).unwrap_or(1)
            };
            allowed
                .iter()
                .map(|index| GpuDevice {
                    index: *index,
                    name: "NVIDIA GB10".to_owned(),
                    vram_mb: share,
                })
                .collect()
        }
        _ if !detected.gpus.is_empty() => {
            return Err(GpuInfoError::Driver);
        }
        _ => return Err(GpuInfoError::NoGpu),
    };

    let mut gpus = Vec::with_capacity(allowed.len());
    for index in allowed {
        let device = devices
            .iter()
            .find(|device| device.index == *index)
            .ok_or(GpuInfoError::MissingIndex(*index))?;
        gpus.push(device.clone());
    }
    if gpus.is_empty() {
        return Err(GpuInfoError::NoGpu);
    }
    Ok(GpuInfo {
        team_slug: team.to_owned(),
        gpus,
        max_jobs,
    })
}

fn nvidia_smi_devices() -> Option<Vec<GpuDevice>> {
    let output = Command::new("nvidia-smi")
        .args([
            "--query-gpu=index,name,memory.total",
            "--format=csv,noheader,nounits",
        ])
        .output()
        .ok()?;
    if !output.status.success() {
        return None;
    }
    let text = String::from_utf8(output.stdout).ok()?;
    let mut devices = Vec::new();
    for line in text.lines() {
        let mut fields = line.split(',').map(str::trim);
        let index = fields.next()?.parse::<u32>().ok()?;
        let name = fields.next()?.to_owned();
        let vram_mb = fields.next()?.parse::<f64>().ok()?.round() as u64;
        if name.is_empty() {
            continue;
        }
        devices.push(GpuDevice {
            index,
            name,
            vram_mb,
        });
    }
    Some(devices)
}
