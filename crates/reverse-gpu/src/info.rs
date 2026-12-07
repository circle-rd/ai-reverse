//! What this node offers its pool, read once at startup.

use std::path::Path;

use reverse_agent::hardware;
use reverse_core::wire::{GpuDevice, GpuInfo};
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
}

/// Builds the pool description for the configured devices. On a unified-memory
/// host every device reports its share of the total system memory.
pub fn probe(team: &str, max_jobs: u32, allowed: &[u32]) -> Result<GpuInfo, GpuInfoError> {
    let detected = hardware::detect(Path::new("/"));
    if detected.gpus.is_empty() {
        return Err(GpuInfoError::NoGpu);
    }
    let share = if detected.memory_mb == 0 {
        0
    } else {
        detected.memory_mb / u64::try_from(detected.gpus.len()).unwrap_or(1)
    };
    let mut gpus = Vec::with_capacity(allowed.len());
    for index in allowed {
        let name = detected
            .gpus
            .get(*index as usize)
            .ok_or(GpuInfoError::MissingIndex(*index))?
            .clone();
        gpus.push(GpuDevice {
            index: *index,
            name,
            vram_mb: share,
        });
    }
    Ok(GpuInfo {
        team_slug: team.to_owned(),
        gpus,
        max_jobs,
    })
}
