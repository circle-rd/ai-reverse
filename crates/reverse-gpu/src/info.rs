//! What this node offers its resource, read once at startup.

use std::path::Path;
use std::process::Stdio;
use std::time::Duration;

use reverse_core::wire::{GpuDevice, GpuInfo, HardwareInfo, HardwareKind, PythonVersion};
use thiserror::Error;

const SMI_TIMEOUT: Duration = Duration::from_secs(5);
const SMI_PATH: &str = "/usr/local/bin:/usr/bin:/bin";

/// Why the node cannot describe a coherent set of devices.
#[derive(Debug, Error, PartialEq, Eq)]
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
    /// The host probe itself failed to run.
    #[error("the host probe failed: {0}")]
    Probe(String),
}

/// Host identity reported in the private inventory; both fields stay operator-declared.
#[derive(Debug, Clone, Default)]
pub struct HostIdentity {
    /// Owner-scoped host pseudonym.
    pub host_id: Option<reverse_core::host_identity::HostId>,
    /// Operator-declared local hostname.
    pub hostname: Option<reverse_core::host_identity::HostName>,
}

/// Builds the resource description for the configured devices.
///
/// `nvidia-smi` is the only source that preserves the real device index. On GB10
/// (DGX Spark) the driver reports memory as `[N/A]`; there, and only there, the
/// node falls back to the unified-memory share per configured index. A failing
/// or absent driver is an error, never a silent fallback.
pub async fn probe(
    resource_name: &str,
    max_jobs: u32,
    allowed: &[u32],
    python_versions: &[PythonVersion],
    identity: HostIdentity,
) -> Result<GpuInfo, GpuInfoError> {
    // Synchronous filesystem reads stay off the async runtime.
    let mut detected =
        tokio::task::spawn_blocking(|| reverse_agent::hardware::detect(Path::new("/")))
            .await
            .map_err(|error| GpuInfoError::Probe(error.to_string()))?;
    detected.host_id = identity.host_id;
    detected.hostname = identity.hostname;
    let parsed = nvidia_smi_devices().await;
    let devices = select_devices(allowed, parsed, &detected)?;
    if devices.is_empty() {
        return Err(GpuInfoError::NoGpu);
    }
    Ok(GpuInfo {
        resource_name: resource_name.to_owned(),
        gpus: devices,
        max_jobs,
        python_versions: python_versions.to_vec(),
        hardware: Some(detected),
    })
}

/// One device row of `nvidia-smi --query-gpu`. `vram_mb` is `None` when the
/// driver prints `[N/A]` (unified-memory GB10).
#[derive(Debug, PartialEq, Eq)]
struct ParsedDevice {
    index: u32,
    name: String,
    vram_mb: Option<u64>,
}

/// Runs `nvidia-smi` with a hard deadline; `None` when the tool fails or times out.
async fn nvidia_smi_devices() -> Option<Vec<ParsedDevice>> {
    let mut command = tokio::process::Command::new("nvidia-smi");
    command
        .arg("--query-gpu=index,name,memory.total")
        .arg("--format=csv,noheader,nounits")
        .env_clear()
        .env("PATH", SMI_PATH)
        .stdin(Stdio::null())
        .stderr(Stdio::null())
        .kill_on_drop(true);
    let output = tokio::time::timeout(SMI_TIMEOUT, command.output())
        .await
        .ok()?
        .ok()?;
    if !output.status.success() {
        return None;
    }
    let text = String::from_utf8(output.stdout).ok()?;
    Some(parse_nvidia_smi_csv(&text))
}

/// Parses the CSV output; malformed rows are skipped, never fatal.
fn parse_nvidia_smi_csv(text: &str) -> Vec<ParsedDevice> {
    let mut devices = Vec::new();
    for line in text.lines() {
        let mut fields = line.split(',').map(str::trim);
        let Some(index) = fields.next().and_then(|raw| raw.parse::<u32>().ok()) else {
            continue;
        };
        let Some(name) = fields.next().filter(|name| !name.is_empty()) else {
            continue;
        };
        if fields.next().is_none() {
            continue;
        }
        let vram_mb = line
            .split(',')
            .nth(2)
            .map(str::trim)
            .and_then(|raw| raw.parse::<f64>().ok())
            .map(|mib| mib.round() as u64);
        devices.push(ParsedDevice {
            index,
            name: name.to_owned(),
            vram_mb,
        });
    }
    devices
}

fn select_devices(
    allowed: &[u32],
    parsed: Option<Vec<ParsedDevice>>,
    detected: &HardwareInfo,
) -> Result<Vec<GpuDevice>, GpuInfoError> {
    let devices = match parsed {
        Some(devices) if !devices.is_empty() => devices,
        Some(_) | None => {
            if detected.kind == HardwareKind::DgxSpark {
                // The fallback exists for a driver that cannot state memory figures,
                // never for a failed probe: a broken driver yields Driver, always.
                return Err(GpuInfoError::Driver);
            }
            return Err(if detected.gpus.is_empty() {
                GpuInfoError::NoGpu
            } else {
                GpuInfoError::Driver
            });
        }
    };
    let is_gb10 = detected.kind == HardwareKind::DgxSpark;
    let share = if allowed.is_empty() {
        0
    } else {
        detected.memory_mb / u64::try_from(allowed.len()).unwrap_or(1)
    };
    let mut gpus = Vec::with_capacity(allowed.len());
    for &index in allowed {
        let device = devices
            .iter()
            .find(|device| device.index == index)
            .ok_or(GpuInfoError::MissingIndex(index))?;
        let vram_mb = match device.vram_mb {
            Some(vram_mb) => vram_mb,
            None if is_gb10 => share,
            None => return Err(GpuInfoError::Driver),
        };
        gpus.push(GpuDevice {
            index,
            name: device.name.clone(),
            vram_mb,
        });
    }
    Ok(gpus)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn detected(kind: HardwareKind, memory_mb: u64) -> HardwareInfo {
        HardwareInfo {
            host_id: None,
            hostname: None,
            kind,
            product: None,
            vendor: None,
            gpus: Vec::new(),
            memory_mb,
            cpu_arch: "aarch64".to_owned(),
            cpu_cores: 0,
        }
    }

    #[test]
    fn csv_rows_are_parsed_and_bad_rows_skipped() {
        let devices = parse_nvidia_smi_csv(
            "0, NVIDIA GB10, N/A\n\
             notanumber, broken, 1024\n\
             2, NVIDIA RTX PRO 6000, 97280\n",
        );
        assert_eq!(devices.len(), 2);
        assert_eq!(devices[0].vram_mb, None);
        assert_eq!(devices[1].name, "NVIDIA RTX PRO 6000");
        assert_eq!(devices[1].vram_mb, Some(97280));
    }

    #[test]
    fn missing_index_is_rejected_even_for_gb10() {
        let detected = detected(HardwareKind::DgxSpark, 120_000);
        let devices = vec![ParsedDevice {
            index: 0,
            name: "NVIDIA GB10".to_owned(),
            vram_mb: None,
        }];
        let result = select_devices(&[0, 1], Some(devices), &detected);
        assert_eq!(result, Err(GpuInfoError::MissingIndex(1)));
    }

    #[test]
    fn unreadable_memory_falls_back_to_the_gb10_share() {
        let detected = detected(HardwareKind::DgxSpark, 120_000);
        let devices = vec![ParsedDevice {
            index: 0,
            name: "NVIDIA GB10".to_owned(),
            vram_mb: None,
        }];
        let gpus = select_devices(&[0], Some(devices), &detected).unwrap();
        assert_eq!(gpus[0].vram_mb, 120_000);
        assert_eq!(gpus[0].name, "NVIDIA GB10");
    }

    #[test]
    fn unreadable_memory_on_a_non_spark_host_is_a_driver_error() {
        let detected = detected(HardwareKind::Other, 65_536);
        let devices = vec![ParsedDevice {
            index: 0,
            name: "NVIDIA RTX".to_owned(),
            vram_mb: None,
        }];
        assert_eq!(
            select_devices(&[0], Some(devices), &detected),
            Err(GpuInfoError::Driver)
        );
    }

    #[test]
    fn an_absent_driver_is_a_driver_error_not_a_silent_gb10() {
        let spark = detected(HardwareKind::DgxSpark, 120_000);
        assert_eq!(
            select_devices(&[0], None, &spark),
            Err(GpuInfoError::Driver)
        );

        let other = detected(HardwareKind::Other, 65_536);
        assert_eq!(select_devices(&[0], None, &other), Err(GpuInfoError::NoGpu));
    }

    #[test]
    fn healthy_rows_are_used_even_when_another_row_was_malformed() {
        let detected = detected(HardwareKind::Other, 65_536);
        let devices = parse_nvidia_smi_csv("0, NVIDIA A, 8192\ngarbage\n");
        let gpus = select_devices(&[0], Some(devices), &detected).unwrap();
        assert_eq!(gpus[0].vram_mb, 8192);
    }
}
