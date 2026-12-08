//! GPU sharing: nodes, leases, the public job API and the machine identity.

pub mod api;
pub mod authz;
pub(crate) mod billing;
pub mod registry;
mod settings;
pub mod tunnel;

use std::sync::Arc;

use crate::gpu::authz::MachineClient;
use crate::gpu::registry::{GpuLimits, GpuRegistry};

/// Shared GPU state built once at startup.
pub struct GpuRuntime {
    /// Nodes and leases.
    pub registry: Arc<GpuRegistry>,
    /// auth-service and wallet client.
    pub machine: Arc<MachineClient>,
    /// Admission limits.
    pub limits: GpuLimits,
}
