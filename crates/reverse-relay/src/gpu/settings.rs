//! Owner-configured resource settings: GPU-hour prices and per-resource device
//! caps, plus the inventory view of the connected nodes.

use std::collections::BTreeMap;

use reverse_core::inventory::{GpuSettings, InventoryGpuLease, InventoryGpuNode};

use super::registry::{GpuRegistry, ResourceSettings};

impl GpuRegistry {
    /// Applies the owner's price for every resource; returns whether anything changed.
    pub fn set_settings(&self, settings: &[GpuSettings]) -> bool {
        let values: BTreeMap<String, ResourceSettings> = settings
            .iter()
            .filter(|entry| reverse_core::wire::valid_gpu_resource_uri(&entry.resource_uri))
            .map(|entry| {
                (
                    entry.resource_uri.clone(),
                    ResourceSettings {
                        price: entry.price_usd_per_gpu_hour.as_str().to_owned(),
                        max_gpus: entry.max_gpus,
                    },
                )
            })
            .collect();
        let mut inner = self.lock();
        if inner.settings == values {
            return false;
        }
        inner.settings = values;
        drop(inner);
        self.inventory_changed.notify_one();
        true
    }

    /// Every connected GPU node as the inventory describes it.
    #[must_use]
    pub fn snapshot(&self) -> Vec<InventoryGpuNode> {
        let mut inner = self.lock();
        super::registry::purge_expired(&mut inner, self.lease_ttl);
        let mut nodes: Vec<InventoryGpuNode> = inner
            .nodes_by_resource
            .iter()
            .flat_map(|(resource_uri, nodes)| {
                nodes.iter().map(move |node| InventoryGpuNode {
                    node_id: node.node_id.clone(),
                    owner_sub: node.owner_sub.clone(),
                    resource_name: node.resource_name.clone(),
                    resource_uri: resource_uri.clone(),
                    gpus: node.gpus.clone(),
                    max_jobs: node.max_jobs,
                    python_versions: node.python_versions.clone(),
                    hardware: node.hardware.clone(),
                    leases: node
                        .leases
                        .iter()
                        .map(|(lease_id, lease)| InventoryGpuLease {
                            lease_id: lease_id.clone(),
                            owner_sub: lease.owner_sub.clone(),
                            gpus: lease.gpus.clone(),
                        })
                        .collect(),
                })
            })
            .collect();
        nodes.sort_by(|a, b| (&a.resource_uri, &a.node_id).cmp(&(&b.resource_uri, &b.node_id)));
        nodes
    }

    /// Resolves when the inventory may have changed.
    pub async fn inventory_changed(&self) {
        self.inventory_changed.notified().await;
    }
}
