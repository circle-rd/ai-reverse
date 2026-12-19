//! Connected GPU nodes, their resources, leases and prices.

use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, Mutex, MutexGuard};

use hyper::client::conn::http2::SendRequest;
use reverse_core::body::ProxyBody;
use reverse_core::wire::{GpuDevice, GpuInfo, HardwareInfo, PythonVersion};
use tokio::sync::Notify;

/// A handle to one GPU node's tunnel.
pub type TunnelSender = SendRequest<ProxyBody>;

/// Admission ceilings of the relay.
#[derive(Debug, Clone, Copy)]
pub struct GpuLimits {
    /// Concurrent leases one consumer may hold across resources.
    pub max_per_user: usize,
    /// Bounded wait queue per resource.
    pub max_queue: usize,
}

impl Default for GpuLimits {
    fn default() -> Self {
        Self {
            max_per_user: 2,
            max_queue: 64,
        }
    }
}

/// What a consumer asks for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct GpuAsk {
    /// Devices the job needs.
    pub gpus: u32,
    /// Python runtime the job needs, or `None` for any/default.
    pub python: Option<PythonVersion>,
}

/// One job lease held on a node.
#[derive(Debug, Clone)]
pub struct LeaseInfo {
    /// Consumer the lease runs for.
    pub owner_sub: String,
    /// Devices held.
    pub gpus: Vec<u32>,
    /// When the lease was granted; used to retire leases whose job died with
    /// its node without the relay ever being told.
    pub leased_at: std::time::Instant,
}

pub(super) struct Node {
    pub(super) generation: u64,
    pub(super) replaced: Arc<Notify>,
    pub(super) node_id: String,
    pub(super) owner_sub: String,
    pub(super) resource_name: String,
    pub(super) gpus: Vec<GpuDevice>,
    pub(super) max_jobs: u32,
    pub(super) python_versions: Vec<PythonVersion>,
    pub(super) hardware: Option<HardwareInfo>,
    pub(super) sender: TunnelSender,
    pub(super) leases: BTreeMap<String, LeaseInfo>,
    pub(super) last_used: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct ResourceSettings {
    pub(super) price: String,
    pub(super) max_gpus: u32,
}

#[derive(Default)]
pub(super) struct Inner {
    pub(super) next_generation: u64,
    pub(super) next_use: u64,
    pub(super) nodes_by_resource: HashMap<String, Vec<Node>>,
    pub(super) settings: BTreeMap<String, ResourceSettings>,
    pub(super) active_by_user: HashMap<String, usize>,
    pub(super) queued: HashMap<String, usize>,
}

/// Shared state of every GPU tunnel.
pub struct GpuRegistry {
    pub(super) inner: Mutex<Inner>,
    pub(super) changed: Notify,
    pub(super) inventory_changed: Notify,
    /// How long a lease may outlive its job; leases of crashed jobs are
    /// reclaimed after this bound. Callers should pass at least twice the
    /// lease cap plus the relay-side shutdown margin (cancel timeout plus
    /// drain), so a lease cannot expire while its sandbox is still running.
    pub(super) lease_ttl: std::time::Duration,
}

/// A node that can take the job, with the devices it granted.
pub struct GpuRoute {
    /// The node's tunnel.
    pub sender: TunnelSender,
    /// Public node id.
    pub node_id: String,
    /// Owner of the device-flow credential, the provider to pay.
    pub node_owner_sub: String,
    /// Device indexes granted for this lease.
    pub gpus: Vec<u32>,
    /// Keeps the lease registered until dropped.
    pub guard: LeaseGuard,
}

/// Where a running lease lives, for an explicit cancel.
pub struct FoundLease {
    /// Resource the lease belongs to.
    pub resource_uri: String,
    /// Node holding the lease.
    pub node_id: String,
    /// Consumer the lease belongs to.
    pub owner_sub: String,
    /// The node's tunnel.
    pub sender: TunnelSender,
}

/// Why a lease could not be granted.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AcquireError {
    /// No GPU node is connected to the resource.
    UnknownResource,
    /// The consumer already holds its allowed number of leases.
    PerUserLimit,
    /// The job asks for more devices than the owner allows.
    TooManyGpus,
    /// Every node is at capacity.
    Full,
    /// No node of the resource offers the requested Python runtime.
    PythonUnavailable,
    /// The bounded wait queue is full.
    QueueFull,
}

/// Releases a lease when the job ends or its task is dropped.
pub struct LeaseGuard {
    registry: Arc<GpuRegistry>,
    resource_uri: String,
    lease_id: String,
}

impl Drop for LeaseGuard {
    fn drop(&mut self) {
        self.registry.release(&self.resource_uri, &self.lease_id);
    }
}

/// Keeps one node registered; dropping it detaches the node.
pub struct NodeGuard {
    registry: Arc<GpuRegistry>,
    resource_uri: String,
    node_id: String,
    generation: u64,
    replaced: Arc<Notify>,
}

impl NodeGuard {
    /// Resolves when a newer tunnel for the same node took over.
    pub async fn replaced(&self) {
        self.replaced.notified().await;
    }
}

impl Drop for NodeGuard {
    fn drop(&mut self) {
        self.registry
            .detach(&self.resource_uri, &self.node_id, self.generation);
    }
}

/// Counts the waiters queued for a resource, so the queue stays bounded.
pub struct QueueSlot {
    registry: Arc<GpuRegistry>,
    resource_uri: String,
}

impl Drop for QueueSlot {
    fn drop(&mut self) {
        let mut inner = self.registry.lock();
        if let Some(count) = inner.queued.get_mut(&self.resource_uri) {
            *count = count.saturating_sub(1);
            if *count == 0 {
                inner.queued.remove(&self.resource_uri);
            }
        }
    }
}

impl GpuRegistry {
    /// An empty registry. `lease_ttl` bounds how long a lease may outlive its
    /// job; use twice the lease cap plus the relay-side shutdown margin.
    #[must_use]
    pub fn new(lease_ttl: std::time::Duration) -> Arc<Self> {
        Arc::new(Self {
            inner: Mutex::new(Inner::default()),
            changed: Notify::new(),
            inventory_changed: Notify::new(),
            lease_ttl,
        })
    }

    pub(super) fn lock(&self) -> MutexGuard<'_, Inner> {
        self.inner.lock().expect("gpu registry lock poisoned")
    }

    /// Registers a node; a reconnect replaces the previous tunnel of the same node.
    pub fn attach(
        self: &Arc<Self>,
        info: &GpuInfo,
        resource_uri: String,
        node_id: String,
        owner_sub: String,
        sender: TunnelSender,
    ) -> NodeGuard {
        let replaced = Arc::new(Notify::new());
        let hardware = info
            .hardware
            .as_ref()
            .map(|hardware| hardware.scoped_to_owner(&owner_sub));
        let mut inner = self.lock();
        inner.next_generation += 1;
        let generation = inner.next_generation;
        let nodes = inner
            .nodes_by_resource
            .entry(resource_uri.clone())
            .or_default();
        let previous = nodes
            .iter()
            .position(|node| node.node_id == node_id)
            .map(|index| nodes.swap_remove(index));
        let (leases, replaced_notify) = match previous {
            Some(old) => {
                tracing::info!(resource = %resource_uri, node_id = %node_id, leases = old.leases.len(), "gpu.node_replaced_leases_retained");
                (old.leases, Some(old.replaced))
            }
            None => (BTreeMap::new(), None),
        };
        nodes.push(Node {
            generation,
            replaced: replaced.clone(),
            node_id: node_id.clone(),
            owner_sub,
            resource_name: info.resource_name.clone(),
            gpus: info.gpus.clone(),
            max_jobs: info.max_jobs,
            python_versions: info.python_versions.clone(),
            hardware,
            sender,
            leases,
            last_used: 0,
        });
        drop(inner);
        if let Some(old) = replaced_notify {
            old.notify_one();
        }
        self.changed.notify_waiters();
        self.inventory_changed.notify_one();
        NodeGuard {
            registry: self.clone(),
            resource_uri,
            node_id,
            generation,
            replaced,
        }
    }

    /// Whether any node serves the resource.
    #[must_use]
    pub fn known(&self, resource_uri: &str) -> bool {
        self.lock()
            .nodes_by_resource
            .get(resource_uri)
            .is_some_and(|nodes| !nodes.is_empty())
    }

    /// Finds a running lease by its id, for an authenticated cancel.
    #[must_use]
    pub fn lease(&self, lease_id: &str) -> Option<FoundLease> {
        let inner = self.lock();
        inner
            .nodes_by_resource
            .iter()
            .find_map(|(resource_uri, nodes)| {
                nodes.iter().find_map(|node| {
                    node.leases.get(lease_id).map(|lease| FoundLease {
                        resource_uri: resource_uri.clone(),
                        node_id: node.node_id.clone(),
                        owner_sub: lease.owner_sub.clone(),
                        sender: node.sender.clone(),
                    })
                })
            })
    }

    /// Tunnels held by one account across every GPU resource.
    #[must_use]
    pub fn tunnel_count(&self, owner_sub: &str) -> usize {
        self.lock()
            .nodes_by_resource
            .values()
            .flat_map(|nodes| nodes.iter())
            .filter(|node| node.owner_sub == owner_sub)
            .count()
    }

    /// The current price of the resource, when the owner set one.
    #[must_use]
    pub fn price(&self, resource_uri: &str) -> Option<String> {
        self.lock()
            .settings
            .get(resource_uri)
            .map(|entry| entry.price.clone())
    }

    /// The devices one job may request from the resource (8 until the owner decides).
    #[must_use]
    pub fn max_gpus(&self, resource_uri: &str) -> u32 {
        self.lock()
            .settings
            .get(resource_uri)
            .map_or(8, |entry| entry.max_gpus)
    }

    /// Total active leases across the nodes of a resource.
    #[must_use]
    pub fn lease_load(&self, resource_uri: &str) -> usize {
        self.lock()
            .nodes_by_resource
            .get(resource_uri)
            .map(|nodes| nodes.iter().map(|node| node.leases.len()).sum())
            .unwrap_or(0)
    }

    /// How many nodes of the resource can serve `gpus` right now for `python`.
    #[must_use]
    pub fn available_slots(
        &self,
        resource_uri: &str,
        gpus: u32,
        python: Option<PythonVersion>,
    ) -> usize {
        let mut inner = self.lock();
        purge_expired(&mut inner, self.lease_ttl);
        inner
            .nodes_by_resource
            .get(resource_uri)
            .map(|nodes| {
                nodes
                    .iter()
                    .filter(|node| {
                        python.is_none_or(|p| node.python_versions.contains(&p))
                            && node.leases.len() < node.max_jobs as usize
                            && free_indexes(node, gpus).is_some()
                    })
                    .count()
            })
            .unwrap_or(0)
    }

    /// Ranks the resources an auto job may run on: only those whose owner allows the
    /// requested devices and that have a node with capacity for them, cheapest price first,
    /// then least loaded, then by URI for determinism.
    #[must_use]
    pub fn rank_auto(
        &self,
        candidates: &[String],
        gpus: u32,
        python: Option<PythonVersion>,
    ) -> Vec<String> {
        let mut ranked: Vec<(u64, usize, &String)> = Vec::new();
        for uri in candidates {
            if gpus > self.max_gpus(uri) {
                continue;
            }
            if self.available_slots(uri, gpus, python) == 0 {
                continue;
            }
            let price = self
                .price(uri)
                .and_then(|raw| raw.parse::<f64>().ok())
                .filter(|price| price.is_finite() && *price >= 0.0)
                .unwrap_or(0.0);
            // Integer micro-units keep the ordering exact and total.
            let price_micros = (price * 1_000_000.0) as u64;
            ranked.push((price_micros, self.lease_load(uri), uri));
        }
        ranked.sort_unstable();
        ranked.into_iter().map(|(_, _, uri)| uri.clone()).collect()
    }

    /// Every Python runtime at least one connected node offers, sorted.
    #[must_use]
    pub fn available_python_versions(&self, resource_uri: &str) -> Vec<PythonVersion> {
        let inner = self.lock();
        let mut versions: Vec<PythonVersion> = inner
            .nodes_by_resource
            .get(resource_uri)
            .map(|nodes| {
                nodes
                    .iter()
                    .flat_map(|node| node.python_versions.iter().copied())
                    .collect()
            })
            .unwrap_or_default();
        versions.sort_unstable();
        versions.dedup();
        versions
    }

    /// Takes a bounded place in the wait queue, or refuses when it is full.
    pub fn queue(
        self: &Arc<Self>,
        resource_uri: &str,
        limits: GpuLimits,
    ) -> Result<QueueSlot, AcquireError> {
        let mut inner = self.lock();
        let queued = inner.queued.get(resource_uri).copied().unwrap_or(0);
        if queued >= limits.max_queue {
            return Err(AcquireError::QueueFull);
        }
        inner.queued.insert(resource_uri.to_owned(), queued + 1);
        Ok(QueueSlot {
            registry: self.clone(),
            resource_uri: resource_uri.to_owned(),
        })
    }

    /// Grants a lease when a node has free capacity for the requested devices.
    pub fn try_acquire(
        self: &Arc<Self>,
        resource_uri: &str,
        gpus: u32,
        owner_sub: &str,
        lease_id: &str,
        limits: GpuLimits,
    ) -> Result<GpuRoute, AcquireError> {
        self.try_acquire_with_python(
            resource_uri,
            GpuAsk { gpus, python: None },
            owner_sub,
            lease_id,
            limits,
        )
    }

    /// Grants a lease, optionally restricted to a Python runtime.
    pub fn try_acquire_with_python(
        self: &Arc<Self>,
        resource_uri: &str,
        ask: GpuAsk,
        owner_sub: &str,
        lease_id: &str,
        limits: GpuLimits,
    ) -> Result<GpuRoute, AcquireError> {
        let mut inner = self.lock();
        purge_expired(&mut inner, self.lease_ttl);
        if inner.active_by_user.get(owner_sub).copied().unwrap_or(0) >= limits.max_per_user {
            return Err(AcquireError::PerUserLimit);
        }
        let nodes = match inner.nodes_by_resource.get(resource_uri) {
            Some(nodes) if !nodes.is_empty() => nodes,
            _ => return Err(AcquireError::UnknownResource),
        };
        if let Some(version) = ask.python
            && !nodes
                .iter()
                .any(|node| node.python_versions.contains(&version))
        {
            return Err(AcquireError::PythonUnavailable);
        }
        inner.next_use += 1;
        let stamp = inner.next_use;
        let picked = {
            let nodes = inner
                .nodes_by_resource
                .get(resource_uri)
                .ok_or(AcquireError::UnknownResource)?;
            let mut best: Option<(usize, usize, u64, Vec<u32>)> = None;
            for (index, node) in nodes.iter().enumerate() {
                if ask
                    .python
                    .is_some_and(|version| !node.python_versions.contains(&version))
                {
                    continue;
                }
                if node.leases.len() >= node.max_jobs as usize {
                    continue;
                }
                let Some(free) = free_indexes(node, ask.gpus) else {
                    continue;
                };
                let candidate = (index, node.leases.len(), node.last_used, free);
                if best
                    .as_ref()
                    .is_none_or(|current| (candidate.1, candidate.2) < (current.1, current.2))
                {
                    best = Some(candidate);
                }
            }
            let (index, _, _, indexes) = best.ok_or(AcquireError::Full)?;
            let node = nodes.get(index).ok_or(AcquireError::Full)?;
            (
                index,
                indexes,
                node.generation,
                node.node_id.clone(),
                node.owner_sub.clone(),
                node.sender.clone(),
            )
        };
        let (index, indexes, _generation, node_id, node_owner_sub, sender) = picked;
        {
            let node = inner
                .nodes_by_resource
                .get_mut(resource_uri)
                .and_then(|nodes| nodes.get_mut(index))
                .ok_or(AcquireError::Full)?;
            node.leases.insert(
                lease_id.to_owned(),
                LeaseInfo {
                    owner_sub: owner_sub.to_owned(),
                    gpus: indexes.clone(),
                    leased_at: std::time::Instant::now(),
                },
            );
            node.last_used = stamp;
        }
        *inner
            .active_by_user
            .entry(owner_sub.to_owned())
            .or_default() += 1;
        drop(inner);
        self.inventory_changed.notify_one();
        Ok(GpuRoute {
            sender,
            node_id: node_id.clone(),
            node_owner_sub,
            gpus: indexes,
            guard: LeaseGuard {
                registry: self.clone(),
                resource_uri: resource_uri.to_owned(),
                lease_id: lease_id.to_owned(),
            },
        })
    }

    /// Waits for capacity until the deadline, using the registry's change signal.
    pub async fn acquire(
        self: &Arc<Self>,
        resource_uri: &str,
        gpus: u32,
        owner_sub: &str,
        lease_id: &str,
        limits: GpuLimits,
        wait: std::time::Duration,
    ) -> Result<GpuRoute, AcquireError> {
        self.acquire_with_python(
            resource_uri,
            GpuAsk { gpus, python: None },
            owner_sub,
            lease_id,
            limits,
            wait,
        )
        .await
    }

    /// Waits for capacity for a specific Python runtime.
    pub async fn acquire_with_python(
        self: &Arc<Self>,
        resource_uri: &str,
        ask: GpuAsk,
        owner_sub: &str,
        lease_id: &str,
        limits: GpuLimits,
        wait: std::time::Duration,
    ) -> Result<GpuRoute, AcquireError> {
        let deadline = tokio::time::Instant::now() + wait;
        match self.try_acquire_with_python(resource_uri, ask, owner_sub, lease_id, limits) {
            Ok(route) => return Ok(route),
            Err(AcquireError::Full) => {}
            Err(other) => return Err(other),
        }
        let _queued = self.queue(resource_uri, limits)?;
        loop {
            // Arm the notification before checking capacity so a release
            // between the check and the await cannot be missed.
            let notified = self.changed.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            match self.try_acquire_with_python(resource_uri, ask, owner_sub, lease_id, limits) {
                Ok(route) => return Ok(route),
                Err(AcquireError::Full) => {}
                Err(other) => return Err(other),
            }
            let now = tokio::time::Instant::now();
            if now >= deadline {
                return Err(AcquireError::Full);
            }
            tokio::select! {
                () = &mut notified => {}
                () = tokio::time::sleep(deadline - now) => return Err(AcquireError::Full),
            }
        }
    }

    fn release(&self, resource_uri: &str, lease_id: &str) {
        let mut inner = self.lock();
        purge_expired(&mut inner, self.lease_ttl);
        let removed = inner
            .nodes_by_resource
            .get_mut(resource_uri)
            .and_then(|nodes| {
                nodes
                    .iter_mut()
                    .find_map(|node| node.leases.remove(lease_id))
            });
        if let Some(lease) = removed {
            decrement(&mut inner, &lease.owner_sub);
        }
        drop(inner);
        self.changed.notify_waiters();
        self.inventory_changed.notify_one();
    }

    fn detach(&self, resource_uri: &str, node_id: &str, generation: u64) {
        let mut inner = self.lock();
        purge_expired(&mut inner, self.lease_ttl);
        let mut released = Vec::new();
        if let Some(nodes) = inner.nodes_by_resource.get_mut(resource_uri)
            && let Some(index) = nodes
                .iter()
                .position(|node| node.node_id == node_id && node.generation == generation)
        {
            released = nodes.swap_remove(index).leases.into_values().collect();
            if nodes.is_empty() {
                inner.nodes_by_resource.remove(resource_uri);
            }
        }
        for lease in released {
            decrement(&mut inner, &lease.owner_sub);
        }
        drop(inner);
        self.changed.notify_waiters();
        self.inventory_changed.notify_one();
    }

    /// Resolves when a node or lease changed.
    pub async fn changed(&self) {
        self.changed.notified().await;
    }
}

/// Drops leases whose jobs never ended (for instance the node died mid-job and
/// reconnected). Their GPUs are handed back so one dead job cannot wedge a resource.
pub(super) fn purge_expired(inner: &mut Inner, ttl: std::time::Duration) {
    let Some(cutoff) = std::time::Instant::now().checked_sub(ttl) else {
        return;
    };
    let mut expired = Vec::new();
    for nodes in inner.nodes_by_resource.values_mut() {
        for node in nodes.iter_mut() {
            let stale: Vec<String> = node
                .leases
                .iter()
                .filter(|(_, lease)| lease.leased_at < cutoff)
                .map(|(id, _)| id.clone())
                .collect();
            for id in stale {
                if let Some(lease) = node.leases.remove(&id) {
                    expired.push(lease.owner_sub);
                }
            }
        }
    }
    for owner_sub in expired {
        tracing::warn!(%owner_sub, "gpu.lease_expired");
        decrement(inner, &owner_sub);
    }
}

fn decrement(inner: &mut Inner, owner_sub: &str) {
    if let Some(count) = inner.active_by_user.get_mut(owner_sub) {
        *count = count.saturating_sub(1);
        if *count == 0 {
            inner.active_by_user.remove(owner_sub);
        }
    }
}

fn free_indexes(node: &Node, want: u32) -> Option<Vec<u32>> {
    if want == 0 || want > node.gpus.len() as u32 {
        return None;
    }
    let used: Vec<u32> = node
        .leases
        .values()
        .flat_map(|lease| lease.gpus.iter().copied())
        .collect();
    let mut free: Vec<u32> = node
        .gpus
        .iter()
        .map(|gpu| gpu.index)
        .filter(|index| !used.contains(index))
        .collect();
    free.truncate(want as usize);
    (free.len() == want as usize).then_some(free)
}

#[cfg(test)]
mod tests {
    use super::*;
    use reverse_core::inventory::GpuSettings;

    fn test_registry() -> Arc<GpuRegistry> {
        GpuRegistry::new(std::time::Duration::from_secs(3600))
    }

    use hyper_util::rt::{TokioExecutor, TokioIo};

    fn sender() -> TunnelSender {
        // A send-request handle is only used by the HTTP path; tests never send.
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("runtime");
        let (_client, server) = tokio::io::duplex(64);
        let (sender, connection) = runtime
            .block_on(hyper::client::conn::http2::handshake::<
                _,
                TokioIo<tokio::io::DuplexStream>,
                ProxyBody,
            >(TokioExecutor::new(), TokioIo::new(server)))
            .expect("handshake");
        runtime.spawn(async move {
            let _ = connection.await;
        });
        sender
    }

    fn devices(indexes: &[u32]) -> Vec<GpuDevice> {
        indexes
            .iter()
            .map(|index| GpuDevice {
                index: *index,
                name: "GPU".to_owned(),
                vram_mb: 1024,
            })
            .collect()
    }

    fn node_info(
        resource_name: &str,
        indexes: &[u32],
        max_jobs: u32,
        versions: Vec<PythonVersion>,
    ) -> GpuInfo {
        GpuInfo {
            resource_name: resource_name.to_owned(),
            gpus: devices(indexes),
            max_jobs,
            python_versions: versions,
            hardware: None,
        }
    }

    fn rig_info(name: &str, gpus: u32) -> GpuInfo {
        GpuInfo {
            resource_name: name.to_owned(),
            gpus: (0..gpus)
                .map(|index| GpuDevice {
                    index,
                    name: "GPU".to_owned(),
                    vram_mb: 1024,
                })
                .collect(),
            max_jobs: 4,
            python_versions: vec![PythonVersion::Py314],
            hardware: None,
        }
    }

    fn set_prices(registry: &Arc<GpuRegistry>, prices: &[(&str, &str)]) {
        let settings: Vec<_> = prices
            .iter()
            .map(|(uri, price)| reverse_core::inventory::GpuSettings {
                resource_uri: (*uri).to_owned(),
                price_usd_per_gpu_hour: reverse_core::inventory::Price::parse(price)
                    .expect("price"),
                max_gpus: 8,
            })
            .collect();
        assert!(registry.set_settings(&settings));
    }

    #[test]
    fn auto_ranking_prefers_the_cheapest_online_resource() {
        let registry = test_registry();
        let _a = registry.attach(
            &rig_info("a", 1),
            "gpu://u-t/a".to_owned(),
            "n1".into(),
            "o".into(),
            sender(),
        );
        let _b = registry.attach(
            &rig_info("b", 1),
            "gpu://u-t/b".to_owned(),
            "n2".into(),
            "o".into(),
            sender(),
        );
        set_prices(&registry, &[("gpu://u-t/a", "1.5"), ("gpu://u-t/b", "0.5")]);
        let ranked = registry.rank_auto(
            &["gpu://u-t/a".to_owned(), "gpu://u-t/b".to_owned()],
            1,
            Some(PythonVersion::Py314),
        );
        assert_eq!(ranked, vec!["gpu://u-t/b", "gpu://u-t/a"]);
    }

    #[test]
    fn auto_ranking_skips_resources_without_capacity() {
        let registry = test_registry();
        let _a = registry.attach(
            &rig_info("a", 1),
            "gpu://u-t/a".to_owned(),
            "n1".into(),
            "o".into(),
            sender(),
        );
        let _b = registry.attach(
            &rig_info("b", 1),
            "gpu://u-t/b".to_owned(),
            "n2".into(),
            "o".into(),
            sender(),
        );
        let _lease = registry
            .try_acquire("gpu://u-t/a", 1, "alice", "lease-1", GpuLimits::default())
            .expect("lease");
        set_prices(&registry, &[("gpu://u-t/a", "0.1"), ("gpu://u-t/b", "9.9")]);
        let ranked = registry.rank_auto(
            &["gpu://u-t/a".to_owned(), "gpu://u-t/b".to_owned()],
            1,
            Some(PythonVersion::Py314),
        );
        assert_eq!(ranked, vec!["gpu://u-t/b"]);
    }

    #[test]
    fn auto_ranking_skips_a_resource_that_allows_fewer_devices() {
        let registry = test_registry();
        let _a = registry.attach(
            &rig_info("a", 4),
            "gpu://u-t/a".to_owned(),
            "n1".into(),
            "o".into(),
            sender(),
        );
        let _b = registry.attach(
            &rig_info("b", 4),
            "gpu://u-t/b".to_owned(),
            "n2".into(),
            "o".into(),
            sender(),
        );
        assert!(registry.set_settings(&[
            GpuSettings {
                resource_uri: "gpu://u-t/a".to_owned(),
                price_usd_per_gpu_hour:
                    reverse_core::inventory::Price::parse("0.1").expect("price"),
                max_gpus: 1,
            },
            GpuSettings {
                resource_uri: "gpu://u-t/b".to_owned(),
                price_usd_per_gpu_hour:
                    reverse_core::inventory::Price::parse("9.9").expect("price"),
                max_gpus: 4,
            },
        ]));
        let ranked = registry.rank_auto(
            &["gpu://u-t/a".to_owned(), "gpu://u-t/b".to_owned()],
            2,
            Some(PythonVersion::Py314),
        );
        assert_eq!(ranked, vec!["gpu://u-t/b"]);
    }

    #[test]
    fn auto_ranking_is_empty_when_nothing_is_available() {
        let registry = test_registry();
        let ranked = registry.rank_auto(&["gpu://u-t/offline".to_owned()], 1, None);
        assert!(ranked.is_empty());
    }

    #[test]
    fn a_lease_takes_exactly_the_requested_devices_and_is_released_on_drop() {
        let registry = test_registry();
        let _new_node = registry.attach(
            &node_info("rig", &[0, 1], 2, vec![PythonVersion::Py314]),
            "gpu://u-t/rig".to_owned(),
            "node-1".to_owned(),
            "owner".to_owned(),
            sender(),
        );
        let route = registry
            .try_acquire("gpu://u-t/rig", 1, "alice", "lease-1", GpuLimits::default())
            .expect("lease");
        assert_eq!(route.gpus, vec![0]);
        let snapshot = registry.snapshot();
        assert_eq!(snapshot[0].leases.len(), 1);
        drop(route);
        assert!(registry.snapshot()[0].leases.is_empty());
    }

    #[test]
    fn a_job_routes_only_to_nodes_offering_its_python_runtime() {
        let registry = test_registry();
        let _legacy = registry.attach(
            &node_info("rig", &[0], 1, vec![PythonVersion::Py312]),
            "gpu://u-t/rig".to_owned(),
            "node-1".to_owned(),
            "owner".to_owned(),
            sender(),
        );
        let _modern = registry.attach(
            &node_info("rig", &[1], 1, vec![PythonVersion::Py314]),
            "gpu://u-t/rig".to_owned(),
            "node-2".to_owned(),
            "owner".to_owned(),
            sender(),
        );
        let route = registry
            .try_acquire_with_python(
                "gpu://u-t/rig",
                GpuAsk {
                    gpus: 1,
                    python: Some(PythonVersion::Py314),
                },
                "alice",
                "lease-1",
                GpuLimits::default(),
            )
            .expect("modern node");
        assert_eq!(route.node_id, "node-2");
        assert_eq!(
            registry.available_python_versions("gpu://u-t/rig"),
            vec![PythonVersion::Py312, PythonVersion::Py314]
        );
        assert!(matches!(
            registry.try_acquire_with_python(
                "gpu://u-t/rig",
                GpuAsk {
                    gpus: 1,
                    python: Some(PythonVersion::Py313),
                },
                "bob",
                "lease-2",
                GpuLimits::default(),
            ),
            Err(AcquireError::PythonUnavailable)
        ));
    }

    #[test]
    fn capacity_and_per_user_limits_are_enforced() {
        let registry = test_registry();
        let _new_node = registry.attach(
            &node_info("rig", &[0], 1, vec![PythonVersion::Py314]),
            "gpu://u-t/rig".to_owned(),
            "node-1".to_owned(),
            "owner".to_owned(),
            sender(),
        );
        let _lease = registry
            .try_acquire(
                "gpu://u-t/rig",
                1,
                "alice",
                "lease-1",
                GpuLimits {
                    max_per_user: 2,
                    max_queue: 1,
                },
            )
            .expect("lease");
        assert!(matches!(
            registry.try_acquire("gpu://u-t/rig", 1, "bob", "lease-2", GpuLimits::default()),
            Err(AcquireError::Full)
        ));
        assert!(matches!(
            registry.try_acquire("missing", 1, "bob", "lease-2", GpuLimits::default()),
            Err(AcquireError::UnknownResource)
        ));
    }

    #[test]
    fn a_reconnect_keeps_running_leases_counted_against_capacity() {
        let registry = test_registry();
        let node = registry.attach(
            &node_info("rig", &[0, 1], 2, vec![PythonVersion::Py314]),
            "gpu://u-t/rig".to_owned(),
            "node-1".to_owned(),
            "owner".to_owned(),
            sender(),
        );
        let first = registry
            .try_acquire(
                "gpu://u-t/rig",
                1,
                "alice",
                "lease-1",
                GpuLimits {
                    max_per_user: 2,
                    max_queue: 1,
                },
            )
            .expect("first lease");
        assert_eq!(first.gpus, vec![0]);
        // The node reconnects while its old tunnel is still registered.
        let _new_node = registry.attach(
            &node_info("rig", &[0, 1], 2, vec![PythonVersion::Py314]),
            "gpu://u-t/rig".to_owned(),
            "node-1".to_owned(),
            "owner".to_owned(),
            sender(),
        );
        let second = registry
            .try_acquire(
                "gpu://u-t/rig",
                1,
                "bob",
                "lease-2",
                GpuLimits {
                    max_per_user: 2,
                    max_queue: 1,
                },
            )
            .expect("one GPU still free");
        assert_eq!(second.gpus, vec![1]);
        let limited = registry.try_acquire(
            "gpu://u-t/rig",
            1,
            "carol",
            "lease-3",
            GpuLimits {
                max_per_user: 9,
                max_queue: 1,
            },
        );
        assert!(matches!(limited, Err(AcquireError::Full)));
        // the old guard detaching must not release the inherited lease either
        drop(node);
        assert!(matches!(
            registry.try_acquire(
                "gpu://u-t/rig",
                1,
                "carol",
                "lease-4",
                GpuLimits {
                    max_per_user: 9,
                    max_queue: 1
                },
            ),
            Err(AcquireError::Full)
        ));
        // dropping the pre-reconnect lease releases it on the new node
        drop(first);
        let third = registry
            .try_acquire(
                "gpu://u-t/rig",
                1,
                "carol",
                "lease-3",
                GpuLimits {
                    max_per_user: 9,
                    max_queue: 1,
                },
            )
            .expect("released lease is reusable");
        assert_eq!(third.gpus, vec![0]);
    }

    #[test]
    fn a_forgotten_lease_expires_after_the_ttl() {
        let registry = GpuRegistry::new(std::time::Duration::from_millis(1));
        let _new_node = registry.attach(
            &node_info("rig", &[0], 1, vec![PythonVersion::Py314]),
            "gpu://u-t/rig".to_owned(),
            "node-1".to_owned(),
            "owner".to_owned(),
            sender(),
        );
        let lease = registry
            .try_acquire(
                "gpu://u-t/rig",
                1,
                "alice",
                "lease-1",
                GpuLimits {
                    max_per_user: 9,
                    max_queue: 1,
                },
            )
            .expect("first lease");
        // simulate a lease whose owner vanished without dropping the guard
        std::mem::forget(lease.guard);
        std::thread::sleep(std::time::Duration::from_millis(10));
        let again = registry.try_acquire(
            "gpu://u-t/rig",
            1,
            "bob",
            "lease-2",
            GpuLimits {
                max_per_user: 9,
                max_queue: 1,
            },
        );
        assert!(again.is_ok(), "expired lease must not hold the GPU");
    }

    #[test]
    fn a_consumer_cannot_hold_more_than_its_limit() {
        let registry = test_registry();
        let _new_node = registry.attach(
            &node_info("rig", &[0, 1, 2], 3, vec![PythonVersion::Py314]),
            "gpu://u-t/rig".to_owned(),
            "node-1".to_owned(),
            "owner".to_owned(),
            sender(),
        );
        let limits = GpuLimits {
            max_per_user: 1,
            max_queue: 4,
        };
        let _first = registry
            .try_acquire("gpu://u-t/rig", 1, "alice", "lease-1", limits)
            .expect("first");
        assert!(matches!(
            registry.try_acquire("gpu://u-t/rig", 1, "alice", "lease-2", limits),
            Err(AcquireError::PerUserLimit)
        ));
    }

    #[test]
    fn prices_are_applied_per_resource_and_validated() {
        let registry = test_registry();
        let price = reverse_core::inventory::Price::parse("1.5").expect("price");
        assert!(registry.set_settings(&[GpuSettings {
            resource_uri: "gpu://u-t/rig".to_owned(),
            price_usd_per_gpu_hour: price,
            max_gpus: 4,
        }]));
        assert_eq!(registry.price("gpu://u-t/rig").as_deref(), Some("1.5"));
        assert_eq!(registry.max_gpus("gpu://u-t/rig"), 4);
        assert!(!registry.set_settings(&[GpuSettings {
            resource_uri: "gpu://u-t/rig".to_owned(),
            price_usd_per_gpu_hour: reverse_core::inventory::Price::parse("1.5").expect("price"),
            max_gpus: 4,
        }]));
    }

    #[test]
    fn a_node_keeps_its_host_identity_scoped_to_its_owner() {
        let registry = test_registry();
        let mut info = rig_info("a", 1);
        info.hardware = Some(HardwareInfo {
            host_id: Some(
                reverse_core::host_identity::HostId::from_machine_id(
                    "0123456789abcdef0123456789abcdef",
                )
                .expect("host id"),
            ),
            hostname: None,
            kind: reverse_core::wire::HardwareKind::Other,
            product: None,
            vendor: None,
            gpus: Vec::new(),
            memory_mb: 0,
            cpu_arch: "x86_64".to_owned(),
            cpu_cores: 1,
        });
        let raw = info.hardware.as_ref().and_then(|hw| hw.host_id.clone());
        let _a = registry.attach(
            &info,
            "gpu://u-alice/a".to_owned(),
            "n1".into(),
            "alice".into(),
            sender(),
        );
        let stored = registry.lock().nodes_by_resource["gpu://u-alice/a"][0]
            .hardware
            .as_ref()
            .and_then(|hw| hw.host_id.clone());
        assert!(stored.is_some());
        assert_ne!(stored, raw);
    }
}
