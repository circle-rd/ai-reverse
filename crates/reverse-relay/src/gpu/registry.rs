//! Connected GPU nodes, their pools, leases and prices.

use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, Mutex, MutexGuard};

use hyper::client::conn::http2::SendRequest;
use reverse_core::body::ProxyBody;
use reverse_core::inventory::{GpuSettings, InventoryGpuLease, InventoryGpuNode};
use reverse_core::wire::GpuDevice;
use tokio::sync::Notify;

/// A handle to one GPU node's tunnel.
pub type TunnelSender = SendRequest<ProxyBody>;

/// Admission ceilings of the pool.
#[derive(Debug, Clone, Copy)]
pub struct GpuLimits {
    /// Concurrent leases one consumer may hold across pools.
    pub max_per_user: usize,
    /// Bounded wait queue per pool.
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

/// One job lease held on a node.
#[derive(Debug, Clone)]
pub struct LeaseInfo {
    /// Consumer the lease runs for.
    pub owner_sub: String,
    /// Devices held.
    pub gpus: Vec<u32>,
}

struct Node {
    generation: u64,
    replaced: Arc<Notify>,
    node_id: String,
    owner_sub: String,
    gpus: Vec<GpuDevice>,
    max_jobs: u32,
    sender: TunnelSender,
    leases: BTreeMap<String, LeaseInfo>,
    last_used: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct PoolSettings {
    price: String,
    max_gpus: u32,
}

#[derive(Default)]
struct Inner {
    next_generation: u64,
    next_use: u64,
    teams: HashMap<String, Vec<Node>>,
    settings: BTreeMap<String, PoolSettings>,
    active_by_user: HashMap<String, usize>,
    queued: HashMap<String, usize>,
}

/// Shared state of every GPU tunnel.
#[derive(Default)]
pub struct GpuRegistry {
    inner: Mutex<Inner>,
    changed: Notify,
    inventory_changed: Notify,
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
    /// Team of the pool.
    pub team_slug: String,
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
    /// No GPU node is connected to the pool.
    UnknownPool,
    /// The consumer already holds its allowed number of leases.
    PerUserLimit,
    /// The job asks for more devices than the owner allows.
    TooManyGpus,
    /// Every node is at capacity.
    Full,
    /// The bounded wait queue is full.
    QueueFull,
}

/// Releases a lease when the job ends or its task is dropped.
pub struct LeaseGuard {
    registry: Arc<GpuRegistry>,
    team_slug: String,
    node_id: String,
    lease_id: String,
    generation: u64,
}

impl Drop for LeaseGuard {
    fn drop(&mut self) {
        self.registry.release(
            &self.team_slug,
            &self.node_id,
            &self.lease_id,
            self.generation,
        );
    }
}

/// Keeps one node registered; dropping it detaches the node.
pub struct NodeGuard {
    registry: Arc<GpuRegistry>,
    team_slug: String,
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
            .detach(&self.team_slug, &self.node_id, self.generation);
    }
}

/// Counts the waiters queued for a pool, so the queue stays bounded.
pub struct QueueSlot {
    registry: Arc<GpuRegistry>,
    team_slug: String,
}

impl Drop for QueueSlot {
    fn drop(&mut self) {
        let mut inner = self.registry.lock();
        if let Some(count) = inner.queued.get_mut(&self.team_slug) {
            *count = count.saturating_sub(1);
            if *count == 0 {
                inner.queued.remove(&self.team_slug);
            }
        }
    }
}

impl GpuRegistry {
    /// An empty registry.
    #[must_use]
    pub fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    fn lock(&self) -> MutexGuard<'_, Inner> {
        self.inner.lock().expect("gpu registry lock poisoned")
    }

    /// Registers a node; a reconnect replaces the previous tunnel of the same node.
    pub fn attach(
        self: &Arc<Self>,
        team_slug: String,
        node_id: String,
        owner_sub: String,
        gpus: Vec<GpuDevice>,
        max_jobs: u32,
        sender: TunnelSender,
    ) -> NodeGuard {
        let replaced = Arc::new(Notify::new());
        let mut inner = self.lock();
        inner.next_generation += 1;
        let generation = inner.next_generation;
        let nodes = inner.teams.entry(team_slug.clone()).or_default();
        let previous = nodes
            .iter()
            .position(|node| node.node_id == node_id)
            .map(|index| nodes.swap_remove(index));
        nodes.push(Node {
            generation,
            replaced: replaced.clone(),
            node_id: node_id.clone(),
            owner_sub,
            gpus,
            max_jobs,
            sender,
            leases: BTreeMap::new(),
            last_used: 0,
        });
        drop(inner);
        if let Some(old) = previous {
            tracing::info!(team = %team_slug, node_id = %node_id, "gpu.node_replaced");
            old.replaced.notify_one();
            if let Ok(mut inner) = self.inner.lock() {
                for lease in old.leases.values() {
                    decrement(&mut inner, &lease.owner_sub);
                }
            }
        }
        self.changed.notify_waiters();
        self.inventory_changed.notify_one();
        NodeGuard {
            registry: self.clone(),
            team_slug,
            node_id,
            generation,
            replaced,
        }
    }

    /// Whether the pool has at least one connected node.
    #[must_use]
    pub fn known(&self, team_slug: &str) -> bool {
        self.lock()
            .teams
            .get(team_slug)
            .is_some_and(|nodes| !nodes.is_empty())
    }

    /// Finds a running lease by its id, for an authenticated cancel.
    #[must_use]
    pub fn lease(&self, lease_id: &str) -> Option<FoundLease> {
        let inner = self.lock();
        inner.teams.iter().find_map(|(team_slug, nodes)| {
            nodes.iter().find_map(|node| {
                node.leases.get(lease_id).map(|lease| FoundLease {
                    team_slug: team_slug.clone(),
                    node_id: node.node_id.clone(),
                    owner_sub: lease.owner_sub.clone(),
                    sender: node.sender.clone(),
                })
            })
        })
    }

    /// Tunnels held by one account across every GPU pool.
    #[must_use]
    pub fn tunnel_count(&self, owner_sub: &str) -> usize {
        self.lock()
            .teams
            .values()
            .flat_map(|nodes| nodes.iter())
            .filter(|node| node.owner_sub == owner_sub)
            .count()
    }

    /// The current price of the pool, when the owner set one.
    #[must_use]
    pub fn price(&self, team_slug: &str) -> Option<String> {
        self.lock()
            .settings
            .get(team_slug)
            .map(|entry| entry.price.clone())
    }

    /// The devices one job may request from the pool (8 until the owner decides).
    #[must_use]
    pub fn max_gpus(&self, team_slug: &str) -> u32 {
        self.lock()
            .settings
            .get(team_slug)
            .map_or(8, |entry| entry.max_gpus)
    }

    /// Takes a bounded place in the wait queue, or refuses when it is full.
    pub fn queue(
        self: &Arc<Self>,
        team_slug: &str,
        limits: GpuLimits,
    ) -> Result<QueueSlot, AcquireError> {
        let mut inner = self.lock();
        let queued = inner.queued.get(team_slug).copied().unwrap_or(0);
        if queued >= limits.max_queue {
            return Err(AcquireError::QueueFull);
        }
        inner.queued.insert(team_slug.to_owned(), queued + 1);
        Ok(QueueSlot {
            registry: self.clone(),
            team_slug: team_slug.to_owned(),
        })
    }

    /// Grants a lease when a node has free capacity for the requested devices.
    pub fn try_acquire(
        self: &Arc<Self>,
        team_slug: &str,
        gpus: u32,
        owner_sub: &str,
        lease_id: &str,
        limits: GpuLimits,
    ) -> Result<GpuRoute, AcquireError> {
        let mut inner = self.lock();
        if inner.active_by_user.get(owner_sub).copied().unwrap_or(0) >= limits.max_per_user {
            return Err(AcquireError::PerUserLimit);
        }
        match inner.teams.get(team_slug) {
            Some(nodes) if !nodes.is_empty() => {}
            _ => return Err(AcquireError::UnknownPool),
        }
        inner.next_use += 1;
        let stamp = inner.next_use;
        let picked = {
            let nodes = inner
                .teams
                .get(team_slug)
                .ok_or(AcquireError::UnknownPool)?;
            let mut best: Option<(usize, usize, u64, Vec<u32>)> = None;
            for (index, node) in nodes.iter().enumerate() {
                if node.leases.len() >= node.max_jobs as usize {
                    continue;
                }
                let Some(free) = free_indexes(node, gpus) else {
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
        let (index, indexes, generation, node_id, node_owner_sub, sender) = picked;
        {
            let node = inner
                .teams
                .get_mut(team_slug)
                .and_then(|nodes| nodes.get_mut(index))
                .ok_or(AcquireError::Full)?;
            node.leases.insert(
                lease_id.to_owned(),
                LeaseInfo {
                    owner_sub: owner_sub.to_owned(),
                    gpus: indexes.clone(),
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
                team_slug: team_slug.to_owned(),
                node_id,
                lease_id: lease_id.to_owned(),
                generation,
            },
        })
    }

    /// Waits for capacity until the deadline, using the registry's change signal.
    pub async fn acquire(
        self: &Arc<Self>,
        team_slug: &str,
        gpus: u32,
        owner_sub: &str,
        lease_id: &str,
        limits: GpuLimits,
        wait: std::time::Duration,
    ) -> Result<GpuRoute, AcquireError> {
        let deadline = tokio::time::Instant::now() + wait;
        match self.try_acquire(team_slug, gpus, owner_sub, lease_id, limits) {
            Ok(route) => return Ok(route),
            Err(AcquireError::Full) => {}
            Err(other) => return Err(other),
        }
        let _queued = self.queue(team_slug, limits)?;
        loop {
            match self.try_acquire(team_slug, gpus, owner_sub, lease_id, limits) {
                Ok(route) => return Ok(route),
                Err(AcquireError::Full) => {}
                Err(other) => return Err(other),
            }
            let now = tokio::time::Instant::now();
            if now >= deadline {
                return Err(AcquireError::Full);
            }
            tokio::select! {
                () = self.changed.notified() => {}
                () = tokio::time::sleep(deadline - now) => return Err(AcquireError::Full),
            }
        }
    }

    fn release(&self, team_slug: &str, node_id: &str, lease_id: &str, generation: u64) {
        let mut inner = self.lock();
        let removed = inner
            .teams
            .get_mut(team_slug)
            .and_then(|nodes| {
                nodes
                    .iter_mut()
                    .find(|node| node.node_id == node_id && node.generation == generation)
            })
            .and_then(|node| node.leases.remove(lease_id));
        if let Some(lease) = removed {
            decrement(&mut inner, &lease.owner_sub);
        }
        drop(inner);
        self.changed.notify_waiters();
        self.inventory_changed.notify_one();
    }

    fn detach(&self, team_slug: &str, node_id: &str, generation: u64) {
        let mut inner = self.lock();
        let mut released = Vec::new();
        if let Some(nodes) = inner.teams.get_mut(team_slug)
            && let Some(index) = nodes
                .iter()
                .position(|node| node.node_id == node_id && node.generation == generation)
        {
            released = nodes.swap_remove(index).leases.into_values().collect();
            if nodes.is_empty() {
                inner.teams.remove(team_slug);
            }
        }
        for lease in released {
            decrement(&mut inner, &lease.owner_sub);
        }
        drop(inner);
        self.changed.notify_waiters();
        self.inventory_changed.notify_one();
    }

    /// Applies the owner's price for every team; returns whether anything changed.
    pub fn set_settings(&self, settings: &[GpuSettings]) -> bool {
        let values: BTreeMap<String, PoolSettings> = settings
            .iter()
            .filter(|entry| reverse_core::wire::valid_pool_slug(&entry.team_slug))
            .map(|entry| {
                (
                    entry.team_slug.clone(),
                    PoolSettings {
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
        let inner = self.lock();
        let mut nodes: Vec<InventoryGpuNode> = inner
            .teams
            .iter()
            .flat_map(|(team_slug, nodes)| {
                nodes.iter().map(move |node| InventoryGpuNode {
                    node_id: node.node_id.clone(),
                    owner_sub: node.owner_sub.clone(),
                    team_slug: team_slug.clone(),
                    gpus: node.gpus.clone(),
                    max_jobs: node.max_jobs,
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
        nodes.sort_by(|a, b| (&a.team_slug, &a.node_id).cmp(&(&b.team_slug, &b.node_id)));
        nodes
    }

    /// Resolves when a node or lease changed.
    pub async fn changed(&self) {
        self.changed.notified().await;
    }

    /// Resolves when the inventory may have changed.
    pub async fn inventory_changed(&self) {
        self.inventory_changed.notified().await;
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

    #[test]
    fn a_lease_takes_exactly_the_requested_devices_and_is_released_on_drop() {
        let registry = GpuRegistry::new();
        let _node = registry.attach(
            "team-a".to_owned(),
            "node-1".to_owned(),
            "owner".to_owned(),
            devices(&[0, 1]),
            2,
            sender(),
        );
        let route = registry
            .try_acquire("team-a", 1, "alice", "lease-1", GpuLimits::default())
            .expect("lease");
        assert_eq!(route.gpus, vec![0]);
        let snapshot = registry.snapshot();
        assert_eq!(snapshot[0].leases.len(), 1);
        drop(route);
        assert!(registry.snapshot()[0].leases.is_empty());
    }

    #[test]
    fn capacity_and_per_user_limits_are_enforced() {
        let registry = GpuRegistry::new();
        let _node = registry.attach(
            "team-a".to_owned(),
            "node-1".to_owned(),
            "owner".to_owned(),
            devices(&[0]),
            1,
            sender(),
        );
        let _lease = registry
            .try_acquire(
                "team-a",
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
            registry.try_acquire("team-a", 1, "bob", "lease-2", GpuLimits::default()),
            Err(AcquireError::Full)
        ));
        assert!(matches!(
            registry.try_acquire("missing", 1, "bob", "lease-2", GpuLimits::default()),
            Err(AcquireError::UnknownPool)
        ));
    }

    #[test]
    fn a_consumer_cannot_hold_more_than_its_limit() {
        let registry = GpuRegistry::new();
        let _node = registry.attach(
            "team-a".to_owned(),
            "node-1".to_owned(),
            "owner".to_owned(),
            devices(&[0, 1, 2]),
            3,
            sender(),
        );
        let limits = GpuLimits {
            max_per_user: 1,
            max_queue: 4,
        };
        let _first = registry
            .try_acquire("team-a", 1, "alice", "lease-1", limits)
            .expect("first");
        assert!(matches!(
            registry.try_acquire("team-a", 1, "alice", "lease-2", limits),
            Err(AcquireError::PerUserLimit)
        ));
    }

    #[test]
    fn prices_are_applied_per_team_and_validated() {
        let registry = GpuRegistry::new();
        let price = reverse_core::inventory::Price::parse("1.5").expect("price");
        assert!(registry.set_settings(&[GpuSettings {
            team_slug: "team-a".to_owned(),
            price_usd_per_gpu_hour: price,
            max_gpus: 4,
        }]));
        assert_eq!(registry.price("team-a").as_deref(), Some("1.5"));
        assert_eq!(registry.max_gpus("team-a"), 4);
        assert!(!registry.set_settings(&[GpuSettings {
            team_slug: "team-a".to_owned(),
            price_usd_per_gpu_hour: reverse_core::inventory::Price::parse("1.5").expect("price"),
            max_gpus: 4,
        }]));
    }
}
