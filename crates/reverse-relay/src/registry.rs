//! Which nodes are connected, which models each serves, and which tunnel a request takes.

use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant};

use hyper::client::conn::http2::SendRequest;
use reverse_core::body::ProxyBody;
use reverse_core::ids::{ClientId, ModelName};
use reverse_core::inventory::{InventoryModel, InventoryNode, ModelSettings};
use reverse_core::status::AgentStatus;
use reverse_core::wire::{HardwareInfo, ModelMetadata};
use tokio::sync::Notify;

/// A handle to send requests through one agent's tunnel.
pub type TunnelSender = SendRequest<ProxyBody>;

/// What the relay publishes for one `(client, model)` pair: the model's metadata, the
/// hardware of the connected nodes that serve it and what its owner decided for it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Advertised {
    pub metadata: ModelMetadata,
    pub hardware: Vec<HardwareInfo>,
    /// The owner's price and slot limit; `None` until the owner decided anything.
    pub settings: Option<ModelSettings>,
}

/// Last-seen time and advertised data of one `(client, model)` pair.
struct Sighting {
    last: Instant,
    advertised: Advertised,
}

/// Distinct hardware of the connected nodes that serve a model, ordered by node id.
///
/// Built from every node so the result does not depend on which node polled last.
fn published_hardware<'a>(
    nodes: impl Iterator<Item = (&'a str, Option<&'a HardwareInfo>, bool)>,
) -> Vec<HardwareInfo> {
    let mut found: Vec<(&str, &HardwareInfo)> = nodes
        .filter_map(|(node, hardware, serves)| {
            serves.then_some(hardware).flatten().map(|hw| (node, hw))
        })
        .collect();
    found.sort_by(|a, b| a.0.cmp(b.0));
    let mut published: Vec<HardwareInfo> = Vec::new();
    for (_, hardware) in found {
        let public = hardware.without_private_identity();
        if !published.iter().any(|known| known == &public) {
            published.push(public);
        }
    }
    published
}

/// Last-seen times of `(client, model)` pairs.
///
/// A pair stays wanted for a grace period after its last sighting, which covers both an agent
/// reconnecting and an engine restarting between two lanes with one mechanism.
#[derive(Default)]
struct ModelBook {
    seen: BTreeMap<(ClientId, ModelName), Sighting>,
}

impl ModelBook {
    fn observe(
        &mut self,
        client: &ClientId,
        models: &[(ModelName, Advertised)],
        now: Instant,
    ) -> bool {
        let mut changed = false;
        for (model, advertised) in models {
            match self.seen.get_mut(&(client.clone(), model.clone())) {
                Some(sighting) => {
                    sighting.last = now;
                    if sighting.advertised != *advertised {
                        sighting.advertised.clone_from(advertised);
                        changed = true;
                    }
                }
                None => {
                    self.seen.insert(
                        (client.clone(), model.clone()),
                        Sighting {
                            last: now,
                            advertised: advertised.clone(),
                        },
                    );
                    changed = true;
                }
            }
        }
        changed
    }

    fn wanted(
        &mut self,
        grace: Duration,
        now: Instant,
    ) -> BTreeMap<(ClientId, ModelName), Advertised> {
        self.seen
            .retain(|_, sighting| now.saturating_duration_since(sighting.last) <= grace);
        self.seen
            .iter()
            .map(|(pair, sighting)| (pair.clone(), sighting.advertised.clone()))
            .collect()
    }
}

/// Counts a request as in flight until dropped.
pub struct InflightGuard(Arc<AtomicUsize>);

impl InflightGuard {
    pub(crate) fn begin(counter: &Arc<AtomicUsize>) -> Self {
        counter.fetch_add(1, Ordering::Relaxed);
        Self(counter.clone())
    }
}

impl Drop for InflightGuard {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::Relaxed);
    }
}

/// Everything needed to send one request through a client's tunnel.
pub struct Route {
    /// The tunnel.
    pub sender: TunnelSender,
    /// Public id of the node behind it.
    pub node_id: String,
    /// Keeps the node marked busy while alive.
    pub inflight: InflightGuard,
}

/// A connected node as the status listing sees it.
pub struct Live {
    /// Public id of the node.
    pub node_id: String,
    /// Requests being served right now.
    pub inflight: usize,
}

struct Tunnel {
    generation: u64,
    sender: TunnelSender,
    replaced: Arc<Notify>,
    node_id: String,
    owner_sub: String,
    agent_id: String,
    inflight: Arc<AtomicUsize>,
    models: BTreeMap<ModelName, ModelMetadata>,
    hardware: Option<HardwareInfo>,
    status: Option<AgentStatus>,
    last_used: u64,
}

#[derive(Default)]
struct Inner {
    next_generation: u64,
    next_use: u64,
    tunnels: HashMap<ClientId, Vec<Tunnel>>,
    book: ModelBook,
    /// Owner decisions by published name (`{account}/{model}`), as the receiver last answered.
    settings: BTreeMap<String, ModelSettings>,
}

/// Shared state of every tunnel, the API handlers and the reconciler.
#[derive(Default)]
pub struct Registry {
    inner: Mutex<Inner>,
    changed: Notify,
    inventory_changed: Notify,
}

/// Who a tunnel belongs to, as the verified token and the agent say.
#[derive(Debug, Clone)]
pub struct NodeIdentity {
    /// Internal id, unique per account and agent instance.
    pub node_id: String,
    /// Subject of the token: the owner.
    pub owner_sub: String,
    /// Agent instance id, the public id of the node.
    pub agent_id: String,
}

/// Keeps a tunnel registered; dropping it unregisters the tunnel unless it was replaced.
pub struct Lease {
    registry: Arc<Registry>,
    client: ClientId,
    node_id: String,
    generation: u64,
    replaced: Arc<Notify>,
}

impl Lease {
    /// Resolves when a newer tunnel for the same node took over, or the node was evicted.
    pub async fn replaced(&self) {
        self.replaced.notified().await;
    }
}

impl Drop for Lease {
    fn drop(&mut self) {
        {
            let mut inner = self.registry.lock();
            if let Some(tunnels) = inner.tunnels.get_mut(&self.client) {
                tunnels.retain(|t| !(t.node_id == self.node_id && t.generation == self.generation));
                if tunnels.is_empty() {
                    inner.tunnels.remove(&self.client);
                }
            }
        }
        self.registry.inventory_changed.notify_one();
    }
}

/// What the choice of a tunnel looks at: serves the model, requests in flight, last use.
type Candidate = (bool, usize, u64);

/// The index of the tunnel to use: among those serving the model (all of them when none is
/// known to), the least busy, then the one idle the longest.
fn pick(candidates: &[Candidate]) -> Option<usize> {
    let any_serves = candidates.iter().any(|(serves, ..)| *serves);
    candidates
        .iter()
        .enumerate()
        .filter(|(_, (serves, ..))| *serves || !any_serves)
        .min_by_key(|(_, (_, inflight, last_used))| (*inflight, *last_used))
        .map(|(index, _)| index)
}

impl Registry {
    /// An empty registry.
    #[must_use]
    pub fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    fn lock(&self) -> MutexGuard<'_, Inner> {
        self.inner.lock().expect("registry lock poisoned")
    }

    /// Registers a tunnel; for one node the newest connection wins, so a half-open old one
    /// never blocks a reconnect, while the other nodes of the client stay connected.
    pub fn attach(
        self: &Arc<Self>,
        client: ClientId,
        node: NodeIdentity,
        sender: TunnelSender,
    ) -> Lease {
        let node_id = node.node_id;
        let replaced = Arc::new(Notify::new());
        let mut inner = self.lock();
        inner.next_generation += 1;
        let generation = inner.next_generation;
        let tunnels = inner.tunnels.entry(client.clone()).or_default();
        let previous = tunnels
            .iter()
            .position(|t| t.node_id == node_id)
            .map(|index| tunnels.swap_remove(index));
        tunnels.push(Tunnel {
            generation,
            sender,
            replaced: replaced.clone(),
            node_id: node_id.clone(),
            owner_sub: node.owner_sub,
            agent_id: node.agent_id,
            inflight: Arc::new(AtomicUsize::new(0)),
            models: BTreeMap::new(),
            hardware: None,
            status: None,
            last_used: 0,
        });
        drop(inner);
        if let Some(old) = previous {
            tracing::info!(client_id = %client, node_id = %node_id, "tunnel.replaced");
            old.replaced.notify_one();
        }
        self.inventory_changed.notify_one();
        Lease {
            registry: self.clone(),
            client,
            node_id,
            generation,
            replaced,
        }
    }

    /// Closes the tunnel of a node, as when its credential is revoked.
    pub fn evict(&self, client: &ClientId, node_id: &str) {
        if let Some(tunnel) = self
            .lock()
            .tunnels
            .get(client)
            .and_then(|all| all.iter().find(|t| t.node_id == node_id))
        {
            tunnel.replaced.notify_one();
        }
    }

    /// Whether any node of the client is connected.
    #[must_use]
    pub fn connected(&self, client: &ClientId) -> bool {
        self.lock().tunnels.contains_key(client)
    }

    /// How many tunnels the client currently holds open.
    #[must_use]
    pub fn tunnel_count(&self, client: &ClientId) -> usize {
        self.lock()
            .tunnels
            .get(client)
            .map_or(0, |tunnels| tunnels.len())
    }

    /// The route to one of the client's nodes, counting the request as in flight.
    ///
    /// A node serving `model` is preferred; before any node reported its models, or when none
    /// serves the model, every node is a candidate.
    #[must_use]
    pub fn route(&self, client: &ClientId, model: Option<&str>) -> Option<Route> {
        let mut inner = self.lock();
        inner.next_use += 1;
        let stamp = inner.next_use;
        let tunnels = inner.tunnels.get_mut(client)?;
        let candidates: Vec<Candidate> = tunnels
            .iter()
            .map(|t| {
                let serves = model.is_some_and(|m| t.models.keys().any(|x| x.as_str() == m));
                (serves, t.inflight.load(Ordering::Relaxed), t.last_used)
            })
            .collect();
        let tunnel = tunnels.get_mut(pick(&candidates)?)?;
        tunnel.last_used = stamp;
        Some(Route {
            sender: tunnel.sender.clone(),
            node_id: tunnel.node_id.clone(),
            inflight: InflightGuard::begin(&tunnel.inflight),
        })
    }

    /// The state of one connected node.
    #[must_use]
    pub fn live(&self, client: &ClientId, node_id: &str) -> Option<Live> {
        self.lock()
            .tunnels
            .get(client)?
            .iter()
            .find(|t| t.node_id == node_id)
            .map(|tunnel| Live {
                node_id: tunnel.node_id.clone(),
                inflight: tunnel.inflight.load(Ordering::Relaxed),
            })
    }

    /// Every connected `(client, node id)`.
    #[must_use]
    pub fn live_nodes(&self) -> Vec<(ClientId, String)> {
        self.lock()
            .tunnels
            .iter()
            .flat_map(|(client, all)| all.iter().map(|t| (client.clone(), t.node_id.clone())))
            .collect()
    }

    /// The models a connected node reported in its last poll, with their metadata.
    #[must_use]
    pub fn node_models(&self, client: &ClientId, node_id: &str) -> Vec<(ModelName, ModelMetadata)> {
        self.lock()
            .tunnels
            .get(client)
            .and_then(|all| all.iter().find(|t| t.node_id == node_id))
            .map(|t| {
                t.models
                    .iter()
                    .map(|(model, metadata)| (model.clone(), metadata.clone()))
                    .collect()
            })
            .unwrap_or_default()
    }

    /// Records the hardware a connected node reported about its host.
    pub fn record_hardware(&self, client: &ClientId, node_id: &str, mut hardware: HardwareInfo) {
        let mut inner = self.lock();
        let mut changed = false;
        if let Some(tunnel) = inner
            .tunnels
            .get_mut(client)
            .and_then(|all| all.iter_mut().find(|t| t.node_id == node_id))
        {
            hardware.host_id = hardware
                .host_id
                .as_ref()
                .map(|id| id.for_owner(&tunnel.owner_sub));
            changed = tunnel.hardware.as_ref() != Some(&hardware);
            tunnel.hardware = Some(hardware);
        }
        drop(inner);
        if changed {
            self.inventory_changed.notify_one();
        }
    }

    /// Records the live status a connected node reported; `None` when it cannot report one.
    pub fn record_status(&self, client: &ClientId, node_id: &str, status: Option<AgentStatus>) {
        let mut inner = self.lock();
        let mut changed = false;
        if let Some(tunnel) = inner
            .tunnels
            .get_mut(client)
            .and_then(|all| all.iter_mut().find(|t| t.node_id == node_id))
        {
            changed = tunnel.status != status;
            tunnel.status = status;
        }
        drop(inner);
        if changed {
            self.inventory_changed.notify_one();
        }
    }

    /// Replaces the owners' decisions with the receiver's latest answer.
    ///
    /// Returns whether anything changed; a change wakes the reconciler, which replaces the
    /// affected deployments.
    pub fn set_settings(&self, settings: BTreeMap<String, ModelSettings>) -> bool {
        let mut inner = self.lock();
        if inner.settings == settings {
            return false;
        }
        inner.settings = settings;
        drop(inner);
        self.changed.notify_one();
        true
    }

    /// Every connected node as the inventory describes it, ordered by account then node.
    #[must_use]
    pub fn inventory_nodes(&self) -> Vec<InventoryNode> {
        let inner = self.lock();
        let mut nodes: Vec<InventoryNode> = inner
            .tunnels
            .iter()
            .flat_map(|(client, all)| {
                all.iter().map(move |t| InventoryNode {
                    node_id: t.agent_id.clone(),
                    owner_sub: t.owner_sub.clone(),
                    owner_name: client.to_string(),
                    hardware: t.hardware.clone(),
                    status: t.status.clone(),
                    models: t
                        .models
                        .iter()
                        .map(|(model, metadata)| InventoryModel {
                            name: format!("{client}/{model}"),
                            tags: metadata.tags.clone(),
                            author_safety_claim: metadata.author_safety_claim,
                            context_length: metadata.context_length,
                        })
                        .collect(),
                })
            })
            .collect();
        nodes.sort_by(|a, b| (&a.owner_name, &a.node_id).cmp(&(&b.owner_name, &b.node_id)));
        nodes
    }

    /// Refreshes the sightings of a connected node's models without changing them.
    ///
    /// The event stream only sends models on change, so the status heartbeat keeps them from
    /// expiring in the model book while the node stays connected.
    pub fn refresh_models(&self, client: &ClientId, node_id: &str) {
        let models: Vec<(ModelName, ModelMetadata)> = {
            let inner = self.lock();
            inner
                .tunnels
                .get(client)
                .and_then(|all| all.iter().find(|t| t.node_id == node_id))
                .map(|tunnel| {
                    tunnel
                        .models
                        .iter()
                        .map(|(model, metadata)| (model.clone(), metadata.clone()))
                        .collect()
                })
                .unwrap_or_default()
        };
        if !models.is_empty() {
            self.observe(client, node_id, &models);
        }
    }

    /// Records the models a connected node serves right now.
    pub fn observe(&self, client: &ClientId, node_id: &str, models: &[(ModelName, ModelMetadata)]) {
        let mut inner = self.lock();
        let Some(tunnels) = inner.tunnels.get_mut(client) else {
            return;
        };
        let Some(tunnel) = tunnels.iter_mut().find(|t| t.node_id == node_id) else {
            return;
        };
        let announced: BTreeMap<ModelName, ModelMetadata> = models.iter().cloned().collect();
        let inventory_changed = tunnel.models != announced;
        tunnel.models = announced;
        let advertised: Vec<(ModelName, Advertised)> = models
            .iter()
            .map(|(model, metadata)| {
                let hardware = published_hardware(tunnels.iter().map(|t| {
                    (
                        t.node_id.as_str(),
                        t.hardware.as_ref(),
                        t.models.contains_key(model),
                    )
                }));
                (
                    model.clone(),
                    Advertised {
                        metadata: metadata.clone(),
                        hardware,
                        settings: None,
                    },
                )
            })
            .collect();
        let changed = inner.book.observe(client, &advertised, Instant::now());
        drop(inner);
        if changed {
            self.changed.notify_one();
        }
        if inventory_changed {
            self.inventory_changed.notify_one();
        }
    }

    /// The pairs that must be registered in LiteLLM now, with their advertised data and the
    /// owner's settings for each.
    #[must_use]
    pub fn wanted(&self, grace: Duration) -> BTreeMap<(ClientId, ModelName), Advertised> {
        let mut inner = self.lock();
        let mut wanted = inner.book.wanted(grace, Instant::now());
        for ((client, model), advertised) in &mut wanted {
            advertised.settings = inner.settings.get(&format!("{client}/{model}")).cloned();
        }
        wanted
    }

    /// Resolves when a new model appeared.
    pub async fn changed(&self) {
        self.changed.notified().await;
    }

    /// Resolves when the published inventory may have changed.
    pub async fn inventory_changed(&self) {
        self.inventory_changed.notified().await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use reverse_core::wire::{HardwareKind, ModelTag};

    fn pair(client: &str, model: &str) -> (ClientId, ModelName) {
        (
            ClientId::parse(client).unwrap(),
            ModelName::parse(model).unwrap(),
        )
    }

    fn advertised(tags: &[ModelTag]) -> Advertised {
        Advertised {
            metadata: ModelMetadata {
                tags: tags.to_vec(),
                ..ModelMetadata::default()
            },
            hardware: Vec::new(),
            settings: None,
        }
    }

    #[test]
    fn the_tunnel_serving_the_model_wins_then_the_least_busy_then_the_longest_idle() {
        // (serves, inflight, last_used)
        assert_eq!(pick(&[]), None);
        assert_eq!(pick(&[(false, 0, 1), (true, 5, 2)]), Some(1));
        assert_eq!(pick(&[(true, 3, 1), (true, 1, 2), (true, 2, 0)]), Some(1));
        assert_eq!(pick(&[(true, 1, 9), (true, 1, 4)]), Some(1));
    }

    #[test]
    fn every_tunnel_is_a_candidate_when_none_is_known_to_serve_the_model() {
        assert_eq!(pick(&[(false, 2, 1), (false, 0, 2)]), Some(1));
    }

    #[test]
    fn a_model_stays_wanted_through_the_grace_period_then_expires() {
        let mut book = ModelBook::default();
        let t0 = Instant::now();
        let (client, model) = pair("tester", "m1");
        let models = vec![(model.clone(), advertised(&[ModelTag::Text]))];
        assert!(book.observe(&client, &models, t0));
        let grace = Duration::from_secs(30);
        assert!(
            book.wanted(grace, t0 + Duration::from_secs(30))
                .contains_key(&(client.clone(), model.clone()))
        );
        assert!(book.wanted(grace, t0 + Duration::from_secs(31)).is_empty());
    }

    #[test]
    fn a_fresh_sighting_extends_the_grace_and_does_not_count_as_new() {
        let mut book = ModelBook::default();
        let t0 = Instant::now();
        let (client, model) = pair("tester", "m1");
        let models = vec![(model.clone(), advertised(&[ModelTag::Text]))];
        assert!(book.observe(&client, &models, t0));
        assert!(!book.observe(&client, &models, t0 + Duration::from_secs(20)));
        assert_eq!(
            book.wanted(Duration::from_secs(30), t0 + Duration::from_secs(45))
                .len(),
            1
        );
    }

    #[test]
    fn an_expired_model_that_returns_counts_as_new() {
        let mut book = ModelBook::default();
        let t0 = Instant::now();
        let (client, model) = pair("tester", "m1");
        let models = vec![(model.clone(), advertised(&[ModelTag::Text]))];
        book.observe(&client, &models, t0);
        assert!(
            book.wanted(Duration::from_secs(1), t0 + Duration::from_secs(5))
                .is_empty()
        );
        assert!(book.observe(&client, &models, t0 + Duration::from_secs(6)));
    }

    #[test]
    fn metadata_changes_trigger_a_new_reconciliation_snapshot() {
        let mut book = ModelBook::default();
        let t0 = Instant::now();
        let (client, model) = pair("tester", "m1");
        let first = vec![(model.clone(), advertised(&[ModelTag::Text]))];
        assert!(book.observe(&client, &first, t0));

        let enriched = vec![(
            model.clone(),
            Advertised {
                metadata: ModelMetadata {
                    hub_owner: Some("publisher".to_owned()),
                    hub_avatar_url: Some("https://huggingface.co/avatar.png".to_owned()),
                    ..advertised(&[ModelTag::Text]).metadata
                },
                hardware: Vec::new(),
                settings: None,
            },
        )];
        assert!(book.observe(&client, &enriched, t0 + Duration::from_secs(1)));
        assert!(!book.observe(&client, &enriched, t0 + Duration::from_secs(2)));
        assert_eq!(
            book.wanted(Duration::from_secs(30), t0 + Duration::from_secs(2))
                .get(&(client, model)),
            Some(&enriched[0].1)
        );
    }

    #[test]
    fn the_latest_tags_replace_earlier_ones() {
        let mut book = ModelBook::default();
        let t0 = Instant::now();
        let (client, model) = pair("tester", "m1");
        let first = vec![(model.clone(), advertised(&[ModelTag::Text]))];
        let second = vec![(
            model.clone(),
            advertised(&[ModelTag::Text, ModelTag::Tools]),
        )];
        book.observe(&client, &first, t0);
        book.observe(&client, &second, t0);
        let wanted = book.wanted(Duration::from_secs(30), t0);
        assert_eq!(
            wanted.get(&(client, model)),
            Some(&advertised(&[ModelTag::Text, ModelTag::Tools]))
        );
    }

    #[test]
    fn published_hardware_lists_each_distinct_machine_serving_the_model_once() {
        let dgx = HardwareInfo {
            host_id: None,
            hostname: None,
            kind: HardwareKind::DgxSpark,
            product: Some("NVIDIA DGX Spark".to_owned()),
            vendor: None,
            gpus: vec!["NVIDIA GB10".to_owned()],
            memory_mb: 122_880,
            cpu_arch: "aarch64".to_owned(),
            cpu_cores: 20,
        };
        let other = HardwareInfo {
            host_id: None,
            hostname: None,
            kind: HardwareKind::Other,
            product: None,
            vendor: None,
            gpus: Vec::new(),
            memory_mb: 0,
            cpu_arch: "x86_64".to_owned(),
            cpu_cores: 8,
        };
        let published = published_hardware(
            [
                ("b", Some(&other), true),
                ("a", Some(&dgx), true),
                ("c", Some(&dgx), true),
                ("d", Some(&other), false),
                ("e", None, true),
            ]
            .into_iter(),
        );
        assert_eq!(published, vec![dgx.clone(), other.clone()]);
        assert!(published_hardware([("a", None, true)].into_iter()).is_empty());
    }
}
