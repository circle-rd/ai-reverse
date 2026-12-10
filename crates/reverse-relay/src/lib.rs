//! Reverse tunnel relay: terminates agent tunnels and registers their models in LiteLLM.

pub mod api;
pub mod auth;
pub mod catalogue;
pub mod config;
pub mod crypto;
pub mod error;
pub mod gpu;
pub mod inventory;
pub mod limiter;
pub mod litellm;
pub mod reconcile;
pub mod registry;
pub mod server;
pub mod tunnel_server;
pub mod usage;
pub mod watcher;

use std::net::SocketAddr;
use std::sync::Arc;

use reverse_core::wire::TUNNEL_PATH;
use tokio::net::TcpListener;
use tokio::sync::{Notify, Semaphore, watch};

pub use config::Config;
pub use error::RelayError;

use crate::api::ApiState;
use crate::auth::AuthState;
use crate::catalogue::CatalogueNotifier;
use crate::gpu::GpuRuntime;
use crate::gpu::api::GpuApiState;
use crate::gpu::authz::MachineClient;
use crate::gpu::registry::{GpuLimits, GpuRegistry};
use crate::inventory::Inventory;
use crate::limiter::{FailureLimiter, LimiterConfig};
use crate::litellm::LiteLlm;
use crate::reconcile::Timing;
use crate::registry::Registry;
use crate::tunnel_server::TunnelState;
use crate::usage::UsageReporter;

/// A relay with its listeners bound, ready to serve.
pub struct Relay {
    config: Config,
    auth: AuthState,
    litellm: LiteLlm,
    catalogue: Option<CatalogueNotifier>,
    inventory: Option<Inventory>,
    gpu: Option<GpuRuntime>,
    usage: Option<Arc<UsageReporter>>,
    tunnel_listener: TcpListener,
    api_listener: TcpListener,
}

impl Relay {
    /// Binds both listeners and builds the outbound clients.
    pub async fn bind(config: Config) -> Result<Self, RelayError> {
        let tunnel_listener = bind(config.tunnel_listen, "tunnel").await?;
        let api_listener = bind(config.api_listen, "api").await?;
        let litellm = LiteLlm::new(&config).map_err(RelayError::LiteLlm)?;
        let auth = AuthState::new(&config).map_err(RelayError::Auth)?;
        let catalogue = match &config.catalogue {
            Some(credentials) => Some(
                CatalogueNotifier::new(&config.auth_issuer, credentials.clone())
                    .map_err(RelayError::Catalogue)?,
            ),
            None => None,
        };
        let inventory = match &config.inventory {
            Some(inventory) => Some(Inventory::new(inventory).map_err(RelayError::Inventory)?),
            None => None,
        };
        let usage = match (&config.gpu, &config.inventory) {
            (Some(_), Some(inventory)) => Some(
                UsageReporter::new(
                    &inventory.usage_url,
                    inventory.secret.expose(),
                    inventory.usage_spool.clone(),
                )
                .map_err(RelayError::Gpu)?,
            ),
            _ => None,
        };
        let usage = usage.map(Arc::new);
        let gpu = match &config.gpu {
            Some(gpu) => Some(GpuRuntime {
                registry: GpuRegistry::new(
                    gpu.lease_cap
                        .saturating_mul(2)
                        .saturating_add(std::time::Duration::from_secs(120)),
                ),
                machine: Arc::new(
                    MachineClient::new(
                        &config.auth_issuer,
                        gpu.client_id.clone(),
                        gpu.client_secret.clone(),
                    )
                    .map_err(RelayError::Gpu)?,
                ),
                limits: GpuLimits {
                    max_per_user: gpu.max_per_user,
                    max_queue: gpu.max_queue,
                },
            }),
            None => None,
        };
        Ok(Self {
            config,
            auth,
            litellm,
            catalogue,
            inventory,
            usage,
            gpu,
            tunnel_listener,
            api_listener,
        })
    }

    /// The address agents dial.
    pub fn tunnel_addr(&self) -> std::io::Result<SocketAddr> {
        self.tunnel_listener.local_addr()
    }

    /// The address LiteLLM calls.
    pub fn api_addr(&self) -> std::io::Result<SocketAddr> {
        self.api_listener.local_addr()
    }

    /// Serves until `shutdown` flips to `true`, then removes the deployments it registered.
    pub async fn serve(self, shutdown: watch::Receiver<bool>) {
        let config = Arc::new(self.config);
        let registry = Registry::new();
        let auth = Arc::new(self.auth);
        let gpu = self.gpu.map(Arc::new);
        let gpu_api = match (&gpu, &config.gpu, &self.usage) {
            (Some(runtime), Some(gpu_config), Some(usage)) => Some(Arc::new(GpuApiState {
                auth: auth.clone(),
                registry: runtime.registry.clone(),
                limits: runtime.limits,
                machine: runtime.machine.clone(),
                scope: "gpu:execute".to_owned(),
                queue_wait: gpu_config.queue_wait,
                billing_tick: gpu_config.billing_tick,
                lease_cap: gpu_config.lease_cap,
                max_job_bytes: gpu_config.max_job_bytes,
                body_timeout: config.idle_timeout,
                topup_url: gpu_config.topup_url.clone(),
                usage: usage.clone(),
            })),
            _ => None,
        };

        let tunnel_state = Arc::new(TunnelState {
            registry: registry.clone(),
            auth: auth.clone(),
            limiter: Arc::new(FailureLimiter::new(LimiterConfig {
                threshold: config.auth_failure_threshold,
                window: config.auth_failure_window,
                lockout: config.auth_lockout,
            })),
            models_poll: config.models_poll,
            poll_timeout: config.request_timeout.min(config.models_poll * 2),
            limit: Arc::new(Semaphore::new(config.max_tunnels)),
            max_tunnels_per_user: config.max_tunnels_per_user,
            trust_forwarded_for: config.trust_forwarded_for,
            shutdown: shutdown.clone(),
            gpu: gpu.clone(),
            pending_tunnels: crate::tunnel_server::Reservations::default(),
        });
        let api_state = Arc::new(ApiState {
            registry: registry.clone(),
            api_key: config.api_key.clone(),
            request_timeout: config.request_timeout,
            idle_timeout: config.idle_timeout,
            max_request_bytes: config.max_request_bytes,
            gpu: gpu_api,
        });
        let timing = Timing {
            interval: config.reconcile_interval,
            resync: config.resync_interval,
            grace: config.deregister_grace,
        };

        if config.litellm_management_uses_master {
            tracing::warn!("relay.litellm_master_key_fallback");
        }
        let catalogue_signal = Arc::new(Notify::new());
        let catalogue_task = {
            let signal = catalogue_signal.clone();
            let stop = shutdown.clone();
            let notifier = self.catalogue;
            async move {
                if let Some(notifier) = notifier {
                    catalogue::run(notifier, signal, stop).await;
                }
            }
        };
        let usage_task = {
            let stop = shutdown.clone();
            let usage = self.usage.clone();
            async move {
                if let Some(usage) = usage {
                    usage.run(stop).await;
                }
            }
        };
        let inventory_task = {
            let registry = registry.clone();
            let stop = shutdown.clone();
            let inventory = self.inventory;
            let gpu_registry = gpu.as_ref().map(|runtime| runtime.registry.clone());
            let every = config
                .inventory
                .as_ref()
                .map(|inventory| inventory.interval);
            async move {
                if let (Some(inventory), Some(every)) = (inventory, every) {
                    inventory::run(inventory, registry, gpu_registry, every, stop).await;
                }
            }
        };
        tracing::info!(
            tunnel = ?self.tunnel_listener.local_addr().ok(),
            api = ?self.api_listener.local_addr().ok(),
            "relay.started"
        );
        tokio::join!(
            server::serve(
                self.tunnel_listener,
                "tunnel",
                shutdown.clone(),
                move |peer| {
                    let tunnel = tunnel_state.clone();
                    move |request: hyper::Request<hyper::body::Incoming>| {
                        let tunnel = tunnel.clone();
                        async move {
                            if request.uri().path() == TUNNEL_PATH {
                                tunnel_server::handle(request, tunnel, peer).await
                            } else {
                                Ok(reverse_core::forward::error_response(
                                    http::StatusCode::NOT_FOUND,
                                    "not_found",
                                    "not found",
                                ))
                            }
                        }
                    }
                }
            ),
            server::serve(self.api_listener, "api", shutdown.clone(), move |_peer| {
                let state = api_state.clone();
                move |request| api::handle(request, state.clone())
            }),
            reconcile::run(registry, self.litellm, timing, catalogue_signal, shutdown,),
            catalogue_task,
            inventory_task,
            usage_task,
        );
        tracing::info!("relay.stopped");
    }
}

async fn bind(addr: SocketAddr, what: &'static str) -> Result<TcpListener, RelayError> {
    TcpListener::bind(addr)
        .await
        .map_err(|source| RelayError::Bind { what, addr, source })
}
