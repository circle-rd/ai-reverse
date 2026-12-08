//! Accepts agent tunnels: HTTP/1.1 upgrade, verified token, then HTTP/2 to the agent.

use std::collections::HashMap;
use std::convert::Infallible;
use std::net::{IpAddr, SocketAddr};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use http::{HeaderMap, Method, Request, Response, StatusCode, header};
use hyper::body::Incoming;
use hyper::client::conn::http2;
use hyper::upgrade::Upgraded;
use hyper_util::rt::{TokioExecutor, TokioTimer};
use reverse_core::body::{ProxyBody, empty};
use reverse_core::forward::error_response;
use reverse_core::shutdown::triggered;
use reverse_core::wire::{TUNNEL_PATH, TUNNEL_PROTOCOL, TunnelKind};
use tokio::sync::{Semaphore, watch};

use crate::auth::{AuthState, Identity};
use crate::error::TunnelError;
use crate::gpu::GpuRuntime;
use crate::limiter::{Decision, FailureLimiter};
use crate::registry::{NodeIdentity, Registry};
use crate::watcher;

const KEEP_ALIVE_INTERVAL: Duration = Duration::from_secs(15);
const KEEP_ALIVE_TIMEOUT: Duration = Duration::from_secs(10);

/// Reservations of tunnel slots per account for upgrades that are not registered yet.
///
/// The capacity check happens before the node completes its handshake; without a
/// reservation, concurrent upgrades from one account would all pass the check and
/// exceed `max_tunnels_per_user` once registered.
#[derive(Clone, Default)]
pub(crate) struct Reservations(Arc<Mutex<HashMap<String, usize>>>);

impl Reservations {
    pub(crate) fn try_acquire(
        &self,
        account: &str,
        max: usize,
        used: usize,
    ) -> Option<Reservation> {
        let mut counts = self.0.lock().expect("reservations poisoned");
        let pending = counts.get(account).copied().unwrap_or(0);
        if used + pending >= max {
            return None;
        }
        *counts.entry(account.to_owned()).or_insert(0) += 1;
        Some(Reservation {
            counts: self.0.clone(),
            account: account.to_owned(),
        })
    }
}

pub(crate) struct Reservation {
    counts: Arc<Mutex<HashMap<String, usize>>>,
    account: String,
}

impl Drop for Reservation {
    fn drop(&mut self) {
        if let Ok(mut counts) = self.counts.lock()
            && let Some(pending) = counts.get_mut(&self.account)
        {
            *pending -= 1;
            if *pending == 0 {
                counts.remove(&self.account);
            }
        }
    }
}

/// Shared state of the tunnel listener.
pub struct TunnelState {
    /// Where accepted tunnels register.
    pub registry: Arc<Registry>,
    /// Verifies the access token presented at the upgrade.
    pub auth: Arc<AuthState>,
    /// Interval between model polls of each agent.
    pub models_poll: Duration,
    /// Bound on one model poll.
    pub poll_timeout: Duration,
    /// Cap on concurrently upgraded tunnels.
    pub limit: Arc<Semaphore>,
    /// Locks out addresses that keep failing to authenticate.
    pub limiter: Arc<FailureLimiter>,
    /// Cap on concurrently upgraded tunnels of one account.
    pub max_tunnels_per_user: usize,
    /// Whether the last `X-Forwarded-For` entry is the client address.
    pub trust_forwarded_for: bool,
    /// Stops every tunnel on shutdown.
    pub shutdown: watch::Receiver<bool>,
    /// GPU sharing state; `None` refuses GPU tunnels.
    pub gpu: Option<Arc<GpuRuntime>>,
    /// Reservations for upgrades that are not registered yet.
    pub(crate) pending_tunnels: Reservations,
}

/// The caller's address, from the proxy header when a trusted proxy sits in front.
fn client_ip(peer: SocketAddr, headers: &HeaderMap, trust_forwarded_for: bool) -> IpAddr {
    if trust_forwarded_for
        && let Some(forwarded) = headers.get("x-forwarded-for").and_then(|v| v.to_str().ok())
        && let Some(last) = forwarded.rsplit(',').next()
        && let Ok(address) = last.trim().parse()
    {
        return address;
    }
    peer.ip()
}

fn wants_tunnel_upgrade(headers: &HeaderMap) -> bool {
    let protocol = headers.get(header::UPGRADE).is_some_and(|v| {
        v.as_bytes()
            .eq_ignore_ascii_case(TUNNEL_PROTOCOL.as_bytes())
    });
    let connection = headers
        .get_all(header::CONNECTION)
        .iter()
        .filter_map(|v| v.to_str().ok())
        .flat_map(|v| v.split(','))
        .any(|token| token.trim().eq_ignore_ascii_case("upgrade"));
    protocol && connection
}

/// Handles the upgrade request of one agent.
pub async fn handle(
    mut request: Request<Incoming>,
    state: Arc<TunnelState>,
    peer: SocketAddr,
) -> Result<Response<ProxyBody>, Infallible> {
    if request.method() != Method::GET || request.uri().path() != TUNNEL_PATH {
        return Ok(error_response(
            StatusCode::NOT_FOUND,
            "not_found",
            "not found",
        ));
    }
    if !wants_tunnel_upgrade(request.headers()) {
        return Ok(error_response(
            StatusCode::BAD_REQUEST,
            "upgrade_required",
            "this endpoint only speaks the reverse tunnel protocol",
        ));
    }
    let address = client_ip(peer, request.headers(), state.trust_forwarded_for);
    let now = Instant::now();
    if let Decision::Blocked(wait) = state.limiter.check(address, now) {
        tracing::warn!(%address, "tunnel.rejected_lockout");
        return Ok(too_many(wait));
    }
    let identity = match state.auth.authenticate(request.headers()).await {
        Ok(identity) => identity,
        Err(error) => {
            state.limiter.failure(address, Instant::now());
            tracing::warn!(%peer, %address, reason = %error, "tunnel.rejected_credentials");
            let mut response = error_response(
                StatusCode::UNAUTHORIZED,
                "invalid_token",
                "the access token is missing, invalid, expired or lacks the tunnel scope",
            );
            response.headers_mut().insert(
                header::WWW_AUTHENTICATE,
                header::HeaderValue::from_static("Bearer"),
            );
            return Ok(response);
        }
    };
    state.limiter.success(address);
    if identity.kind == TunnelKind::Gpu && state.gpu.is_none() {
        return Ok(error_response(
            StatusCode::SERVICE_UNAVAILABLE,
            "gpu_disabled",
            "GPU sharing is not enabled on this relay",
        ));
    }
    let gpu_tunnels = state
        .gpu
        .as_ref()
        .map_or(0, |gpu| gpu.registry.tunnel_count(&identity.sub));
    let used = state.registry.tunnel_count(&identity.account) + gpu_tunnels;
    let Some(reservation) = state.pending_tunnels.try_acquire(
        identity.account.as_str(),
        state.max_tunnels_per_user,
        used,
    ) else {
        tracing::warn!(
            user = %identity.account,
            %peer,
            "tunnel.rejected_account_capacity"
        );
        return Ok(too_many(Duration::from_secs(30)));
    };
    let Ok(permit) = state.limit.clone().try_acquire_owned() else {
        tracing::warn!(%peer, "tunnel.rejected_capacity");
        return Ok(error_response(
            StatusCode::SERVICE_UNAVAILABLE,
            "capacity",
            "too many tunnels",
        ));
    };

    let on_upgrade = hyper::upgrade::on(&mut request);
    // The task owns the permit and ends with the tunnel or on shutdown.
    tokio::spawn(async move {
        let _permit = permit;
        let _reservation = reservation;
        tracing::info!(
            user = %identity.account,
            node_id = %identity.node_id(),
            %peer,
            "tunnel.accepted"
        );
        match on_upgrade.await {
            Ok(upgraded) => {
                let result = match identity.kind {
                    TunnelKind::Models => run_tunnel(upgraded, &identity, &state).await,
                    TunnelKind::Gpu => match &state.gpu {
                        Some(gpu) => {
                            crate::gpu::tunnel::run(upgraded, &identity, &state, gpu.clone()).await
                        }
                        None => Ok(()),
                    },
                };
                match result {
                    Ok(()) => {
                        tracing::info!(user = %identity.account, %peer, kind = ?identity.kind, "tunnel.closed")
                    }
                    Err(error) => {
                        tracing::warn!(user = %identity.account, %peer, %error, "tunnel.failed");
                    }
                }
            }
            Err(error) => tracing::warn!(%peer, %error, "tunnel.upgrade_failed"),
        }
    });

    let mut response = Response::new(empty());
    *response.status_mut() = StatusCode::SWITCHING_PROTOCOLS;
    response.headers_mut().insert(
        header::CONNECTION,
        header::HeaderValue::from_static("upgrade"),
    );
    response.headers_mut().insert(
        header::UPGRADE,
        header::HeaderValue::from_static(TUNNEL_PROTOCOL),
    );
    Ok(response)
}

/// Answers 429 with the delay the caller should wait.
fn too_many(wait: Duration) -> Response<ProxyBody> {
    let seconds = wait.as_secs().clamp(1, u32::MAX as u64);
    let mut response = error_response(
        StatusCode::TOO_MANY_REQUESTS,
        "rate_limited",
        "too many failed attempts or tunnels; retry later",
    );
    response.headers_mut().insert(
        header::RETRY_AFTER,
        header::HeaderValue::from_str(&seconds.to_string())
            .unwrap_or_else(|_| header::HeaderValue::from_static("60")),
    );
    response
}

async fn run_tunnel(
    upgraded: Upgraded,
    identity: &Identity,
    state: &TunnelState,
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

    let node_id = identity.node_id();
    let lease = state.registry.attach(
        identity.account.clone(),
        NodeIdentity {
            node_id: node_id.clone(),
            owner_sub: identity.sub.clone(),
            agent_id: identity.agent_id.to_string(),
        },
        sender.clone(),
    );
    tracing::info!(user = %identity.account, node_id = %node_id, "tunnel.registered");
    let watcher = watcher::run(
        sender,
        identity.account.clone(),
        node_id,
        state.registry.clone(),
        state.models_poll,
        state.poll_timeout,
    );
    let mut shutdown = state.shutdown.clone();
    tokio::select! {
        result = connection => result.map_err(TunnelError::Connection),
        () = watcher => Ok(()),
        () = lease.replaced() => Ok(()),
        () = triggered(&mut shutdown) => Ok(()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn headers(pairs: &[(&'static str, &'static str)]) -> HeaderMap {
        let mut map = HeaderMap::new();
        for (name, value) in pairs {
            map.append(
                http::HeaderName::from_static(name),
                header::HeaderValue::from_static(value),
            );
        }
        map
    }

    #[test]
    fn the_forwarded_for_header_is_used_only_when_trusted() {
        let peer: SocketAddr = "192.0.2.1:5000".parse().unwrap();
        let mut headers = HeaderMap::new();
        headers.insert(
            "x-forwarded-for",
            header::HeaderValue::from_static("198.51.100.9, 203.0.113.7"),
        );
        assert_eq!(
            client_ip(peer, &headers, true),
            "203.0.113.7".parse::<IpAddr>().unwrap()
        );
        assert_eq!(client_ip(peer, &headers, false), peer.ip());
        headers.insert(
            "x-forwarded-for",
            header::HeaderValue::from_static("not-an-address"),
        );
        assert_eq!(client_ip(peer, &headers, true), peer.ip());
    }

    #[test]
    fn upgrade_headers_must_name_the_protocol_and_the_connection_token() {
        assert!(wants_tunnel_upgrade(&headers(&[
            ("upgrade", "reverse-h2/1"),
            ("connection", "keep-alive, Upgrade"),
        ])));
        assert!(!wants_tunnel_upgrade(&headers(&[(
            "upgrade",
            "reverse-h2/1"
        )])));
        assert!(!wants_tunnel_upgrade(&headers(&[
            ("upgrade", "websocket"),
            ("connection", "upgrade"),
        ])));
    }
}
