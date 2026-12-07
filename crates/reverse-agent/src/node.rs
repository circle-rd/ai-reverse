//! Reusable node plumbing: the identity-provider device flow and the outbound
//! tunnel, parameterised so a second node binary can serve a different surface.

use std::path::PathBuf;
use std::time::Duration;

use reverse_core::config::BaseUrl;

/// Everything the device flow needs to enrol and refresh a node.
#[derive(Debug, Clone)]
pub struct AuthSettings {
    /// Identity provider origin.
    pub issuer: BaseUrl,
    /// Public client the node authenticates with.
    pub client_id: String,
    /// Audience requested for the access token (the relay origin).
    pub resource: BaseUrl,
    /// Space-separated scopes requested at authorization.
    pub scope: String,
    /// Where the refresh token and agent id are kept.
    pub credential_file: PathBuf,
    /// Prefix of the operator-facing device-flow line.
    pub label: String,
}

/// What a node needs to dial and keep a tunnel open.
#[derive(Debug, Clone)]
pub struct NodeConfig {
    /// Where to dial the tunnel.
    pub relay: BaseUrl,
    /// Identity-provider settings for enrolment and refresh.
    pub auth: AuthSettings,
    /// Bound on TCP connect and on the tunnel upgrade.
    pub connect_timeout: Duration,
    /// First reconnect delay.
    pub reconnect_min: Duration,
    /// Reconnect delay ceiling.
    pub reconnect_max: Duration,
}
