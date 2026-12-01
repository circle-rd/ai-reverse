//! Consumes a connected agent's event stream, falling back to polling the model list, the live
//! status and, once, the hardware it reports.

use std::sync::Arc;
use std::time::Duration;

use http::{Method, Request, Response, StatusCode};
use http_body_util::{BodyExt, Limited};
use hyper::body::Incoming;
use reverse_core::body::empty;
use reverse_core::ids::{ClientId, ModelName};
use reverse_core::status::AgentStatus;
use reverse_core::wire::{
    AGENT_EVENTS_PATH, AGENT_INFO_PATH, AGENT_MODELS_PATH, AGENT_STATUS_PATH, AgentEvent,
    AgentInfo, ModelMetadata, ModelsSnapshot, TUNNEL_AUTHORITY,
};
use serde::de::DeserializeOwned;
use tokio::time::{MissedTickBehavior, interval};

use crate::error::PollError;
use crate::registry::{Registry, TunnelSender};

const MAX_SNAPSHOT_BYTES: usize = 1024 * 1024;
const MAX_CONSECUTIVE_FAILURES: u32 = 3;
/// A stream is dead when no status sample arrived for this many model-poll intervals.
const EVENT_IDLE_MULTIPLIER: u32 = 3;

/// Follows an agent until the tunnel is unusable; returning ends the tunnel.
pub async fn run(
    mut sender: TunnelSender,
    client: ClientId,
    node_id: String,
    registry: Arc<Registry>,
    every: Duration,
    request_timeout: Duration,
) {
    match fetch_info(&mut sender, request_timeout).await {
        Ok(info) => registry.record_hardware(&client, &node_id, info.hardware),
        Err(PollError::Status(status)) if status == StatusCode::NOT_FOUND => {
            tracing::debug!(client_id = %client, %node_id, "agent.info_unsupported");
        }
        Err(error) => {
            tracing::warn!(client_id = %client, %node_id, %error, "agent.info_failed");
        }
    }
    match open_events(&mut sender, request_timeout).await {
        Ok(response) => {
            tracing::debug!(client_id = %client, %node_id, "agent.events_stream");
            if let Err(error) = consume(response, &client, &node_id, &registry, every).await {
                tracing::warn!(client_id = %client, %node_id, %error, "agent.events_failed");
            }
            return;
        }
        Err(PollError::Status(status)) => {
            tracing::debug!(client_id = %client, %node_id, %status, "agent.events_unsupported");
        }
        Err(error) => {
            tracing::warn!(client_id = %client, %node_id, %error, "agent.events_failed");
            return;
        }
    }
    poll_until_gone(sender, client, node_id, registry, every, request_timeout).await;
}

/// The pre-events loop, kept for agents that answer 404 on [`AGENT_EVENTS_PATH`].
async fn poll_until_gone(
    mut sender: TunnelSender,
    client: ClientId,
    node_id: String,
    registry: Arc<Registry>,
    every: Duration,
    request_timeout: Duration,
) {
    let mut ticker = interval(every);
    ticker.set_missed_tick_behavior(MissedTickBehavior::Delay);
    let mut status_supported = true;
    let mut failures = 0_u32;
    loop {
        ticker.tick().await;
        match poll(&mut sender, request_timeout).await {
            Ok(models) => {
                failures = 0;
                registry.observe(&client, &node_id, &models);
            }
            Err(error) => {
                failures += 1;
                tracing::warn!(client_id = %client, %node_id, %error, failures, "models.poll_failed");
                if failures >= MAX_CONSECUTIVE_FAILURES || sender.is_closed() {
                    return;
                }
                continue;
            }
        }
        if status_supported {
            let status = fetch_status(&mut sender, request_timeout).await;
            if matches!(&status, Err(PollError::Status(code)) if *code == StatusCode::NOT_FOUND) {
                tracing::debug!(client_id = %client, %node_id, "agent.status_unsupported");
                status_supported = false;
            }
            // A failed read is recorded as no status: a stale figure would pass for a live one.
            registry.record_status(&client, &node_id, status.ok());
        }
    }
}

/// Opens the event stream; a non-`200` answer means the agent does not support it.
async fn open_events(
    sender: &mut TunnelSender,
    limit: Duration,
) -> Result<Response<Incoming>, PollError> {
    let request = Request::builder()
        .method(Method::GET)
        .uri(format!("http://{TUNNEL_AUTHORITY}{AGENT_EVENTS_PATH}"))
        .body(empty())?;
    let response = tokio::time::timeout(limit, sender.send_request(request))
        .await
        .map_err(|_| PollError::Timeout)??;
    if response.status() != StatusCode::OK {
        return Err(PollError::Status(response.status()));
    }
    Ok(response)
}

/// Reads newline-delimited [`AgentEvent`]s until the stream ends or goes silent too long.
async fn consume(
    response: Response<Incoming>,
    client: &ClientId,
    node_id: &str,
    registry: &Registry,
    every: Duration,
) -> Result<(), PollError> {
    let idle = every
        .saturating_mul(EVENT_IDLE_MULTIPLIER)
        .max(Duration::from_secs(1));
    let mut body = response.into_body();
    let mut buffer = Vec::new();
    loop {
        let frame = tokio::time::timeout(idle, body.frame())
            .await
            .map_err(|_| PollError::Timeout)?;
        let Some(frame) = frame else {
            return Ok(());
        };
        let frame = frame?;
        if let Some(data) = frame.data_ref() {
            buffer.extend_from_slice(data);
        }
        while let Some(newline) = buffer.iter().position(|byte| *byte == b'\n') {
            let line: Vec<u8> = buffer.drain(..=newline).collect();
            let line = &line[..line.len() - 1];
            if line.is_empty() {
                continue;
            }
            let event: AgentEvent = serde_json::from_slice(line)?;
            apply(event, client, node_id, registry);
        }
        if buffer.len() > MAX_SNAPSHOT_BYTES {
            return Err(PollError::Body(format!(
                "event line exceeds {MAX_SNAPSHOT_BYTES} bytes"
            )));
        }
    }
}

fn apply(event: AgentEvent, client: &ClientId, node_id: &str, registry: &Registry) {
    match event {
        AgentEvent::Models(snapshot) => registry.observe(client, node_id, &entries(&snapshot)),
        AgentEvent::Status(status) => {
            registry.record_status(client, node_id, Some(status));
            registry.refresh_models(client, node_id);
        }
    }
}

/// Asks the agent what it runs on; agents older than this endpoint answer 404.
pub async fn fetch_info(
    sender: &mut TunnelSender,
    limit: Duration,
) -> Result<AgentInfo, PollError> {
    get_json(sender, AGENT_INFO_PATH, limit).await
}

/// Asks the agent how loaded it and its host are; agents older than this endpoint answer 404.
pub async fn fetch_status(
    sender: &mut TunnelSender,
    limit: Duration,
) -> Result<AgentStatus, PollError> {
    get_json(sender, AGENT_STATUS_PATH, limit).await
}

async fn poll(
    sender: &mut TunnelSender,
    limit: Duration,
) -> Result<Vec<(ModelName, ModelMetadata)>, PollError> {
    let snapshot: ModelsSnapshot = get_json(sender, AGENT_MODELS_PATH, limit).await?;
    Ok(entries(&snapshot))
}

/// Validated model names and metadata from a snapshot; rejected ids are logged and dropped.
fn entries(snapshot: &ModelsSnapshot) -> Vec<(ModelName, ModelMetadata)> {
    snapshot
        .models
        .iter()
        .filter_map(|entry| match ModelName::parse(&entry.id) {
            Ok(name) => Some((name, entry.metadata.clone())),
            Err(error) => {
                tracing::debug!(%error, "models.name_rejected");
                None
            }
        })
        .collect()
}

async fn get_json<T: DeserializeOwned>(
    sender: &mut TunnelSender,
    path: &str,
    limit: Duration,
) -> Result<T, PollError> {
    let request = Request::builder()
        .method(Method::GET)
        .uri(format!("http://{TUNNEL_AUTHORITY}{path}"))
        .body(empty())?;
    let response = tokio::time::timeout(limit, sender.send_request(request))
        .await
        .map_err(|_| PollError::Timeout)??;
    if response.status() != StatusCode::OK {
        return Err(PollError::Status(response.status()));
    }
    let bytes = tokio::time::timeout(
        limit,
        Limited::new(response.into_body(), MAX_SNAPSHOT_BYTES).collect(),
    )
    .await
    .map_err(|_| PollError::Timeout)?
    .map_err(|e| PollError::Body(e.to_string()))?
    .to_bytes();
    Ok(serde_json::from_slice(&bytes)?)
}
