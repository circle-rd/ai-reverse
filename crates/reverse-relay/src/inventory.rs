//! Pushes the relay's inventory to the application that owns the settings, and applies the
//! settings it answers with.
//!
//! The relay keeps no durable state. Each push is the complete picture of what is connected,
//! signed with a shared secret; the answer is the complete set of owner settings for it.
//! A failed push is not queued: the next one carries the latest picture.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use http::{StatusCode, header};
use reqwest::{Client, redirect};
use reverse_core::inventory::{
    GpuSettings, InventoryAnswer, InventorySnapshot, ModelSettings, RawGpuSettings,
};
use reverse_core::shutdown::triggered;
use ring::hmac;
use tokio::sync::watch;
use tokio::time::{MissedTickBehavior, interval};

use crate::config::InventoryConfig;
use crate::error::InventoryError;
use crate::gpu::registry::GpuRegistry;
use crate::registry::Registry;

const SIGNATURE_HEADER: &str = "x-relay-signature";
const TIMEOUT: Duration = Duration::from_secs(10);
const FINAL_PUSH_TIMEOUT: Duration = Duration::from_secs(5);
const MAX_ANSWER_BYTES: usize = 1024 * 1024;
const MAX_SETTINGS: usize = 4096;
/// At most one event-driven push per second; the receiver never needs a faster stream.
const MIN_PUSH_INTERVAL: Duration = Duration::from_secs(1);

/// The signed channel to the receiver.
pub struct Inventory {
    http: Client,
    url: String,
    key: hmac::Key,
    relay_id: String,
}

impl Inventory {
    /// Builds the client; nothing is sent yet.
    pub fn new(config: &InventoryConfig) -> Result<Self, reqwest::Error> {
        let http = Client::builder()
            .timeout(TIMEOUT)
            .connect_timeout(TIMEOUT)
            .redirect(redirect::Policy::none())
            .build()?;
        Ok(Self {
            http,
            url: config.url.clone(),
            key: hmac::Key::new(hmac::HMAC_SHA256, config.secret.expose().as_bytes()),
            relay_id: config.relay_id.clone(),
        })
    }

    /// Sends one snapshot and returns the settings the receiver answered with.
    async fn push(
        &self,
        nodes: Vec<reverse_core::inventory::InventoryNode>,
        gpu_nodes: Vec<reverse_core::inventory::InventoryGpuNode>,
        generated_at: u64,
    ) -> Result<ResolvedSettings, InventoryError> {
        let body = serde_json::to_vec(&InventorySnapshot {
            relay_id: self.relay_id.clone(),
            generated_at,
            nodes,
            gpu_nodes,
        })?;
        let timestamp = unix_seconds()?;
        let mut response = self
            .http
            .post(&self.url)
            .header(header::CONTENT_TYPE, "application/json")
            .header(SIGNATURE_HEADER, signature(&self.key, timestamp, &body))
            .body(body)
            .send()
            .await?;
        if response.status() != StatusCode::OK {
            return Err(InventoryError::Status(response.status()));
        }
        let mut answer = Vec::new();
        while let Some(chunk) = response.chunk().await? {
            if answer.len() + chunk.len() > MAX_ANSWER_BYTES {
                return Err(InventoryError::TooLarge(MAX_ANSWER_BYTES));
            }
            answer.extend_from_slice(&chunk);
        }
        settings_of(&answer)
    }
}

/// `t=<unix seconds>,v1=<hex HMAC-SHA256 of "<t>.<body>">`.
pub(crate) fn signature(key: &hmac::Key, timestamp: u64, body: &[u8]) -> String {
    let mut signed = format!("{timestamp}.").into_bytes();
    signed.extend_from_slice(body);
    let mac = hmac::sign(key, &signed);
    let hex: String = mac.as_ref().iter().map(|b| format!("{b:02x}")).collect();
    format!("t={timestamp},v1={hex}")
}

/// The model settings keyed by published name, and the GPU settings if any.
type ResolvedSettings = (BTreeMap<String, ModelSettings>, Option<Vec<GpuSettings>>);

/// Validates the answer and keys the settings by published name.
///
/// One invalid model entry rejects the whole answer: the caller keeps what it had, because
/// dropping a bad entry would silently serve that model unpriced. The GPU entries are
/// converted one by one: an invalid GPU entry is rejected and the previous prices are kept,
/// but the model settings are still applied.
fn settings_of(answer: &[u8]) -> Result<ResolvedSettings, InventoryError> {
    let answer: InventoryAnswer =
        serde_json::from_slice(answer).map_err(|e| InventoryError::Answer(e.to_string()))?;
    if answer.settings.len() > MAX_SETTINGS {
        return Err(InventoryError::Answer("too many settings".to_owned()));
    }
    let mut settings = BTreeMap::new();
    for entry in answer.settings {
        let validated = entry
            .settings
            .validated()
            .map_err(|e| InventoryError::Answer(e.to_string()))?;
        // An entry that decides nothing is the same as no entry.
        if validated != ModelSettings::default()
            && settings.insert(entry.model, validated).is_some()
        {
            return Err(InventoryError::Answer("a model appears twice".to_owned()));
        }
    }
    let gpu_settings = match answer.gpu_settings {
        None => None,
        Some(entries) => match convert_gpu_settings(entries) {
            Ok(valid) => Some(valid),
            Err(error) => {
                tracing::warn!(%error, "inventory.gpu_settings_rejected");
                None
            }
        },
    };
    Ok((settings, gpu_settings))
}

/// Converts every entry on its own, so one malformed entry only drops the GPU settings.
fn convert_gpu_settings(entries: Vec<RawGpuSettings>) -> Result<Vec<GpuSettings>, InventoryError> {
    if entries.len() > MAX_SETTINGS {
        return Err(InventoryError::Answer("too many GPU settings".to_owned()));
    }
    let mut converted = Vec::with_capacity(entries.len());
    for entry in entries {
        converted
            .push(GpuSettings::try_from(entry).map_err(|e| InventoryError::Answer(e.to_string()))?);
    }
    validate_gpu_settings(&converted)
}

/// Rejects duplicate URIs, invalid URIs and a zero device cap.
fn validate_gpu_settings(entries: &[GpuSettings]) -> Result<Vec<GpuSettings>, InventoryError> {
    let mut seen = std::collections::BTreeSet::new();
    for entry in entries {
        if !reverse_core::wire::valid_gpu_resource_uri(&entry.resource_uri) {
            return Err(InventoryError::Answer(
                "invalid GPU resource URI".to_owned(),
            ));
        }
        if entry.max_gpus == 0 {
            return Err(InventoryError::Answer(
                "a GPU resource may not have 0 GPUs".to_owned(),
            ));
        }
        if !seen.insert(entry.resource_uri.as_str()) {
            return Err(InventoryError::Answer(
                "a GPU resource appears twice".to_owned(),
            ));
        }
    }
    Ok(entries.to_vec())
}

fn unix_seconds() -> Result<u64, InventoryError> {
    Ok(SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(|_| InventoryError::Clock)?
        .as_secs())
}

fn unix_millis() -> Result<u64, InventoryError> {
    Ok(u64::try_from(
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_err(|_| InventoryError::Clock)?
            .as_millis(),
    )
    .unwrap_or(u64::MAX))
}

/// Pushes on every change, with a heartbeat every `every`, until shutdown; then once more with
/// no node so the receiver sees the relay go.
pub async fn run(
    inventory: Inventory,
    registry: Arc<Registry>,
    gpu: Option<Arc<GpuRegistry>>,
    every: Duration,
    mut shutdown: watch::Receiver<bool>,
) {
    let mut ticker = interval(every);
    ticker.set_missed_tick_behavior(MissedTickBehavior::Delay);
    let throttle = MIN_PUSH_INTERVAL.min(every);
    let mut last_push: Option<Instant> = None;
    let mut last = 0_u64;
    loop {
        tokio::select! {
            _ = ticker.tick() => {}
            () = registry.inventory_changed() => {}
            () = async {
                match &gpu {
                    Some(gpu) => gpu.inventory_changed().await,
                    None => std::future::pending::<()>().await,
                }
            } => {}
            () = triggered(&mut shutdown) => break,
        }
        if let Some(at) = last_push {
            let elapsed = at.elapsed();
            if elapsed < throttle {
                tokio::select! {
                    () = tokio::time::sleep(throttle - elapsed) => {}
                    () = triggered(&mut shutdown) => break,
                }
            }
        }
        // The receiver refuses an older snapshot, so the stamp never goes backwards.
        let stamp = match unix_millis() {
            Ok(now) => now.max(last + 1),
            Err(error) => {
                tracing::warn!(%error, "inventory.push_failed");
                continue;
            }
        };
        last = stamp;
        let gpu_nodes = gpu.as_ref().map_or_else(Vec::new, |gpu| gpu.snapshot());
        match inventory
            .push(registry.inventory_nodes(), gpu_nodes, stamp)
            .await
        {
            Ok((settings, gpu_settings)) => {
                let count = settings.len();
                if registry.set_settings(settings) {
                    tracing::info!(models = count, "inventory.settings_changed");
                }
                if let (Some(gpu), Some(entries)) = (&gpu, &gpu_settings)
                    && gpu.set_settings(entries)
                {
                    tracing::info!(resources = entries.len(), "inventory.gpu_settings_changed");
                }
            }
            Err(error) => tracing::warn!(%error, "inventory.push_failed"),
        }
        last_push = Some(Instant::now());
    }
    let goodbye = inventory.push(
        Vec::new(),
        Vec::new(),
        last.max(unix_millis().unwrap_or(0)) + 1,
    );
    match tokio::time::timeout(FINAL_PUSH_TIMEOUT, goodbye).await {
        Ok(Ok(_)) => tracing::info!("inventory.cleared"),
        Ok(Err(error)) => tracing::warn!(%error, "inventory.clear_failed"),
        Err(_) => tracing::warn!("inventory.clear_timeout"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_signature_is_hmac_sha256_over_the_timestamp_a_dot_and_the_body() {
        // RFC 4231, test case 2: pins the primitive.
        let key = hmac::Key::new(hmac::HMAC_SHA256, b"Jefe");
        let mac = hmac::sign(&key, b"what do ya want for nothing?");
        let hex: String = mac.as_ref().iter().map(|b| format!("{b:02x}")).collect();
        assert_eq!(
            hex,
            "5bdcc146bf60754e6a042426089575c75a003f089d2739839dec58b964ec3843"
        );
        let header = signature(&key, 1_700_000_000, b"{}");
        assert!(header.starts_with("t=1700000000,v1="));
        assert_eq!(header.len(), "t=1700000000,v1=".len() + 64);
        // The receiver recomputes it from the same text.
        let tag = hmac::sign(&key, b"1700000000.{}");
        let expected: String = tag.as_ref().iter().map(|b| format!("{b:02x}")).collect();
        assert!(header.ends_with(&expected));
    }

    #[test]
    fn a_valid_answer_is_keyed_by_model_and_drops_empty_entries() {
        let answer = br#"{"changed":true,"settings":[
            {"model":"u-a/m","maxSlots":2,"pricing":{"inputUsdPerMtok":"0.3","outputUsdPerMtok":"1.2"}},
            {"model":"u-a/n"}]}"#;
        let (settings, gpu) = settings_of(answer).unwrap();
        assert_eq!(settings.len(), 1);
        assert_eq!(settings["u-a/m"].max_slots, Some(2));
        assert_eq!(gpu, None);
    }

    #[test]
    fn gpu_settings_are_validated_separately_from_model_settings() {
        let answer = br#"{"settings":[{"model":"u-a/m","maxSlots":2}],"gpuSettings":[{"resourceUri":"gpu://u-a/rig","priceUsdPerGpuHour":"0.50"}]}"#;
        let (settings, gpu) = settings_of(answer).unwrap();
        assert_eq!(settings.len(), 1);
        let gpu = gpu.expect("gpu settings present");
        assert_eq!(gpu[0].resource_uri, "gpu://u-a/rig");
        assert_eq!(gpu[0].max_gpus, 8, "maxGpus defaults to 8");
        assert_eq!(gpu[0].price_usd_per_gpu_hour.as_str(), "0.50");
    }

    #[test]
    fn an_invalid_gpu_entry_keeps_model_settings_but_drops_gpu_settings() {
        for bad in [
            r#"{"settings":[{"model":"u-a/m","maxSlots":2}],"gpuSettings":[{"resourceUri":"gpu://u-a/rig","priceUsdPerGpuHour":"0.5","maxGpus":0}]}"#,
            r#"{"settings":[{"model":"u-a/m","maxSlots":2}],"gpuSettings":[{"resourceUri":"Team-A","priceUsdPerGpuHour":"0.5"}]}"#,
            r#"{"settings":[{"model":"u-a/m","maxSlots":2}],"gpuSettings":[{"resourceUri":"gpu://u-a/rig","priceUsdPerGpuHour":"0.5"},{"resourceUri":"gpu://u-a/rig","priceUsdPerGpuHour":"0.5"}]}"#,
            r#"{"settings":[{"model":"u-a/m","maxSlots":2}],"gpuSettings":[{"resourceUri":"gpu://u-a/rig","priceUsdPerGpuHour":"-1"}]}"#,
            r#"{"settings":[{"model":"u-a/m","maxSlots":2}],"gpuSettings":[{"resourceUri":"gpu://u-a/rig","priceUsdPerGpuHour":0.5}]}"#,
            r#"{"settings":[{"model":"u-a/m","maxSlots":2}],"gpuSettings":[{"teamSlug":"team-a","priceUsdPerGpuHour":"0.5"}]}"#,
        ] {
            let (settings, gpu) = settings_of(bad.as_bytes()).unwrap();
            assert_eq!(settings.len(), 1, "model settings must still apply");
            assert_eq!(gpu, None, "invalid gpu settings must be dropped");
        }
    }

    #[test]
    fn an_answer_with_one_bad_entry_is_rejected_whole() {
        let zero_slots = br#"{"settings":[{"model":"u-a/m","maxSlots":0}]}"#;
        assert!(settings_of(zero_slots).is_err());
        let bad_price = br#"{"settings":[{"model":"u-a/m","pricing":{"inputUsdPerMtok":"x","outputUsdPerMtok":"1"}}]}"#;
        assert!(settings_of(bad_price).is_err());
        let twice =
            br#"{"settings":[{"model":"u-a/m","maxSlots":1},{"model":"u-a/m","maxSlots":2}]}"#;
        assert!(settings_of(twice).is_err());
        assert!(settings_of(b"not json").is_err());
    }
}
