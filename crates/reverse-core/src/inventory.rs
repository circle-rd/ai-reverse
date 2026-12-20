//! The inventory the relay pushes to the application that owns the settings, and the settings
//! it receives in the answer.
//!
//! The relay holds no durable state: it describes what is connected, and the answer says what
//! the owners decided (price and parallel requests per model). Both directions are validated
//! here, at the boundary, so nothing downstream sees an unchecked value.

use serde::{Deserialize, Serialize};
use thiserror::Error;

use crate::status::AgentStatus;
use crate::wire::{GpuDevice, HardwareInfo, ModelTag, PythonVersion, default_python_versions};

/// Most parallel requests an owner may allow on one model.
pub const MAX_SLOTS_LIMIT: u32 = 100_000;

/// A rejected price or setting.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum SettingsError {
    /// The price is not a plain decimal with at most 6 decimals.
    #[error("price {0:?} is not a plain decimal with at most 6 decimals")]
    Price(String),
    /// The slot limit is zero or above [`MAX_SLOTS_LIMIT`].
    #[error("max slots must be between 1 and {MAX_SLOTS_LIMIT}")]
    Slots,
    /// A GPU settings entry does not carry the fields a resource setting requires.
    #[error("a GPU settings entry is not a resource setting")]
    GpuEntry,
}

/// US dollars, as the plain decimal string the owner typed.
///
/// Per million tokens for model prices, per GPU-hour for GPU pool prices. Kept as a string so
/// it round-trips exactly and is compared exactly; only the value sent to LiteLLM is a float.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct Price(String);

impl Price {
    /// Accepts `0`, `0.5`, `12.345678`: digits, an optional dot and up to 6 decimals.
    pub fn parse(raw: &str) -> Result<Self, SettingsError> {
        let (whole, fraction) = raw.split_once('.').unwrap_or((raw, ""));
        let digits = |part: &str| part.bytes().all(|b| b.is_ascii_digit());
        let valid = (1..=9).contains(&whole.len())
            && digits(whole)
            && fraction.len() <= 6
            && digits(fraction)
            && (raw.contains('.') != fraction.is_empty());
        if valid {
            Ok(Self(raw.to_owned()))
        } else {
            Err(SettingsError::Price(raw.chars().take(16).collect()))
        }
    }

    /// The price as written.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }

    /// Dollars per token, the unit LiteLLM costs use.
    #[must_use]
    pub fn usd_per_token(&self) -> f64 {
        // Validated at construction, so the parse cannot fail.
        self.0.parse::<f64>().unwrap_or(0.0) / 1_000_000.0
    }
}

impl TryFrom<String> for Price {
    type Error = SettingsError;

    fn try_from(raw: String) -> Result<Self, Self::Error> {
        Self::parse(&raw)
    }
}

impl From<Price> for String {
    fn from(price: Price) -> Self {
        price.0
    }
}

/// What an owner charges for a model. Cache prices exist only when the owner set them.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Pricing {
    /// Input tokens, per million.
    pub input_usd_per_mtok: Price,
    /// Output tokens, per million.
    pub output_usd_per_mtok: Price,
    /// Cached input tokens read, per million.
    #[serde(default)]
    pub cache_read_usd_per_mtok: Option<Price>,
    /// Input tokens written to the cache, per million.
    #[serde(default)]
    pub cache_write_usd_per_mtok: Option<Price>,
}

/// What an owner decided for one model. `None` fields leave LiteLLM's behaviour as it is: no
/// price means no cost (served free) and no slot limit means unlimited.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ModelSettings {
    /// Parallel requests allowed on the model.
    #[serde(default)]
    pub max_slots: Option<u32>,
    /// Prices.
    #[serde(default)]
    pub pricing: Option<Pricing>,
}

impl ModelSettings {
    /// Rejects a slot limit outside its bounds; prices were checked when they were parsed.
    pub fn validated(self) -> Result<Self, SettingsError> {
        match self.max_slots {
            Some(slots) if slots == 0 || slots > MAX_SLOTS_LIMIT => Err(SettingsError::Slots),
            _ => Ok(self),
        }
    }
}

/// The settings of one model, by its published name (`{account}/{model}`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ModelSettingsEntry {
    /// `{account}/{model}`.
    pub model: String,
    /// The owner's decision.
    #[serde(flatten)]
    pub settings: ModelSettings,
}

/// The receiver's answer to a push: the settings of every model of the snapshot that has any.
///
/// Authoritative: a model absent from `settings` has none (unpriced, unlimited).
#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct InventoryAnswer {
    /// The settings to apply.
    pub settings: Vec<ModelSettingsEntry>,
    /// The GPU resource settings, unconverted; absent means the GPU settings stay untouched.
    #[serde(default)]
    pub gpu_settings: Option<Vec<RawGpuSettings>>,
}

/// One `gpuSettings` entry exactly as the receiver sent it.
///
/// Kept untyped so a malformed entry — a legacy `teamSlug` entry, a missing `resourceUri`,
/// a price that is not a plain decimal — drops the GPU settings instead of rejecting the
/// whole answer and with it the model settings.
#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(transparent)]
pub struct RawGpuSettings(serde_json::Value);

/// What a resource owner charges for it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct GpuSettings {
    /// `gpu://u-<user>/<name>` this price applies to.
    pub resource_uri: String,
    /// Dollars per GPU-hour, as the owner typed it.
    pub price_usd_per_gpu_hour: Price,
    /// Devices one job may request from this resource.
    pub max_gpus: u32,
}

impl TryFrom<RawGpuSettings> for GpuSettings {
    type Error = SettingsError;

    fn try_from(raw: RawGpuSettings) -> Result<Self, Self::Error> {
        #[derive(Deserialize)]
        #[serde(rename_all = "camelCase")]
        struct Entry {
            resource_uri: String,
            price_usd_per_gpu_hour: String,
            #[serde(default = "default_max_gpus")]
            max_gpus: u32,
        }
        let entry: Entry = serde_json::from_value(raw.0).map_err(|_| SettingsError::GpuEntry)?;
        Ok(Self {
            resource_uri: entry.resource_uri,
            price_usd_per_gpu_hour: Price::parse(&entry.price_usd_per_gpu_hour)?,
            max_gpus: entry.max_gpus,
        })
    }
}

fn default_max_gpus() -> u32 {
    8
}

/// One lease a GPU node is serving, as the inventory sees it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct InventoryGpuLease {
    /// Relay lease identifier.
    pub lease_id: String,
    /// Consumer the lease runs for.
    pub owner_sub: String,
    /// Devices held by the lease.
    pub gpus: Vec<u32>,
}

/// One connected GPU node in the inventory snapshot.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct InventoryGpuNode {
    /// Node instance id.
    pub node_id: String,
    /// Owner of the device-flow credential.
    pub owner_sub: String,
    /// Node name chosen at enrolment.
    pub resource_name: String,
    /// The `gpu://u-<user>/<name>` resource the node serves.
    pub resource_uri: String,
    /// Devices it offers.
    pub gpus: Vec<GpuDevice>,
    /// Concurrent jobs it accepts.
    pub max_jobs: u32,
    /// Python runtimes it offers.
    #[serde(default = "default_python_versions")]
    pub python_versions: Vec<PythonVersion>,
    /// What the node reported about its host; absent on nodes that do not share it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub hardware: Option<HardwareInfo>,
    /// Leases it is running now.
    pub leases: Vec<InventoryGpuLease>,
}

/// A model one node serves.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct InventoryModel {
    /// `{account}/{model}`.
    pub name: String,
    /// Capability tags.
    pub tags: Vec<ModelTag>,
    /// Whether the model author advertises the model as uncensored, when the hub says so.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub uncensored: Option<bool>,
    /// Context window the engine reports for this model, in tokens.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub context_length: Option<u32>,
}

/// One connected node. A node that is absent from a snapshot is offline.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct InventoryNode {
    /// The agent instance id.
    pub node_id: String,
    /// Subject of the token the agent enrolled with: the owner.
    pub owner_sub: String,
    /// Account name used in model aliases, for display.
    pub owner_name: String,
    /// What the node reported about its host, if it reports it.
    pub hardware: Option<HardwareInfo>,
    /// Its live status, if it reports it.
    pub status: Option<AgentStatus>,
    /// The models it serves.
    pub models: Vec<InventoryModel>,
}

/// The complete state of one relay: nodes and models absent from it are gone.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct InventorySnapshot {
    /// Which relay this is.
    pub relay_id: String,
    /// Unix time in milliseconds; the receiver refuses an older snapshot of the same relay.
    pub generated_at: u64,
    /// Connected nodes.
    pub nodes: Vec<InventoryNode>,
    /// Connected GPU nodes; absent (as `[]`) on a relay without GPU sharing.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub gpu_nodes: Vec<InventoryGpuNode>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn prices_are_plain_decimals_with_at_most_six_decimals() {
        for good in ["0", "0.5", "12.345678", "999999999"] {
            assert!(Price::parse(good).is_ok(), "{good}");
        }
        for bad in [
            "",
            "-1",
            "1e3",
            "1.",
            ".5",
            "0.1234567",
            "1,5",
            " 1",
            "1 ",
            "NaN",
            "1000000000",
            "$1",
        ] {
            assert!(Price::parse(bad).is_err(), "{bad:?}");
        }
    }

    #[test]
    fn gpu_settings_default_max_gpus_and_round_trip_in_camel_case() {
        let json = r#"{"settings":[],"gpuSettings":[{"resourceUri":"gpu://u-a/rig","priceUsdPerGpuHour":"0.50"}]}"#;
        let answer: InventoryAnswer = serde_json::from_str(json).unwrap();
        let mut entries = answer.gpu_settings.expect("gpu settings");
        let gpu = GpuSettings::try_from(entries.remove(0)).expect("converted");
        assert_eq!(gpu.max_gpus, 8);
        let out = serde_json::to_string(&gpu).unwrap();
        assert!(out.contains("\"maxGpus\":8"));
        assert!(out.contains("\"resourceUri\":\"gpu://u-a/rig\""));
        assert!(out.contains("\"priceUsdPerGpuHour\":\"0.50\""));
    }

    #[test]
    fn a_malformed_gpu_entry_fails_conversion_not_the_answer() {
        for bad in [
            r#"{"teamSlug":"team-a","priceUsdPerGpuHour":"0.5"}"#,
            r#"{"priceUsdPerGpuHour":"0.5"}"#,
            r#"{"resourceUri":"gpu://u-a/rig","priceUsdPerGpuHour":0.5}"#,
        ] {
            let answer: InventoryAnswer =
                serde_json::from_str(&format!(r#"{{"settings":[],"gpuSettings":[{bad}]}}"#))
                    .expect("the answer still parses");
            let mut entries = answer.gpu_settings.expect("gpu settings");
            assert_eq!(
                GpuSettings::try_from(entries.remove(0)),
                Err(SettingsError::GpuEntry),
                "{bad}"
            );
        }
        let answer: InventoryAnswer = serde_json::from_str(
            r#"{"settings":[],"gpuSettings":[{"resourceUri":"gpu://u-a/rig","priceUsdPerGpuHour":"-1"}]}"#,
        )
        .expect("the answer still parses");
        let mut entries = answer.gpu_settings.expect("gpu settings");
        assert!(matches!(
            GpuSettings::try_from(entries.remove(0)),
            Err(SettingsError::Price(_))
        ));
    }

    #[test]
    fn an_answer_without_gpu_settings_deserializes_to_none() {
        let answer: InventoryAnswer = serde_json::from_str(r#"{"settings":[]}"#).unwrap();
        assert_eq!(answer.gpu_settings, None);
    }

    #[test]
    fn a_snapshot_without_gpu_nodes_omits_the_key() {
        let snapshot = InventorySnapshot {
            relay_id: "relay-1".to_owned(),
            generated_at: 1,
            nodes: Vec::new(),
            gpu_nodes: Vec::new(),
        };
        let out = serde_json::to_string(&snapshot).unwrap();
        assert!(!out.contains("gpuNodes"));
    }

    #[test]
    fn gpu_nodes_round_trip_in_camel_case() {
        let snapshot = InventorySnapshot {
            relay_id: "relay-1".to_owned(),
            generated_at: 42,
            nodes: Vec::new(),
            gpu_nodes: vec![InventoryGpuNode {
                node_id: "node-1".to_owned(),
                owner_sub: "owner".to_owned(),
                resource_name: "rig-a".to_owned(),
                resource_uri: "gpu://u-a/rig-a".to_owned(),
                gpus: vec![GpuDevice {
                    index: 0,
                    name: "GPU".to_owned(),
                    vram_mb: 24_576,
                }],
                max_jobs: 2,
                python_versions: vec![PythonVersion::Py314],
                hardware: None,
                leases: vec![InventoryGpuLease {
                    lease_id: "lease-1".to_owned(),
                    owner_sub: "consumer".to_owned(),
                    gpus: vec![0],
                }],
            }],
        };
        let out = serde_json::to_string(&snapshot).unwrap();
        assert!(out.contains("\"gpuNodes\""));
        assert!(out.contains("\"maxJobs\":2"));
        assert!(out.contains("\"leaseId\":\"lease-1\""));
        assert!(out.contains("\"resourceUri\":\"gpu://u-a/rig-a\""));
        let decoded: InventorySnapshot = serde_json::from_str(&out).unwrap();
        assert_eq!(decoded, snapshot);
    }

    #[test]
    fn an_old_relay_node_defaults_to_python_312() {
        let json = r#"{"nodeId":"node-1","ownerSub":"owner","resourceName":"rig-a","resourceUri":"gpu://u-a/rig-a","gpus":[],"maxJobs":1,"leases":[]}"#;
        let node: InventoryGpuNode = serde_json::from_str(json).unwrap();
        assert_eq!(node.python_versions, vec![PythonVersion::Py312]);
    }

    #[test]
    fn a_price_is_converted_to_dollars_per_token() {
        assert!((Price::parse("0.5").unwrap().usd_per_token() - 5e-7).abs() < 1e-15);
        assert_eq!(Price::parse("0").unwrap().usd_per_token(), 0.0);
    }

    #[test]
    fn an_invalid_price_in_an_answer_is_a_parse_error() {
        let bad = r#"{"settings":[{"model":"u-a/m","pricing":{"inputUsdPerMtok":"-1","outputUsdPerMtok":"1"}}]}"#;
        assert!(serde_json::from_str::<InventoryAnswer>(bad).is_err());
    }

    #[test]
    fn an_answer_carries_optional_settings_per_model() {
        let json = r#"{"changed":true,"settings":[
            {"model":"u-a/m","maxSlots":4,"pricing":{"inputUsdPerMtok":"0.3","outputUsdPerMtok":"1.2","cacheReadUsdPerMtok":"0.03"}},
            {"model":"u-a/n"}]}"#;
        let answer: InventoryAnswer = serde_json::from_str(json).unwrap();
        assert_eq!(answer.settings[0].settings.max_slots, Some(4));
        let pricing = answer.settings[0].settings.pricing.as_ref().unwrap();
        assert_eq!(
            pricing.cache_read_usd_per_mtok.as_ref().unwrap().as_str(),
            "0.03"
        );
        assert!(pricing.cache_write_usd_per_mtok.is_none());
        assert_eq!(answer.settings[1].settings, ModelSettings::default());
    }

    #[test]
    fn an_inventory_model_carries_the_uncensored_flag_when_the_hub_reported_it() {
        let model = InventoryModel {
            name: "u-ada/Qwen/Qwen3".to_owned(),
            tags: vec![ModelTag::Text],
            uncensored: Some(true),
            context_length: Some(131_072),
        };
        let json = serde_json::to_value(&model).unwrap();
        assert_eq!(json["name"], "u-ada/Qwen/Qwen3");
        assert_eq!(json["uncensored"], true);
        assert_eq!(json["contextLength"], 131_072);
        let plain = InventoryModel {
            uncensored: None,
            ..model
        };
        assert!(
            serde_json::to_value(&plain)
                .unwrap()
                .get("uncensored")
                .is_none()
        );
    }

    #[test]
    fn the_slot_limit_is_bounded() {
        let slots = |n| ModelSettings {
            max_slots: Some(n),
            pricing: None,
        };
        assert_eq!(slots(0).validated(), Err(SettingsError::Slots));
        assert_eq!(
            slots(MAX_SLOTS_LIMIT + 1).validated(),
            Err(SettingsError::Slots)
        );
        assert!(slots(1).validated().is_ok());
        assert!(ModelSettings::default().validated().is_ok());
    }
}
