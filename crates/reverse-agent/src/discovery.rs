//! Keeps a validated snapshot of the models the local engine serves.

use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::sync::Arc;
use std::time::Duration;

use http::{HeaderMap, Method};
use http_body_util::{BodyExt, Limited};
use reverse_core::body::empty;
use reverse_core::ids::ModelName;
use reverse_core::shutdown::triggered;
use reverse_core::wire::{ModelEntry, ModelMetadata, ModelTag, ModelsSnapshot};
use serde::Deserialize;
use tokio::sync::watch;
use tokio::time::{Instant, MissedTickBehavior, interval};

use crate::catalog::Catalog;
use crate::error::DiscoveryError;
use crate::servers::{self, Facts};
use crate::upstream::Upstream;

const FETCH_TIMEOUT: Duration = Duration::from_secs(10);
/// Bound on the engine probes of one poll; what does not fit is asked again next cycle.
const PROBE_BUDGET: Duration = Duration::from_secs(5);
const MAX_MODEL_LIST_BYTES: usize = 1024 * 1024;
/// Consecutive failed polls before the engine is declared unavailable. A single failed request
/// is usually a connection the engine closed between two polls, not an outage: declaring it
/// down at once empties the listing for one cycle.
const MISSED_POLLS_BEFORE_UNAVAILABLE: u32 = 3;

/// Counts consecutive failed polls of the engine.
#[derive(Debug, Default, PartialEq, Eq)]
struct Misses(u32);

impl Misses {
    fn succeeded(&mut self) {
        self.0 = 0;
    }

    /// Records a failed poll; `true` once the engine must be declared unavailable.
    fn failed(&mut self) -> bool {
        self.0 = self.0.saturating_add(1);
        self.0 >= MISSED_POLLS_BEFORE_UNAVAILABLE
    }
}

#[derive(Deserialize)]
struct ModelList {
    data: Vec<EngineModel>,
}

#[derive(Deserialize)]
struct EngineModel {
    id: String,
    #[serde(default)]
    capabilities: serde_json::Value,
    #[serde(default)]
    tags: serde_json::Value,
}

/// The engine's model list plus the facts it reported for each id.
struct EngineList {
    ids: Vec<String>,
    facts: BTreeMap<ModelName, Facts>,
}

/// What the operator declared for this agent.
#[derive(Debug, Clone, Default)]
pub struct Declared {
    /// Models announced although the engine's `/v1/models` omits them.
    pub extras: Vec<ModelName>,
    /// Tags that override anything resolved from the hub.
    pub tags: BTreeMap<ModelName, Vec<ModelTag>>,
}

/// The snapshot channel, starting before the first poll.
#[must_use]
pub fn channel() -> (
    watch::Sender<ModelsSnapshot>,
    watch::Receiver<ModelsSnapshot>,
) {
    watch::channel(ModelsSnapshot::initial())
}

/// Polls the engine until shutdown, publishing changes.
pub async fn run(
    upstream: Arc<Upstream>,
    every: Duration,
    declared: Declared,
    catalog: Option<Arc<Catalog>>,
    budget: Duration,
    snapshots: watch::Sender<ModelsSnapshot>,
    mut shutdown: watch::Receiver<bool>,
) {
    let mut ticker = interval(every);
    ticker.set_missed_tick_behavior(MissedTickBehavior::Delay);
    let mut resolved: BTreeMap<ModelName, ModelMetadata> = BTreeMap::new();
    let mut unknown = HashSet::new();
    let mut probes = servers::Memo::default();
    let mut misses = Misses::default();
    loop {
        tokio::select! {
            _ = ticker.tick() => {}
            () = triggered(&mut shutdown) => return,
        }
        let mut outcome = match tokio::time::timeout(FETCH_TIMEOUT, fetch(&upstream)).await {
            Ok(result) => result,
            Err(_) => Err(DiscoveryError::Timeout(FETCH_TIMEOUT)),
        };
        if let Err(error) = &outcome {
            if !misses.failed() {
                tracing::warn!(%error, misses = misses.0, "engine.poll_missed");
                probes.reset();
                continue;
            }
        } else {
            misses.succeeded();
        }
        match &mut outcome {
            Ok(engine) => {
                let mut probe_ids = engine.ids.clone();
                probe_ids.extend(declared.extras.iter().map(|name| name.as_str().to_owned()));
                for (name, facts) in
                    servers::read(&upstream, &probe_ids, &mut probes, PROBE_BUDGET).await
                {
                    engine.facts.entry(name).or_default().merge(facts);
                }
            }
            Err(_) => probes.reset(),
        }
        if let Ok(engine) = &outcome {
            let fresh = resolve_pass(
                &engine.ids,
                &engine.facts,
                &declared,
                catalog.as_deref(),
                &resolved,
                &mut unknown,
                budget,
            )
            .await;
            if !fresh.is_empty() {
                resolved.extend(fresh);
            }
        }
        publish(&snapshots, outcome, &declared, &resolved);
    }
}

/// Tags the announced models the hub has not classified yet.
///
/// One pass is bounded by `budget` so a slow or unreachable hub can never postpone snapshot
/// publication by more than one lookup past it; unresolved models are retried by later
/// cycles while the negative cache keeps them cheap.
async fn resolve_pass(
    ids: &[String],
    facts: &BTreeMap<ModelName, Facts>,
    declared: &Declared,
    catalog: Option<&Catalog>,
    settled: &BTreeMap<ModelName, ModelMetadata>,
    unknown: &mut HashSet<ModelName>,
    budget: Duration,
) -> BTreeMap<ModelName, ModelMetadata> {
    let mut fresh = BTreeMap::new();
    let mut pending = BTreeSet::new();
    pending.extend(ids.iter().filter_map(|id| ModelName::parse(id).ok()));
    pending.extend(declared.extras.iter().cloned());
    let deadline = Instant::now() + budget;
    for name in pending {
        if settled.contains_key(&name) || fresh.contains_key(&name) {
            continue;
        }
        if catalog.is_none() && declared.tags.contains_key(&name) {
            continue;
        }
        let has_hints = facts.get(&name).is_some_and(|facts| !facts.tags.is_empty())
            || declared.tags.contains_key(&name);
        if Instant::now() >= deadline {
            tracing::debug!("catalog.pass_budget_exhausted");
            break;
        }
        match catalog {
            Some(catalog) => {
                // The weights path the engine reports identifies the hub repository far
                // better than the served name does.
                let key = facts
                    .get(&name)
                    .and_then(|facts| facts.hub_id.as_deref())
                    .and_then(|raw| ModelName::parse(raw).ok())
                    .unwrap_or_else(|| name.clone());
                match catalog.resolve(&key).await {
                    Some(metadata) => {
                        fresh.insert(name, metadata);
                    }
                    None => {
                        if !has_hints && unknown.insert(name.clone()) {
                            tracing::warn!(
                                model = %name,
                                "models.tags_unknown; no engine or hub tag, declare AGENT_MODEL_TAGS to classify it"
                            );
                        }
                    }
                }
            }
            None => {
                if !has_hints && unknown.insert(name.clone()) {
                    tracing::debug!(model = %name, "models.tags_disabled");
                }
            }
        }
    }
    fresh
}

async fn fetch(upstream: &Upstream) -> Result<EngineList, DiscoveryError> {
    let response = upstream
        .send(Method::GET, "/v1/models", HeaderMap::new(), empty())
        .await?;
    if response.status() == http::StatusCode::NOT_FOUND {
        return fetch_tei(upstream)
            .await?
            .ok_or(DiscoveryError::Status(http::StatusCode::NOT_FOUND));
    }
    if !response.status().is_success() {
        return Err(DiscoveryError::Status(response.status()));
    }
    let bytes = Limited::new(response.into_body(), MAX_MODEL_LIST_BYTES)
        .collect()
        .await
        .map_err(|e| DiscoveryError::Body(e.to_string()))?
        .to_bytes();
    let list: ModelList = serde_json::from_slice(&bytes)?;
    let mut ids = Vec::with_capacity(list.data.len());
    let mut facts = BTreeMap::new();
    for model in list.data {
        if let Ok(name) = ModelName::parse(&model.id) {
            let tags = engine_hints(&model);
            if !tags.is_empty() {
                facts.insert(
                    name,
                    Facts {
                        tags,
                        context_length: None,
                        hub_id: None,
                    },
                );
            }
        }
        ids.push(model.id);
    }
    Ok(EngineList { ids, facts })
}

/// Falls back to TEI's server info endpoint when the OpenAI model-list route is absent.
async fn fetch_tei(upstream: &Upstream) -> Result<Option<EngineList>, DiscoveryError> {
    let (status, text) = upstream
        .get_text("/info", servers::tei::MAX_INFO_BYTES, FETCH_TIMEOUT)
        .await?;
    if status == http::StatusCode::NOT_FOUND {
        return Ok(None);
    }
    if status != http::StatusCode::OK {
        return Err(DiscoveryError::Status(status));
    }
    let info: serde_json::Value = serde_json::from_str(&text)?;
    let Some(id) = servers::tei::model_name(&info) else {
        return Ok(None);
    };
    let id = id.to_owned();
    let mut facts = BTreeMap::new();
    if let Ok(name) = ModelName::parse(&id) {
        facts.insert(name, servers::tei::facts_from_info(&info));
    }
    tracing::info!(model = %id, "engine.tei_discovered");
    Ok(Some(EngineList {
        ids: vec![id],
        facts,
    }))
}

fn engine_hints(model: &EngineModel) -> Vec<ModelTag> {
    let mut hints = Vec::new();
    for value in [&model.capabilities, &model.tags] {
        collect_hints(value, &mut hints);
    }
    hints.sort();
    hints.dedup();
    hints
}

fn collect_hints(value: &serde_json::Value, hints: &mut Vec<ModelTag>) {
    match value {
        serde_json::Value::String(raw) => {
            if let Some(tag) = ModelTag::from_hint(raw) {
                hints.push(tag);
            }
        }
        serde_json::Value::Array(values) => {
            for value in values {
                collect_hints(value, hints);
            }
        }
        serde_json::Value::Object(values) => {
            for (key, value) in values {
                if value.as_bool() == Some(false) {
                    continue;
                }
                if key == "input_modalities" || key == "output_modalities" {
                    collect_modalities(value, hints, key == "input_modalities");
                    continue;
                }
                if let Some(tag) = ModelTag::from_hint(key) {
                    hints.push(tag);
                }
                collect_hints(value, hints);
            }
        }
        _ => {}
    }
}

fn collect_modalities(value: &serde_json::Value, hints: &mut Vec<ModelTag>, input: bool) {
    match value {
        serde_json::Value::String(raw) => match raw.trim().to_ascii_lowercase().as_str() {
            "text" => hints.push(ModelTag::Text),
            "image" if input => hints.push(ModelTag::Vision),
            "image" => hints.push(ModelTag::Image),
            "video" => hints.push(ModelTag::Video),
            "audio" | "speech" => hints.push(ModelTag::Speech),
            other => {
                if let Some(tag) = ModelTag::from_hint(other) {
                    hints.push(tag);
                }
            }
        },
        serde_json::Value::Array(values) => {
            for value in values {
                collect_modalities(value, hints, input);
            }
        }
        _ => {}
    }
}

fn publish(
    snapshots: &watch::Sender<ModelsSnapshot>,
    outcome: Result<EngineList, DiscoveryError>,
    declared: &Declared,
    resolved: &BTreeMap<ModelName, ModelMetadata>,
) {
    let (available, models, rejected) = match outcome {
        Ok(engine) => {
            let (models, rejected) = assemble(engine.ids, &engine.facts, declared, resolved);
            (true, models, rejected)
        }
        Err(error) => {
            if snapshots.borrow().engine_available {
                tracing::warn!(%error, "engine.unavailable");
            }
            (false, Vec::new(), Vec::new())
        }
    };
    let changed = snapshots.send_if_modified(|snapshot| {
        if snapshot.engine_available == available && snapshot.models == models {
            return false;
        }
        snapshot.engine_available = available;
        snapshot.models = models.clone();
        snapshot.revision += 1;
        true
    });
    if changed {
        tracing::info!(models = ?models, rejected = ?rejected, available, "models.changed");
    }
}

/// Merges discovered ids with configured extras, validates them and attaches tags.
///
/// Precedence is operator declaration, then the union of engine hints and hub metadata.
/// A model with neither carries no tags rather than a guess.
fn assemble(
    ids: Vec<String>,
    facts: &BTreeMap<ModelName, Facts>,
    declared: &Declared,
    resolved: &BTreeMap<ModelName, ModelMetadata>,
) -> (Vec<ModelEntry>, Vec<String>) {
    let mut announced = BTreeMap::<ModelName, ()>::new();
    let mut rejected = Vec::new();
    for id in ids {
        match ModelName::parse(&id) {
            Ok(name) => {
                announced.insert(name, ());
            }
            Err(_) => rejected.push(id),
        }
    }
    for extra in &declared.extras {
        announced.insert(extra.clone(), ());
    }
    let models = announced
        .into_keys()
        .map(|name| {
            let hub = resolved.get(&name);
            let engine = facts.get(&name);
            let mut tags = match declared.tags.get(&name) {
                Some(declared) => declared.clone(),
                None => {
                    let mut merged = engine.map(|facts| facts.tags.clone()).unwrap_or_default();
                    if let Some(hub) = hub {
                        merged.extend(hub.tags.iter().copied());
                    }
                    merged
                }
            };
            tags.sort();
            tags.dedup();
            ModelEntry {
                id: name.as_str().to_owned(),
                metadata: ModelMetadata {
                    tags,
                    hub_owner: hub.and_then(|metadata| metadata.hub_owner.clone()),
                    hub_avatar_url: hub.and_then(|metadata| metadata.hub_avatar_url.clone()),
                    uncensored: hub.and_then(|metadata| metadata.uncensored),
                    context_length: engine
                        .and_then(|facts| facts.context_length)
                        .or_else(|| hub.and_then(|metadata| metadata.context_length)),
                },
            }
        })
        .collect();
    (models, rejected)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_support::{Route, upstream_serving};

    fn model(name: &str) -> ModelName {
        ModelName::parse(name).unwrap()
    }

    #[tokio::test]
    async fn discovery_falls_back_to_tei_info_when_openai_model_list_is_absent() {
        let routes: &[Route] = &[(
            "/info",
            200,
            r#"{"served_model_name":"pplx-embed-v1-0.6b","model_type":{"embedding":{"pooling":"mean"}},"max_input_length":2048}"#,
        )];
        let upstream = upstream_serving(routes).await;
        let engine = fetch(&upstream).await.unwrap();
        assert_eq!(engine.ids, ["pplx-embed-v1-0.6b"]);
        let facts = &engine.facts[&model("pplx-embed-v1-0.6b")];
        assert_eq!(facts.tags, vec![ModelTag::Embedding]);
        assert_eq!(facts.context_length, Some(2048));
    }

    #[tokio::test]
    async fn a_non_tei_info_response_does_not_mask_the_missing_model_list() {
        let routes: &[Route] = &[("/info", 200, r#"{"model_id":"model"}"#)];
        let upstream = upstream_serving(routes).await;
        assert!(matches!(
            fetch(&upstream).await,
            Err(DiscoveryError::Status(http::StatusCode::NOT_FOUND))
        ));
    }

    #[test]
    fn assemble_sorts_dedups_and_rejects() {
        let (models, bad) = assemble(
            vec!["b".into(), "a".into(), "b".into(), "/models/x.gguf".into()],
            &BTreeMap::new(),
            &Declared::default(),
            &BTreeMap::new(),
        );
        let ids: Vec<&str> = models.iter().map(|m| m.id.as_str()).collect();
        assert_eq!(ids, ["a", "b"]);
        assert_eq!(bad, ["/models/x.gguf"]);
        assert!(
            models[0].metadata.tags.is_empty(),
            "unknown models carry no guess"
        );
    }

    #[test]
    fn operator_tags_win_over_hub_metadata_and_extras_are_merged() {
        let declared = Declared {
            extras: vec![model("perplexity-ai/pplx-embed-v1-0.6b")],
            tags: BTreeMap::from([(
                model("qwen3.8-flash-next"),
                vec![ModelTag::Text, ModelTag::Tools],
            )]),
        };
        let resolved = BTreeMap::from([
            (
                model("perplexity-ai/pplx-embed-v1-0.6b"),
                ModelMetadata {
                    tags: vec![ModelTag::Embedding],
                    ..ModelMetadata::default()
                },
            ),
            (
                model("qwen3.8-flash-next"),
                ModelMetadata {
                    tags: vec![ModelTag::Text],
                    hub_owner: Some("qwen".to_owned()),
                    hub_avatar_url: Some("https://huggingface.co/avatar.png".to_owned()),
                    uncensored: Some(true),
                    ..ModelMetadata::default()
                },
            ),
        ]);
        let (models, rejected) = assemble(
            vec!["qwen3.8-flash-next".into()],
            &BTreeMap::new(),
            &declared,
            &resolved,
        );
        assert!(rejected.is_empty());
        assert_eq!(models.len(), 2);
        assert_eq!(models[0].id, "perplexity-ai/pplx-embed-v1-0.6b");
        assert_eq!(models[0].metadata.tags, vec![ModelTag::Embedding]);
        assert_eq!(models[1].id, "qwen3.8-flash-next");
        assert_eq!(
            models[1].metadata.tags,
            vec![ModelTag::Text, ModelTag::Tools]
        );
        assert_eq!(models[1].metadata.hub_owner.as_deref(), Some("qwen"));
        assert_eq!(
            models[1].metadata.hub_avatar_url.as_deref(),
            Some("https://huggingface.co/avatar.png")
        );
        assert_eq!(models[1].metadata.uncensored, Some(true));
    }

    #[test]
    fn engine_facts_are_merged_with_hub_metadata() {
        let facts = BTreeMap::from([(
            model("m"),
            Facts {
                tags: vec![ModelTag::Tools],
                context_length: Some(131_072),
                hub_id: None,
            },
        )]);
        let resolved = BTreeMap::from([(
            model("m"),
            ModelMetadata {
                tags: vec![ModelTag::Text, ModelTag::Vision],
                ..ModelMetadata::default()
            },
        )]);
        let (models, rejected) =
            assemble(vec!["m".into()], &facts, &Declared::default(), &resolved);
        assert!(rejected.is_empty());
        assert_eq!(
            models[0].metadata.tags,
            vec![ModelTag::Text, ModelTag::Tools, ModelTag::Vision]
        );
        assert_eq!(models[0].metadata.context_length, Some(131_072));
    }

    #[test]
    fn engine_capability_objects_are_flattened_into_hints() {
        let model = EngineModel {
            id: "m".into(),
            capabilities: serde_json::json!({"text": true, "vision": true, "function_calling": true, "audio": false}),
            tags: serde_json::json!(["embeddings"]),
        };
        assert_eq!(
            engine_hints(&model),
            vec![
                ModelTag::Text,
                ModelTag::Tools,
                ModelTag::Vision,
                ModelTag::Embedding
            ]
        );
    }

    #[test]
    fn engine_modalities_keep_input_and_output_meanings() {
        let model = EngineModel {
            id: "m".into(),
            capabilities: serde_json::json!({
                "input_modalities": ["text", "image", "audio"],
                "output_modalities": ["text", "image"]
            }),
            tags: serde_json::Value::Null,
        };
        assert_eq!(
            engine_hints(&model),
            vec![
                ModelTag::Text,
                ModelTag::Vision,
                ModelTag::Image,
                ModelTag::Speech
            ]
        );
    }

    #[test]
    fn a_single_missed_poll_keeps_the_engine_available() {
        let mut misses = Misses::default();
        assert!(!misses.failed());
        assert!(!misses.failed());
        assert!(misses.failed(), "the third miss in a row is an outage");
        assert!(misses.failed(), "further misses stay unavailable");
    }

    #[test]
    fn a_successful_poll_restarts_the_count() {
        let mut misses = Misses::default();
        assert!(!misses.failed());
        assert!(!misses.failed());
        misses.succeeded();
        assert_eq!(misses, Misses::default());
        assert!(!misses.failed());
        assert!(!misses.failed());
    }

    #[test]
    fn publish_bumps_revision_only_on_change() {
        let (tx, rx) = channel();
        let declared = Declared::default();
        let resolved = BTreeMap::new();
        let engine = || EngineList {
            ids: vec!["m".into()],
            facts: BTreeMap::new(),
        };
        publish(&tx, Ok(engine()), &declared, &resolved);
        publish(&tx, Ok(engine()), &declared, &resolved);
        assert_eq!(rx.borrow().revision, 1);
        assert!(rx.borrow().engine_available);
        publish(
            &tx,
            Err(DiscoveryError::Status(http::StatusCode::BAD_GATEWAY)),
            &declared,
            &resolved,
        );
        assert_eq!(rx.borrow().revision, 2);
        assert!(!rx.borrow().engine_available);
        assert!(rx.borrow().models.is_empty());
    }

    #[tokio::test]
    async fn a_pass_cut_by_the_budget_makes_no_lookup() {
        let map = std::collections::HashMap::from([
            (
                "AGENT_RELAY_URL".to_owned(),
                "http://127.0.0.1:8443".to_owned(),
            ),
            (
                "AGENT_UPSTREAM_URL".to_owned(),
                "http://127.0.0.1:30001".to_owned(),
            ),
            (
                "AGENT_AUTH_ISSUER".to_owned(),
                "http://127.0.0.1:9000".to_owned(),
            ),
            (
                "AGENT_AUTH_CLIENT_ID".to_owned(),
                "reverse-agent".to_owned(),
            ),
            ("AGENT_HF_URL".to_owned(), "http://127.0.0.1:1".to_owned()),
        ]);
        let config = crate::config::Config::from_env(&reverse_core::config::Env::new(move |key| {
            map.get(key).cloned()
        }))
        .unwrap();
        let catalog = crate::catalog::Catalog::new(&config).unwrap();
        let mut unknown = HashSet::new();

        let fresh = resolve_pass(
            &["m".to_owned()],
            &BTreeMap::new(),
            &Declared::default(),
            Some(&catalog),
            &BTreeMap::new(),
            &mut unknown,
            Duration::ZERO,
        )
        .await;
        assert!(fresh.is_empty());
    }

    #[tokio::test]
    async fn a_pass_only_resolves_what_the_operator_did_not_declare() {
        let declared = Declared {
            extras: Vec::new(),
            tags: BTreeMap::from([(model("m"), vec![ModelTag::Text])]),
        };
        let mut unknown = HashSet::new();

        let fresh = resolve_pass(
            &["m".to_owned()],
            &BTreeMap::new(),
            &declared,
            None,
            &BTreeMap::new(),
            &mut unknown,
            Duration::ZERO,
        )
        .await;
        assert!(fresh.is_empty());
        assert!(unknown.is_empty());
    }
}
