//! vLLM: `/v1/models` carries the context window as `max_model_len`.

use reverse_core::ids::ModelName;
use serde_json::Value;
use std::collections::BTreeMap;
use tokio::time::Instant;

use super::{Answer, Facts, ask, context_of, finish, hints_of};
use crate::hub_id::hub_id;
use crate::upstream::Upstream;

/// Recognises a vLLM answer among servers that expose no capability endpoint.
pub(super) fn answers(answer: &Answer) -> bool {
    let Answer::Json(value) = answer else {
        return false;
    };
    value
        .get("data")
        .and_then(Value::as_array)
        .is_some_and(|models| {
            models.iter().any(|model| {
                model.get("max_model_len").is_some()
                    || model.get("owned_by").and_then(Value::as_str) == Some("vllm")
            })
        })
}

pub(super) async fn facts(
    upstream: &Upstream,
    names: &[ModelName],
    deadline: Instant,
) -> Option<BTreeMap<ModelName, Facts>> {
    let value = match ask(upstream, "/v1/models", None, deadline).await? {
        Answer::Json(value) => value,
        Answer::Absent => return None,
    };
    let models = value.get("data")?.as_array()?;
    let mut facts = BTreeMap::new();
    for model in models {
        let Some(id) = model.get("id").and_then(Value::as_str) else {
            continue;
        };
        let Ok(name) = ModelName::parse(id) else {
            continue;
        };
        if !names.contains(&name) {
            continue;
        }
        let mut tags = hints_of(model.get("capabilities"));
        tags.extend(hints_of(model.get("tags")));
        facts.insert(
            name,
            Facts {
                tags: finish(tags),
                context_length: model.get("max_model_len").and_then(context_of),
                hub_id: model.get("root").and_then(Value::as_str).and_then(hub_id),
            },
        );
    }
    Some(facts)
}
