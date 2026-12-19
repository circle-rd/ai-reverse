//! llama.cpp `llama-server`: `/props` describes the one model it serves.

use reverse_core::wire::ModelTag;
use serde_json::Value;
use tokio::time::Instant;

use super::{Answer, Facts, MAX_PROPS_BYTES, ask_limited, context_of, finish, flag};
use crate::hub_id::hub_id;
use crate::upstream::Upstream;

pub(super) async fn facts(upstream: &Upstream, deadline: Instant) -> Option<Facts> {
    let value = match ask_limited(upstream, "/props", None, deadline, MAX_PROPS_BYTES).await? {
        Answer::Json(value) => value,
        Answer::Absent => return None,
    };
    Some(Facts {
        tags: tags(&value),
        context_length: value
            .pointer("/default_generation_settings/n_ctx")
            .and_then(context_of)
            .or_else(|| value.get("n_ctx").and_then(context_of)),
        hub_id: value
            .get("model_path")
            .and_then(Value::as_str)
            .and_then(hub_id),
    })
}

/// A chat template makes a chat model; `modalities` and the template's tool support add the rest.
fn tags(value: &Value) -> Vec<ModelTag> {
    let mut tags = Vec::new();
    if let Some(modalities) = value.get("modalities").and_then(Value::as_object) {
        tags.extend(
            modalities
                .iter()
                .filter(|(_, enabled)| enabled.as_bool() == Some(true))
                .filter_map(|(key, _)| ModelTag::from_hint(key)),
        );
    }
    if value
        .get("chat_template")
        .and_then(Value::as_str)
        .is_some_and(|template| !template.trim().is_empty())
    {
        tags.push(ModelTag::Text);
    }
    if let Some(caps) = value.get("chat_template_caps")
        && (flag(caps, "supports_tools") || flag(caps, "supports_tool_calls"))
    {
        tags.push(ModelTag::Tools);
    }
    finish(tags)
}
