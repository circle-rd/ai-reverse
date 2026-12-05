//! SGLang: `/model_info`, or `/get_model_info` before the rename.

use reverse_core::wire::ModelTag;
use serde_json::Value;
use tokio::time::Instant;

use super::{Answer, Facts, ask, context_of, finish, flag};
use crate::hub_id::hub_id;
use crate::upstream::Upstream;

pub(super) async fn facts(upstream: &Upstream, deadline: Instant) -> Option<Facts> {
    let value = match ask(upstream, "/model_info", None, deadline).await? {
        Answer::Json(value) => value,
        Answer::Absent => match ask(upstream, "/get_model_info", None, deadline).await? {
            Answer::Json(value) => value,
            Answer::Absent => return None,
        },
    };
    Some(Facts {
        tags: tags(&value),
        context_length: ["context_length", "max_model_len", "max_context_length"]
            .iter()
            .find_map(|key| value.get(*key).and_then(context_of)),
        hub_id: value
            .get("model_path")
            .and_then(Value::as_str)
            .and_then(hub_id),
    })
}

/// `is_generation` tells a chat model from an embedding model; the understanding flags add the
/// input modalities.
fn tags(value: &Value) -> Vec<ModelTag> {
    let mut tags = Vec::new();
    match value.get("is_generation").and_then(Value::as_bool) {
        Some(true) => tags.push(ModelTag::Text),
        Some(false) => tags.push(ModelTag::Embedding),
        None => {}
    }
    if flag(value, "has_image_understanding") {
        tags.push(ModelTag::Vision);
    }
    if flag(value, "has_audio_understanding") {
        tags.push(ModelTag::Speech);
    }
    finish(tags)
}
