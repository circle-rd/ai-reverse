//! Ollama: `/api/tags` lists its models and `/api/show` describes each one.

use reverse_core::ids::ModelName;
use serde_json::{Value, json};
use tokio::time::Instant;

use super::{Answer, Facts, ask, context_of, finish, hints_of};
use crate::upstream::Upstream;

pub(super) async fn facts(
    upstream: &Upstream,
    name: &ModelName,
    deadline: Instant,
) -> Option<Facts> {
    let value = match ask(
        upstream,
        "/api/show",
        Some(json!({ "model": name.as_str() })),
        deadline,
    )
    .await?
    {
        Answer::Json(value) => value,
        Answer::Absent => return None,
    };
    Some(Facts {
        tags: finish(hints_of(value.get("capabilities"))),
        context_length: context_length(&value),
        hub_id: None,
    })
}

/// Ollama reports the window under a key named after the architecture, such as
/// `qwen2.context_length`, so the suffix decides.
fn context_length(value: &Value) -> Option<u32> {
    let info = value.get("model_info")?.as_object()?;
    info.iter().find_map(|(key, raw)| {
        (key == "context_length" || key.ends_with(".context_length"))
            .then(|| context_of(raw))
            .flatten()
    })
}
