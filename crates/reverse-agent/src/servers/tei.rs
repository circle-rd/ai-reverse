//! Reads TEI's loaded model and limits from `/info`; it has no OpenAI model-list endpoint.

use reverse_core::wire::ModelTag;
use serde_json::Value;
use tokio::time::Instant;

use super::{Answer, Facts, ask, context_of, finish};
use crate::hub_id::hub_id;
use crate::upstream::Upstream;

pub(crate) const MAX_INFO_BYTES: usize = 64 * 1024;

pub(crate) async fn facts(upstream: &Upstream, deadline: Instant) -> Option<Facts> {
    match ask(upstream, "/info", None, deadline).await? {
        Answer::Json(value) if is_info(&value) => Some(facts_from_info(&value)),
        Answer::Json(_) | Answer::Absent => None,
    }
}

/// Whether an `/info` response has the identifying shape TEI documents.
pub(crate) fn is_info(value: &Value) -> bool {
    value
        .get("served_model_name")
        .and_then(Value::as_str)
        .is_some_and(|name| !name.trim().is_empty())
        && value
            .get("model_type")
            .and_then(Value::as_object)
            .is_some_and(|model_type| {
                model_type.contains_key("embedding")
                    || model_type.contains_key("reranker")
                    || model_type.contains_key("classification")
            })
}

/// Model identity and capabilities TEI reports in `/info`.
pub(crate) fn model_name(value: &Value) -> Option<&str> {
    is_info(value)
        .then(|| value.get("served_model_name")?.as_str())
        .flatten()
}

/// Facts TEI reports for its single loaded model.
pub(crate) fn facts_from_info(value: &Value) -> Facts {
    let model_type = value.get("model_type").and_then(Value::as_object);
    let mut tags = Vec::new();
    if let Some(model_type) = model_type {
        if model_type.contains_key("embedding") {
            tags.push(ModelTag::Embedding);
        }
        if model_type.contains_key("reranker") {
            tags.push(ModelTag::Rerank);
        }
    }
    Facts {
        tags: finish(tags),
        context_length: value.get("max_input_length").and_then(context_of),
        hub_id: value
            .get("model_id")
            .and_then(Value::as_str)
            .and_then(hub_id),
    }
}

/// Maximum simultaneous requests reported by TEI, when it is within the status wire range.
pub(crate) fn max_concurrent_requests(value: &Value) -> Option<i32> {
    let count = value.get("max_concurrent_requests")?.as_u64()?;
    i32::try_from(count)
        .ok()
        .filter(|count| (1..=100_000).contains(count))
}

/// Version TEI reports, bounded for the existing status contract.
pub(crate) fn version(value: &Value) -> Option<String> {
    value
        .get("version")
        .and_then(Value::as_str)
        .filter(|version| {
            !version.is_empty() && version.len() <= 64 && !version.chars().any(char::is_control)
        })
        .map(str::to_owned)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn recognises_embedding_info_and_reads_model_context() {
        let info = json!({
            "served_model_name": "pplx-embed-v1-0.6b",
            "model_type": {"embedding": {"pooling": "mean"}},
            "max_input_length": 2048,
            "max_concurrent_requests": 512,
            "version": "1.9.4"
        });
        assert!(is_info(&info));
        assert_eq!(model_name(&info), Some("pplx-embed-v1-0.6b"));
        assert_eq!(facts_from_info(&info).tags, vec![ModelTag::Embedding]);
        assert_eq!(facts_from_info(&info).context_length, Some(2048));
        assert_eq!(max_concurrent_requests(&info), Some(512));
        assert_eq!(version(&info).as_deref(), Some("1.9.4"));
    }

    #[test]
    fn recognises_rerankers_without_inventing_other_capabilities() {
        let info = json!({
            "served_model_name": "cross-encoder",
            "model_type": {"reranker": {"type": "sequence-classification"}},
            "max_input_length": 512
        });
        assert_eq!(facts_from_info(&info).tags, vec![ModelTag::Rerank]);
    }

    #[test]
    fn rejects_non_tei_shapes_and_invalid_limits() {
        assert!(!is_info(
            &json!({"served_model_name": "m", "model_type": {}})
        ));
        assert!(!is_info(&json!({"model_type": {"embedding": {}}})));
        let info = json!({"max_input_length": 0, "max_concurrent_requests": 0});
        assert_eq!(facts_from_info(&info).context_length, None);
        assert_eq!(max_concurrent_requests(&info), None);
    }
}
