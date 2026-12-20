//! Model facts the inference server declares about the models it serves.
//!
//! Each supported server has its own module. Detection picks one by the endpoint it answers, in a
//! fixed order; a server that answers none of them contributes no fact, and the hub or the
//! operator decides. Nothing is inferred from a model name. Answers are memoised for as long as
//! the announced ids stay the same, so a steady engine costs no probe at all.

mod llama_cpp;
mod ollama;
mod sglang;
pub(crate) mod tei;
mod vllm;

use std::collections::BTreeMap;
use std::time::Duration;

use http::StatusCode;
use reverse_core::ids::ModelName;
use reverse_core::wire::ModelTag;
use serde_json::Value;
use tokio::time::Instant;

use crate::upstream::Upstream;

const PROBE_BUDGET: Duration = Duration::from_secs(2);
const MAX_PROBE_BYTES: usize = 64 * 1024;
/// llama.cpp's `/props` carries the full chat template, which routinely exceeds the small
/// probe cap (hundreds of KiB for recent templates).
pub(crate) const MAX_PROPS_BYTES: usize = 4 * 1024 * 1024;

/// What a server declares about one model.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Facts {
    /// Capability tags the server reports.
    pub tags: Vec<ModelTag>,
    /// Context window in tokens, when the server reports it.
    pub context_length: Option<u32>,
    /// Hub id of the served weights (`namespace/repo`), when the server reports one.
    pub hub_id: Option<String>,
}

impl Facts {
    /// Adds another source's facts, keeping the first known context.
    pub fn merge(&mut self, other: Self) {
        self.tags.extend(other.tags);
        self.tags.sort();
        self.tags.dedup();
        self.context_length = self.context_length.or(other.context_length);
        if self.hub_id.is_none() {
            self.hub_id = other.hub_id;
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Family {
    /// Ollama: `/api/tags` lists its models and `/api/show` describes each one.
    Ollama,
    /// SGLang: `/model_info`, or `/get_model_info` before the rename.
    Sglang,
    /// llama.cpp `llama-server`: `/props`.
    LlamaCpp,
    /// Hugging Face Text Embeddings Inference: `/info`.
    Tei,
    /// vLLM: `/v1/models`, which carries `max_model_len`.
    Vllm,
    /// Any other server.
    Other,
}

/// What earlier passes learned, kept while the announced ids stay the same.
#[derive(Debug, Default)]
pub struct Memo {
    ids: Vec<String>,
    family: Option<Family>,
    /// SGLang and llama.cpp serve one model, whose facts apply to every announced id.
    server: Option<Facts>,
    /// Ollama and vLLM describe each model on its own.
    per_model: BTreeMap<String, Facts>,
    /// vLLM answered once; an empty map is a real answer, not a failure to retry.
    vllm_done: bool,
    /// `/model_info` hub id for server pairs where an Ollama API sits in front of an engine
    /// that also speaks the SGLang protocol; `Some(None)` once tried and found absent.
    server_hub_id: Option<Option<String>>,
}

impl Memo {
    /// Forgets everything: the engine may be another server now.
    pub fn reset(&mut self) {
        *self = Self::default();
    }
}

/// Reads the facts of each announced id the engine can describe, within `budget`.
///
/// A probe cut by the budget is not memoised, so the next pass asks again.
pub async fn read(
    upstream: &Upstream,
    ids: &[String],
    memo: &mut Memo,
    budget: Duration,
) -> BTreeMap<ModelName, Facts> {
    let mut sorted = ids.to_vec();
    sorted.sort();
    if sorted != memo.ids {
        memo.reset();
        memo.ids = sorted;
    }
    let deadline = Instant::now() + budget;
    if memo.family.is_none() {
        memo.family = detect(upstream, deadline).await;
        if let Some(family) = memo.family {
            tracing::info!(family = ?family, "engine.family_detected");
        }
    }
    let names: Vec<ModelName> = ids
        .iter()
        .filter_map(|id| ModelName::parse(id).ok())
        .collect();
    let mut found = BTreeMap::new();
    match memo.family {
        Some(Family::Ollama) => {
            if memo.server_hub_id.is_none() {
                memo.server_hub_id = Some(sglang::hub_id(upstream, deadline).await);
            }
            let server_hub_id = memo.server_hub_id.clone().flatten();
            for name in names {
                if !memo.per_model.contains_key(name.as_str())
                    && let Some(facts) = ollama::facts(upstream, &name, deadline).await
                {
                    memo.per_model.insert(name.as_str().to_owned(), facts);
                }
                if let Some(facts) = memo.per_model.get(name.as_str()) {
                    let mut facts = facts.clone();
                    if facts.hub_id.is_none() {
                        facts.hub_id = server_hub_id.clone();
                    }
                    found.insert(name, facts);
                }
            }
        }
        Some(family @ (Family::Sglang | Family::LlamaCpp | Family::Tei)) => {
            if memo.server.is_none() {
                memo.server = match family {
                    Family::Sglang => sglang::facts(upstream, deadline).await,
                    Family::LlamaCpp => llama_cpp::facts(upstream, deadline).await,
                    Family::Tei => tei::facts(upstream, deadline).await,
                    _ => None,
                };
            }
            if let Some(facts) = &memo.server {
                for name in names {
                    found.insert(name, facts.clone());
                }
            }
        }
        Some(Family::Vllm) => {
            if !memo.vllm_done
                && let Some(facts) = vllm::facts(upstream, &names, deadline).await
            {
                memo.per_model = facts
                    .into_iter()
                    .map(|(name, facts)| (name.as_str().to_owned(), facts))
                    .collect();
                memo.vllm_done = true;
            }
            for name in names {
                if let Some(facts) = memo.per_model.get(name.as_str()) {
                    found.insert(name, facts.clone());
                }
            }
        }
        Some(Family::Other) | None => {}
    }
    found
}

enum Answer {
    Json(Value),
    /// The server answered 404: the endpoint does not exist, or the model is unknown.
    Absent,
}

/// Asks one endpoint, bounded by what remains of the pass. `None` when no determinate answer
/// came back: timeout, transport failure, other status or a body that is not JSON.
async fn ask(
    upstream: &Upstream,
    path: &str,
    body: Option<Value>,
    deadline: Instant,
) -> Option<Answer> {
    ask_limited(upstream, path, body, deadline, MAX_PROBE_BYTES).await
}

async fn ask_limited(
    upstream: &Upstream,
    path: &str,
    body: Option<Value>,
    deadline: Instant,
    max_bytes: usize,
) -> Option<Answer> {
    let budget = deadline.saturating_duration_since(Instant::now());
    if budget.is_zero() {
        return None;
    }
    let budget = budget.min(PROBE_BUDGET);
    let result = match body {
        Some(body) => {
            let bytes = serde_json::to_vec(&body).ok()?;
            upstream
                .post_json_text(path, bytes, max_bytes, budget)
                .await
        }
        None => upstream.get_text(path, max_bytes, budget).await,
    };
    match result {
        Ok((StatusCode::OK, text)) => serde_json::from_str(&text).ok().map(Answer::Json),
        Ok((StatusCode::NOT_FOUND, _)) => Some(Answer::Absent),
        Ok((status, _)) => {
            tracing::debug!(path, status = status.as_u16(), "engine.probe_unexpected");
            None
        }
        Err(error) => {
            tracing::debug!(path, %error, "engine.probe_failed");
            None
        }
    }
}

async fn detect(upstream: &Upstream, deadline: Instant) -> Option<Family> {
    if matches!(
        ask(upstream, "/api/tags", None, deadline).await?,
        Answer::Json(value) if value.get("models").is_some()
    ) {
        return Some(Family::Ollama);
    }
    for path in ["/model_info", "/get_model_info"] {
        if matches!(
            ask(upstream, path, None, deadline).await?,
            Answer::Json(value) if value.get("is_generation").is_some()
        ) {
            return Some(Family::Sglang);
        }
    }
    match ask_limited(upstream, "/props", None, deadline, MAX_PROPS_BYTES).await? {
        Answer::Json(value)
            if value.get("total_slots").is_some() || value.get("chat_template_caps").is_some() =>
        {
            Some(Family::LlamaCpp)
        }
        _ => {
            if matches!(
                ask(upstream, "/info", None, deadline).await?,
                Answer::Json(value) if tei::is_info(&value)
            ) {
                Some(Family::Tei)
            } else if vllm::answers(&ask(upstream, "/v1/models", None, deadline).await?) {
                Some(Family::Vllm)
            } else {
                Some(Family::Other)
            }
        }
    }
}

fn flag(value: &Value, key: &str) -> bool {
    value.get(key).and_then(Value::as_bool) == Some(true)
}

/// Reads a context window from a JSON number, ignoring zero and negative figures.
pub(crate) fn context_of(value: &Value) -> Option<u32> {
    let raw = value.as_u64()?;
    u32::try_from(raw).ok().filter(|tokens| *tokens > 0)
}

/// Maps the capability strings of a server's answer through the shared hint vocabulary;
/// strings it does not know, such as `thinking`, are ignored.
fn hints_of(value: Option<&Value>) -> Vec<ModelTag> {
    value
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(Value::as_str)
        .filter_map(ModelTag::from_hint)
        .collect()
}

fn finish(mut tags: Vec<ModelTag>) -> Vec<ModelTag> {
    tags.sort();
    tags.dedup();
    tags
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_support::{Route, upstream_serving};

    const OLLAMA: &[Route] = &[
        ("/api/tags", 200, r#"{"models":[]}"#),
        (
            "/api/show",
            200,
            r#"{"capabilities":["completion","tools","vision"],"model_info":{"qwen2.context_length":32768}}"#,
        ),
    ];

    const SGLANG: &[Route] = &[(
        "/model_info",
        200,
        r#"{"model_path":"/models/dealignai/Qwen3.8-Flash-Next-ABLITERATED-NVFP4","is_generation":true,"has_image_understanding":true,"has_audio_understanding":false,"context_length":131072}"#,
    )];

    const SGLANG_EMBEDDING: &[Route] = &[(
        "/get_model_info",
        200,
        r#"{"model_path":"m","is_generation":false,"context_length":8192}"#,
    )];

    const LLAMA: &[Route] = &[(
        "/props",
        200,
        r#"{"total_slots":4,"model_path":"/models/org/Repo-Q4_K_M/model-Q4_K_M.gguf","default_generation_settings":{"n_ctx":8192},"chat_template":"{{ messages }}","modalities":{"vision":true,"audio":false,"video":false},"chat_template_caps":{"supports_tools":true,"supports_parallel_tool_calls":false}}"#,
    )];

    const VLLM: &[Route] = &[(
        "/v1/models",
        200,
        r#"{"data":[{"id":"m","owned_by":"vllm","root":"dealignai/Qwen3.8-Flash-Next-ABLITERATED-NVFP4","max_model_len":262144}]}"#,
    )];

    const TEI: &[Route] = &[(
        "/info",
        200,
        r#"{"served_model_name":"pplx-embed-v1-0.6b","model_type":{"embedding":{"pooling":"mean"}},"max_input_length":2048,"max_concurrent_requests":512,"version":"1.9.4"}"#,
    )];

    fn ids(names: &[&str]) -> Vec<String> {
        names.iter().map(|name| (*name).to_owned()).collect()
    }

    fn name(raw: &str) -> ModelName {
        ModelName::parse(raw).unwrap()
    }

    #[tokio::test]
    async fn an_ollama_api_in_front_of_sglang_still_finds_the_hub_path() {
        const OLLAMA_OVER_SGLANG: &[Route] = &[
            ("/api/tags", 200, r#"{"models":[]}"#),
            (
                "/api/show",
                200,
                r#"{"capabilities":["completion","tools"],"model_info":{"qwen3.context_length":262144}}"#,
            ),
            (
                "/model_info",
                200,
                r#"{"model_path":"dealignai/Qwen3.8-Flash-Next-ABLITERATED-NVFP4","is_generation":true,"context_length":262144}"#,
            ),
        ];
        let upstream = upstream_serving(OLLAMA_OVER_SGLANG).await;
        let found = read(
            &upstream,
            &ids(&["qwen3.8-flash-next"]),
            &mut Memo::default(),
            Duration::from_secs(5),
        )
        .await;
        let facts = &found[&name("qwen3.8-flash-next")];
        assert_eq!(facts.tags, vec![ModelTag::Text, ModelTag::Tools]);
        assert_eq!(
            facts.hub_id.as_deref(),
            Some("dealignai/Qwen3.8-Flash-Next-ABLITERATED-NVFP4")
        );
    }

    #[tokio::test]
    async fn an_ollama_model_reports_its_own_capabilities_and_context() {
        let upstream = upstream_serving(OLLAMA).await;
        let found = read(
            &upstream,
            &ids(&["llama3.2:latest"]),
            &mut Memo::default(),
            Duration::from_secs(5),
        )
        .await;
        let facts = &found[&name("llama3.2:latest")];
        assert_eq!(
            facts.tags,
            vec![ModelTag::Text, ModelTag::Tools, ModelTag::Vision]
        );
        assert_eq!(facts.context_length, Some(32768));
    }

    #[tokio::test]
    async fn an_sglang_generation_model_reports_text_image_input_and_context() {
        let upstream = upstream_serving(SGLANG).await;
        let found = read(
            &upstream,
            &ids(&["m"]),
            &mut Memo::default(),
            Duration::from_secs(5),
        )
        .await;
        let facts = &found[&name("m")];
        assert_eq!(facts.tags, vec![ModelTag::Text, ModelTag::Vision]);
        assert_eq!(facts.context_length, Some(131072));
        assert_eq!(
            facts.hub_id.as_deref(),
            Some("dealignai/Qwen3.8-Flash-Next-ABLITERATED-NVFP4")
        );
    }

    #[tokio::test]
    async fn an_sglang_embedding_model_is_recognised_through_the_renamed_endpoint() {
        let upstream = upstream_serving(SGLANG_EMBEDDING).await;
        let found = read(
            &upstream,
            &ids(&["e"]),
            &mut Memo::default(),
            Duration::from_secs(5),
        )
        .await;
        let facts = &found[&name("e")];
        assert_eq!(facts.tags, vec![ModelTag::Embedding]);
        assert_eq!(facts.context_length, Some(8192));
    }

    #[tokio::test]
    async fn a_llama_cpp_server_reports_modalities_tools_and_context_from_props() {
        let upstream = upstream_serving(LLAMA).await;
        let found = read(
            &upstream,
            &ids(&["qwen"]),
            &mut Memo::default(),
            Duration::from_secs(5),
        )
        .await;
        let facts = &found[&name("qwen")];
        assert_eq!(
            facts.tags,
            vec![ModelTag::Text, ModelTag::Tools, ModelTag::Vision]
        );
        assert_eq!(facts.context_length, Some(8192));
        assert_eq!(facts.hub_id.as_deref(), Some("org/Repo-Q4_K_M"));
    }

    #[tokio::test]
    async fn a_llama_cpp_props_with_a_large_chat_template_still_describes_the_model() {
        let template = "x".repeat(200 * 1024);
        let body: &'static str = Box::leak(
            format!(
                r#"{{"total_slots":1,"model_path":"/models/org/Repo/model-Q6_K.gguf","default_generation_settings":{{"n_ctx":262144}},"chat_template":"{template}","modalities":{{"vision":false}},"chat_template_caps":{{"supports_tools":true}}}}"#
            )
            .into_boxed_str(),
        );
        let routes: &'static [Route] = Box::leak(Box::new([("/props", 200, body)]));
        let upstream = upstream_serving(routes).await;
        let mut memo = Memo::default();
        let found = read(
            &upstream,
            &ids(&["qwen"]),
            &mut memo,
            Duration::from_secs(5),
        )
        .await;
        assert_eq!(memo.family, Some(Family::LlamaCpp));
        let facts = &found[&name("qwen")];
        assert_eq!(facts.tags, vec![ModelTag::Text, ModelTag::Tools]);
        assert_eq!(facts.context_length, Some(262144));
        assert_eq!(facts.hub_id.as_deref(), Some("org/Repo"));
    }

    #[tokio::test]
    async fn a_vllm_server_reports_its_context_window() {
        let upstream = upstream_serving(VLLM).await;
        let mut memo = Memo::default();
        let found = read(&upstream, &ids(&["m"]), &mut memo, Duration::from_secs(5)).await;
        assert_eq!(memo.family, Some(Family::Vllm));
        assert!(found[&name("m")].tags.is_empty());
        assert_eq!(found[&name("m")].context_length, Some(262144));
        assert_eq!(
            found[&name("m")].hub_id.as_deref(),
            Some("dealignai/Qwen3.8-Flash-Next-ABLITERATED-NVFP4")
        );
    }

    #[tokio::test]
    async fn a_tei_engine_reports_embedding_context_and_is_memoized() {
        let upstream = upstream_serving(TEI).await;
        let ids = ids(&["pplx-embed-v1-0.6b"]);
        let mut memo = Memo::default();
        let found = read(&upstream, &ids, &mut memo, Duration::from_secs(5)).await;
        assert_eq!(memo.family, Some(Family::Tei));
        assert_eq!(
            found[&name("pplx-embed-v1-0.6b")].tags,
            vec![ModelTag::Embedding]
        );
        assert_eq!(
            found[&name("pplx-embed-v1-0.6b")].context_length,
            Some(2048)
        );
        assert_eq!(
            read(&upstream, &ids, &mut memo, Duration::from_secs(5)).await,
            found
        );
    }

    #[tokio::test]
    async fn a_server_with_no_fact_endpoint_contributes_nothing() {
        let upstream = upstream_serving(&[]).await;
        let mut memo = Memo::default();
        let found = read(
            &upstream,
            &ids(&["vllm-model"]),
            &mut memo,
            Duration::from_secs(5),
        )
        .await;
        assert!(found.is_empty());
        assert!(matches!(memo.family, Some(Family::Other) | None));
    }

    #[tokio::test]
    async fn a_pass_without_budget_asks_nothing_and_remembers_nothing() {
        let upstream = upstream_serving(LLAMA).await;
        let mut memo = Memo::default();
        let found = read(&upstream, &ids(&["qwen"]), &mut memo, Duration::ZERO).await;
        assert!(found.is_empty());
        assert!(memo.family.is_none());
    }

    #[tokio::test]
    async fn a_change_of_announced_ids_starts_a_new_session() {
        let upstream = upstream_serving(LLAMA).await;
        let mut memo = Memo::default();
        read(&upstream, &ids(&["a"]), &mut memo, Duration::from_secs(5)).await;
        let found = read(&upstream, &ids(&["b"]), &mut memo, Duration::from_secs(5)).await;
        assert!(found.contains_key(&name("b")));
        assert!(!found.contains_key(&name("a")));
        assert_eq!(memo.ids, ids(&["b"]));
    }
}
