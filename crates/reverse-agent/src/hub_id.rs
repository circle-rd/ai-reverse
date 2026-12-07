//! Extraction of a Hugging Face hub id (`namespace/repo`) from the model path a server
//! reports, so metadata lookups follow the weights rather than the served name.

/// Hub file extensions that mark a trailing path segment as weights, not a repository.
const FILE_EXTENSIONS: &[&str] = &[
    "gguf",
    "safetensors",
    "bin",
    "pt",
    "pth",
    "ckpt",
    "onnx",
    "ot",
    "json",
    "model",
];

/// Returns the hub id a server-reported model path points at, when one can be told.
///
/// Accepts a bare `namespace/repo` (with an optional `:revision`), an absolute path whose last
/// two segments are the repository, an HF cache layout (`models--namespace--repo`), or a URL
/// whose last two segments are the repository. Returns `None` when no hub id is discernible.
pub(crate) fn hub_id(raw: &str) -> Option<String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() || trimmed.chars().any(char::is_control) {
        return None;
    }
    if let Some(segment) = trimmed
        .split('/')
        .find(|segment| segment.starts_with("models--"))
    {
        let mut parts = segment["models--".len()..].split("--");
        let namespace = parts.next()?;
        let repo = parts.collect::<Vec<_>>().join("--");
        return validate(namespace, &repo);
    }
    let mut segments: Vec<&str> = trimmed
        .split('/')
        .filter(|segment| !segment.is_empty())
        .collect();
    if let Some(last) = segments.last().copied()
        && is_file(last)
    {
        segments.pop();
    }
    let (namespace, repo) = (
        segments.get(segments.len().checked_sub(2)?)?,
        segments.last()?,
    );
    validate(namespace, strip_revision(repo))
}

/// A `repo:revision` suffix is routing noise, not part of the repository name.
fn strip_revision(segment: &str) -> &str {
    match segment.rsplit_once(':') {
        Some((head, tail)) if !head.is_empty() && !tail.is_empty() => head,
        _ => segment,
    }
}

fn is_file(segment: &str) -> bool {
    let Some(extension) = segment.rsplit_once('.').map(|(_, ext)| ext) else {
        return false;
    };
    FILE_EXTENSIONS
        .iter()
        .any(|known| extension.eq_ignore_ascii_case(known))
}

fn valid_segment(segment: &str) -> bool {
    let mut chars = segment.chars();
    let Some(first) = chars.next() else {
        return false;
    };
    if !first.is_ascii_alphanumeric() {
        return false;
    }
    segment.len() <= 128
        && chars.all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '-'))
        && segment.chars().any(|c| c.is_ascii_alphanumeric())
}

fn validate(namespace: &str, repo: &str) -> Option<String> {
    (valid_segment(namespace) && valid_segment(repo)).then(|| format!("{namespace}/{repo}"))
}

#[cfg(test)]
mod tests {
    use super::hub_id;

    #[test]
    fn a_bare_hub_id_is_taken_as_is() {
        assert_eq!(
            hub_id("dealignai/Qwen3-8B"),
            Some("dealignai/Qwen3-8B".to_owned())
        );
        assert_eq!(hub_id("org/repo:main"), Some("org/repo".to_owned()));
    }

    #[test]
    fn filesystem_paths_yield_their_last_two_segments() {
        assert_eq!(
            hub_id("/models/dealignai/Qwen3.8-Flash-Next-ABLITERATED-NVFP4"),
            Some("dealignai/Qwen3.8-Flash-Next-ABLITERATED-NVFP4".to_owned())
        );
        assert_eq!(
            hub_id("/models/dealignai/Repo/model-Q4_K_M.gguf"),
            Some("dealignai/Repo".to_owned())
        );
        assert_eq!(hub_id("org/repo/config.json"), Some("org/repo".to_owned()));
    }

    #[test]
    fn hf_cache_layout_is_recognised() {
        assert_eq!(
            hub_id("/cache/hub/models--dealignai--Qwen3-8B/snapshots/abc123/model.safetensors"),
            Some("dealignai/Qwen3-8B".to_owned())
        );
    }

    #[test]
    fn hub_urls_yield_their_last_two_segments() {
        assert_eq!(
            hub_id("https://huggingface.co/dealignai/Qwen3.8-Flash-Next-ABLITERATED-NVFP4"),
            Some("dealignai/Qwen3.8-Flash-Next-ABLITERATED-NVFP4".to_owned())
        );
    }

    #[test]
    fn things_that_are_not_hub_ids_are_rejected() {
        assert_eq!(hub_id(""), None);
        assert_eq!(hub_id("model"), None);
        assert_eq!(hub_id("a b/c"), None);
        assert_eq!(hub_id("a/b:c:d"), None);
        assert_eq!(hub_id("-/x"), None);
    }
}
