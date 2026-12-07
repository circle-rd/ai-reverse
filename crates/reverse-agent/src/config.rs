//! Typed agent configuration.

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::time::Duration;

use reverse_core::config::{BaseUrl, ConfigError, Env};
use reverse_core::host_identity::{HostId, HostName};
use reverse_core::ids::ModelName;
use reverse_core::secret::SecretString;
use reverse_core::wire::ModelTag;

use crate::node::{AuthSettings, NodeConfig};
const DEFAULT_MAX_REQUEST_BYTES: usize = 64 * 1024 * 1024;
const DEFAULT_CREDENTIAL_FILE: &str = "/var/lib/reverse-agent/credential";
const DEFAULT_HF_URL: &str = "https://huggingface.co";

/// Everything the agent needs, validated at startup.
#[derive(Debug)]
pub struct Config {
    /// Application-specific pseudonym derived from the host machine id.
    pub host_id: Option<HostId>,
    /// Operator-declared hostname, for the owner's inventory only.
    pub hostname: Option<HostName>,
    /// Where to dial the tunnel.
    pub relay: BaseUrl,
    /// Identity provider that issues the agent's access tokens (CIRCLE auth-service).
    pub auth_issuer: BaseUrl,
    /// OAuth client registered for this agent.
    pub auth_client_id: String,
    /// Audience requested for the token: the relay's public URL.
    pub auth_resource: BaseUrl,
    /// Space-separated scopes requested at authorization.
    pub auth_scope: String,
    /// Where the refresh token and agent id are kept.
    pub credential_file: PathBuf,
    /// The local OpenAI-compatible engine.
    pub upstream: BaseUrl,
    /// Bearer key the engine requires, if any.
    pub upstream_api_key: Option<SecretString>,
    /// Interval between polls of the engine's model list.
    pub models_poll: Duration,
    /// First reconnect delay.
    pub reconnect_min: Duration,
    /// Reconnect delay ceiling.
    pub reconnect_max: Duration,
    /// Bound on TCP connect and on the tunnel upgrade.
    pub connect_timeout: Duration,
    /// How long the engine may take to start answering a request.
    pub upstream_headers_timeout: Duration,
    /// How long a body may stall in either direction.
    pub idle_timeout: Duration,
    /// Largest request body accepted from the relay.
    pub max_request_bytes: usize,
    /// Models to announce even though the engine's `/v1/models` omits them.
    pub extra_models: Vec<ModelName>,
    /// Operator-declared capability tags, replacing inference for the named models.
    pub model_tags: BTreeMap<ModelName, Vec<ModelTag>>,
    /// Hugging Face hub origin used to classify models.
    pub hf_url: BaseUrl,
    /// Token for gated or private repositories on the hub.
    pub hf_token: Option<SecretString>,
    /// Bound on one metadata lookup.
    pub hf_timeout: Duration,
    /// Whether the hub is consulted at all; `off` keeps model ids on the box.
    pub hf_enabled: bool,
    /// Concurrent requests the engine accepts, when it does not report it itself.
    pub max_slots: Option<i32>,
    /// Whether to time one short generation once the engine is up.
    pub benchmark: bool,
    /// Interval between samples of the engine, host and GPU load.
    pub status_poll: Duration,
}

impl Config {
    /// Reads and validates the configuration.
    pub fn from_env<F: Fn(&str) -> Option<String>>(env: &Env<F>) -> Result<Self, ConfigError> {
        let relay = BaseUrl::parse("AGENT_RELAY_URL", &env.required("AGENT_RELAY_URL")?)?;
        let upstream = BaseUrl::parse("AGENT_UPSTREAM_URL", &env.required("AGENT_UPSTREAM_URL")?)?;

        let insecure = env.flag("AGENT_INSECURE_TRANSPORT")?;
        for (key, url) in [
            ("AGENT_RELAY_URL", &relay),
            ("AGENT_UPSTREAM_URL", &upstream),
        ] {
            let tls = url.scheme() == &http::uri::Scheme::HTTPS;
            if key == "AGENT_UPSTREAM_URL" && tls {
                return Err(ConfigError::invalid(
                    key,
                    "TLS to the local engine is not supported, use http",
                ));
            }
            if !tls && !url.is_loopback() && !insecure {
                return Err(ConfigError::invalid(
                    key,
                    "plain-text transport to a non-loopback host requires AGENT_INSECURE_TRANSPORT=true",
                ));
            }
        }

        let auth_issuer = BaseUrl::parse("AGENT_AUTH_ISSUER", &env.required("AGENT_AUTH_ISSUER")?)?;
        if auth_issuer.scheme() != &http::uri::Scheme::HTTPS
            && !auth_issuer.is_loopback()
            && !insecure
        {
            return Err(ConfigError::invalid(
                "AGENT_AUTH_ISSUER",
                "plain-text transport to a non-loopback host requires AGENT_INSECURE_TRANSPORT=true",
            ));
        }
        let auth_client_id = env.required("AGENT_AUTH_CLIENT_ID")?;
        if auth_client_id.is_empty()
            || auth_client_id.len() > 128
            || !auth_client_id.bytes().all(|b| b.is_ascii_graphic())
        {
            return Err(ConfigError::invalid(
                "AGENT_AUTH_CLIENT_ID",
                "expected 1 to 128 printable ASCII characters",
            ));
        }
        let auth_resource = BaseUrl::parse(
            "AGENT_AUTH_RESOURCE",
            &env.optional("AGENT_AUTH_RESOURCE")?
                .unwrap_or_else(|| relay.origin()),
        )?;
        let auth_scope = env
            .optional("AGENT_AUTH_SCOPE")?
            .unwrap_or_else(|| "openid profile offline_access tunnel:serve".to_owned());
        if auth_scope.is_empty()
            || !auth_scope
                .bytes()
                .all(|b| b == b' ' || b.is_ascii_graphic())
        {
            return Err(ConfigError::invalid(
                "AGENT_AUTH_SCOPE",
                "expected space-separated scope tokens",
            ));
        }

        let reconnect_min = env.duration_secs("AGENT_RECONNECT_MIN_SECS", 1)?;
        let reconnect_max = env.duration_secs("AGENT_RECONNECT_MAX_SECS", 30)?;
        if reconnect_min > reconnect_max {
            return Err(ConfigError::invalid(
                "AGENT_RECONNECT_MIN_SECS",
                "must not exceed AGENT_RECONNECT_MAX_SECS",
            ));
        }

        let hf_enabled = match env.optional("AGENT_HF_METADATA")?.as_deref() {
            None | Some("true") => true,
            Some("false") => false,
            Some(_) => {
                return Err(ConfigError::invalid(
                    "AGENT_HF_METADATA",
                    "expected true/false",
                ));
            }
        };
        let hf_url = BaseUrl::parse(
            "AGENT_HF_URL",
            &env.optional("AGENT_HF_URL")?
                .unwrap_or_else(|| DEFAULT_HF_URL.to_owned()),
        )?;
        if hf_url.scheme() != &http::uri::Scheme::HTTPS && !hf_url.is_loopback() {
            return Err(ConfigError::invalid(
                "AGENT_HF_URL",
                "must use https unless it points at a loopback address",
            ));
        }

        let benchmark = match env.optional("AGENT_BENCHMARK")?.as_deref() {
            None | Some("true") => true,
            Some("false") => false,
            Some(_) => {
                return Err(ConfigError::invalid(
                    "AGENT_BENCHMARK",
                    "expected true/false",
                ));
            }
        };
        let max_slots = match env.optional("AGENT_MAX_SLOTS")? {
            None => None,
            Some(raw) => Some(
                raw.parse::<i32>()
                    .ok()
                    .filter(|slots| *slots > 0)
                    .ok_or_else(|| {
                        ConfigError::invalid("AGENT_MAX_SLOTS", "expected a positive integer")
                    })?,
            ),
        };

        Ok(Self {
            host_id: env
                .secret("AGENT_MACHINE_ID")?
                .map(|value| {
                    HostId::from_machine_id(value.expose())
                        .map_err(|error| ConfigError::invalid("AGENT_MACHINE_ID", error))
                })
                .transpose()?,
            hostname: env
                .optional("AGENT_HOSTNAME")?
                .map(|value| {
                    HostName::try_from(value)
                        .map_err(|error| ConfigError::invalid("AGENT_HOSTNAME", error))
                })
                .transpose()?,
            relay,
            auth_issuer,
            auth_client_id,
            auth_resource,
            auth_scope,
            credential_file: PathBuf::from(
                env.optional("AGENT_CREDENTIAL_FILE")?
                    .unwrap_or_else(|| DEFAULT_CREDENTIAL_FILE.to_owned()),
            ),
            upstream,
            upstream_api_key: env.secret("AGENT_UPSTREAM_API_KEY")?,
            models_poll: env.duration_secs("AGENT_MODELS_POLL_SECS", 5)?,
            reconnect_min,
            reconnect_max,
            connect_timeout: env.duration_secs("AGENT_CONNECT_TIMEOUT_SECS", 5)?,
            upstream_headers_timeout: env
                .duration_secs("AGENT_UPSTREAM_HEADERS_TIMEOUT_SECS", 900)?,
            idle_timeout: env.duration_secs("AGENT_IDLE_TIMEOUT_SECS", 600)?,
            max_request_bytes: env.bytes("AGENT_MAX_REQUEST_BYTES", DEFAULT_MAX_REQUEST_BYTES)?,
            extra_models: parse_extra_models(env)?,
            model_tags: parse_model_tags(env)?,
            hf_url,
            hf_token: env.secret("AGENT_HF_TOKEN")?,
            hf_timeout: env.duration_secs("AGENT_HF_TIMEOUT_SECS", 5)?,
            hf_enabled,
            max_slots,
            benchmark,
            status_poll: env.duration_secs("AGENT_STATUS_POLL_SECS", 5)?,
        })
    }
}

impl Config {
    /// The subset a tunnel node needs, so another node binary can reuse the
    /// device flow and connection loop without the agent's engine settings.
    #[must_use]
    pub fn node(&self) -> NodeConfig {
        NodeConfig {
            relay: self.relay.clone(),
            auth: AuthSettings {
                issuer: self.auth_issuer.clone(),
                client_id: self.auth_client_id.clone(),
                resource: self.auth_resource.clone(),
                scope: self.auth_scope.clone(),
                credential_file: self.credential_file.clone(),
                label: "reverse-agent".to_owned(),
            },
            connect_timeout: self.connect_timeout,
            reconnect_min: self.reconnect_min,
            reconnect_max: self.reconnect_max,
        }
    }
}

/// Reads `AGENT_EXTRA_MODELS`: comma-separated model ids announced in addition to discovery.
fn parse_extra_models<F: Fn(&str) -> Option<String>>(
    env: &Env<F>,
) -> Result<Vec<ModelName>, ConfigError> {
    const KEY: &str = "AGENT_EXTRA_MODELS";
    let Some(raw) = env.optional(KEY)? else {
        return Ok(Vec::new());
    };
    let mut models = Vec::new();
    for part in raw.split(',') {
        let id = part.trim();
        if id.is_empty() {
            return Err(ConfigError::invalid(KEY, "empty model id"));
        }
        let name =
            ModelName::parse(id).map_err(|error| ConfigError::invalid(KEY, error.to_string()))?;
        if models.contains(&name) {
            return Err(ConfigError::invalid(KEY, "duplicate model id"));
        }
        models.push(name);
    }
    Ok(models)
}

/// Reads `AGENT_MODEL_TAGS`: `model=tag[,tag][;model=tag...]`, validated at startup.
fn parse_model_tags<F: Fn(&str) -> Option<String>>(
    env: &Env<F>,
) -> Result<BTreeMap<ModelName, Vec<ModelTag>>, ConfigError> {
    const KEY: &str = "AGENT_MODEL_TAGS";
    let Some(raw) = env.optional(KEY)? else {
        return Ok(BTreeMap::new());
    };
    let mut map = BTreeMap::new();
    for entry in raw.split(';') {
        let entry = entry.trim();
        if entry.is_empty() {
            return Err(ConfigError::invalid(KEY, "empty entry"));
        }
        let Some((id, tags)) = entry.split_once('=') else {
            return Err(ConfigError::invalid(KEY, "expected model=tag[,tag]"));
        };
        let name = ModelName::parse(id.trim())
            .map_err(|error| ConfigError::invalid(KEY, error.to_string()))?;
        let mut parsed = Vec::new();
        for tag in tags.split(',') {
            let tag = tag.trim();
            if tag.is_empty() {
                return Err(ConfigError::invalid(KEY, "empty tag"));
            }
            let tag = ModelTag::parse(tag)
                .ok_or_else(|| ConfigError::invalid(KEY, format!("unknown tag {tag}")))?;
            if !parsed.contains(&tag) {
                parsed.push(tag);
            }
        }
        parsed.sort();
        if map.insert(name, parsed).is_some() {
            return Err(ConfigError::invalid(KEY, "duplicate model id"));
        }
    }
    Ok(map)
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use super::*;

    fn load(pairs: &[(&str, &str)]) -> Result<Config, ConfigError> {
        let map: HashMap<String, String> = pairs
            .iter()
            .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
            .collect();
        Config::from_env(&Env::new(move |key| map.get(key).cloned()))
    }

    const BASE: [(&str, &str); 4] = [
        ("AGENT_RELAY_URL", "http://127.0.0.1:8443"),
        ("AGENT_UPSTREAM_URL", "http://127.0.0.1:30001"),
        ("AGENT_AUTH_ISSUER", "http://127.0.0.1:9000"),
        ("AGENT_AUTH_CLIENT_ID", "reverse-agent"),
    ];

    fn with(extra: &[(&'static str, &'static str)]) -> Vec<(&'static str, &'static str)> {
        let mut all = BASE.to_vec();
        all.extend_from_slice(extra);
        all
    }

    #[test]
    fn loads_a_minimal_loopback_setup() {
        let cfg = load(&BASE).unwrap();
        assert!(cfg.upstream_api_key.is_none());
        assert_eq!(cfg.auth_client_id, "reverse-agent");
        assert_eq!(cfg.auth_resource.origin(), "http://127.0.0.1:8443");
        assert_eq!(cfg.auth_scope, "openid profile offline_access tunnel:serve");
    }

    #[test]
    fn the_audience_can_be_overridden_and_the_client_id_is_validated() {
        let cfg = load(&with(&[(
            "AGENT_AUTH_RESOURCE",
            "https://relay.example.com",
        )]))
        .unwrap();
        assert_eq!(cfg.auth_resource.origin(), "https://relay.example.com");
        assert!(load(&with(&[("AGENT_AUTH_CLIENT_ID", "bad id")])).is_err());
    }

    #[test]
    fn the_relay_url_is_required() {
        assert!(load(&BASE[1..]).is_err());
    }

    #[test]
    fn plain_text_to_a_remote_relay_needs_an_explicit_flag() {
        let mut pairs = vec![
            BASE[1],
            BASE[2],
            BASE[3],
            ("AGENT_RELAY_URL", "http://relay.lan:8443"),
        ];
        assert!(load(&pairs).is_err());
        pairs.push(("AGENT_INSECURE_TRANSPORT", "true"));
        assert!(load(&pairs).is_ok());
    }

    #[test]
    fn tls_is_accepted_for_the_relay_but_not_the_engine() {
        let relay = [
            BASE[1],
            BASE[2],
            BASE[3],
            ("AGENT_RELAY_URL", "https://broker.example.com"),
        ];
        assert!(load(&relay).is_ok());
        let engine = [
            BASE[0],
            BASE[2],
            BASE[3],
            ("AGENT_UPSTREAM_URL", "https://127.0.0.1:30001"),
        ];
        assert!(load(&engine).is_err());
    }

    #[test]
    fn reconnect_bounds_are_ordered() {
        let pairs = with(&[
            ("AGENT_RECONNECT_MIN_SECS", "60"),
            ("AGENT_RECONNECT_MAX_SECS", "30"),
        ]);
        assert!(load(&pairs).is_err());
    }

    #[test]
    fn upstream_key_comes_from_the_environment_or_a_file() {
        let cfg = load(&with(&[("AGENT_UPSTREAM_API_KEY", "k")])).unwrap();
        assert_eq!(cfg.upstream_api_key.unwrap().expose(), "k");
    }

    #[test]
    fn host_identity_is_optional_and_invalid_values_are_rejected() {
        let cfg = load(&BASE).unwrap();
        assert!(cfg.host_id.is_none());
        assert!(cfg.hostname.is_none());
        let cfg = load(&with(&[
            ("AGENT_MACHINE_ID", "0123456789abcdef0123456789abcdef"),
            ("AGENT_HOSTNAME", "test-machine"),
        ]))
        .unwrap();
        assert!(cfg.host_id.is_some());
        assert!(cfg.hostname.is_some());
        assert!(load(&with(&[("AGENT_MACHINE_ID", "invalid")])).is_err());
        assert!(load(&with(&[("AGENT_HOSTNAME", "192.0.2.1")])).is_err());
    }

    #[test]
    fn machine_id_file_is_read_and_missing_files_are_rejected() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("machine-id");
        std::fs::write(&file, "0123456789abcdef0123456789abcdef\n").unwrap();
        let path = file.to_str().unwrap();
        let mut pairs = BASE.to_vec();
        pairs.push(("AGENT_MACHINE_ID_FILE", path));
        let cfg = load(&pairs).unwrap();
        assert_eq!(
            cfg.host_id,
            Some(HostId::from_machine_id("0123456789abcdef0123456789abcdef").unwrap())
        );
        std::fs::remove_file(&file).unwrap();
        assert!(load(&pairs).is_err());
    }

    #[test]
    fn extra_models_and_tags_are_parsed_and_sorted() {
        let cfg = load(&with(&[
            ("AGENT_EXTRA_MODELS", "perplexity-ai/pplx-embed-v1-0.6b"),
            ("AGENT_MODEL_TAGS", "qwen3.8-flash-next=tools,text"),
        ]))
        .unwrap();
        assert_eq!(cfg.extra_models.len(), 1);
        assert_eq!(
            cfg.extra_models[0].as_str(),
            "perplexity-ai/pplx-embed-v1-0.6b"
        );
        let key = ModelName::parse("qwen3.8-flash-next").unwrap();
        assert_eq!(
            cfg.model_tags.get(&key),
            Some(&vec![ModelTag::Text, ModelTag::Tools])
        );
    }

    #[test]
    fn invalid_model_declarations_are_rejected() {
        assert!(load(&with(&[("AGENT_MODEL_TAGS", "m=embeddings")])).is_err());
        assert!(load(&with(&[("AGENT_MODEL_TAGS", "m=text;m=text")])).is_err());
        assert!(load(&with(&[("AGENT_MODEL_TAGS", "m")])).is_err());
        assert!(load(&with(&[("AGENT_EXTRA_MODELS", "a,a")])).is_err());
        assert!(load(&with(&[("AGENT_EXTRA_MODELS", "/bad")])).is_err());
    }

    #[test]
    fn the_hub_is_enabled_by_default_and_can_be_disabled() {
        assert!(load(&BASE).unwrap().hf_enabled);
        assert!(
            !load(&with(&[("AGENT_HF_METADATA", "false")]))
                .unwrap()
                .hf_enabled
        );
        assert!(
            load(&with(&[("AGENT_HF_METADATA", "true")]))
                .unwrap()
                .hf_enabled
        );
        assert!(load(&with(&[("AGENT_HF_METADATA", "maybe")])).is_err());
        assert!(load(&with(&[("AGENT_HF_METADATA", "on")])).is_err());
        assert!(load(&with(&[("AGENT_HF_METADATA", "off")])).is_err());
        assert_eq!(
            load(&BASE).unwrap().hf_url.origin(),
            "https://huggingface.co"
        );
    }

    #[test]
    fn the_hub_origin_must_be_https_unless_loopback() {
        assert!(load(&with(&[("AGENT_HF_URL", "http://huggingface.co")])).is_err());
        assert!(load(&with(&[("AGENT_HF_URL", "http://127.0.0.1:9")])).is_ok());
    }

    #[test]
    fn the_hub_token_reads_the_file_form() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("hf");
        std::fs::write(&path, "hf_secret\n").unwrap();
        let mut map: HashMap<String, String> = BASE
            .iter()
            .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
            .collect();
        map.insert(
            "AGENT_HF_TOKEN_FILE".to_owned(),
            path.to_str().unwrap().to_owned(),
        );
        let cfg = Config::from_env(&Env::new(move |key| map.get(key).cloned())).unwrap();
        assert_eq!(cfg.hf_token.unwrap().expose(), "hf_secret");
    }
}
