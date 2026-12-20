//! Typed GPU node configuration, validated at startup.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::str::FromStr;
use std::time::Duration;

use reverse_agent::node::{AuthSettings, NodeConfig};
use reverse_core::config::{BaseUrl, ConfigError, Env};
use reverse_core::host_identity::{HostId, HostName};
use reverse_core::wire::{GPU_MAX_ARGS_BYTES, PythonVersion, valid_resource_name};

const DEFAULT_MAX_JOBS: u32 = 2;
const DEFAULT_MAX_CODE_BYTES: usize = 4 * 1024 * 1024;
/// Base64 expands 3 bytes into 4; plus the code and a small envelope margin.
const DEFAULT_MAX_JOB_BYTES: usize =
    GPU_MAX_ARGS_BYTES.div_ceil(3) * 4 + DEFAULT_MAX_CODE_BYTES + 64 * 1024;
const DEFAULT_MAX_TIMEOUT_SECS: u64 = 3600;
const DEFAULT_CREDENTIAL_FILE: &str = "/var/lib/reverse-gpu/credential";
const DEFAULT_MEMORY_MB: u64 = 16384;
const DEFAULT_CPUS: u32 = 8;
const DEFAULT_PIDS: u64 = 2048;
const DEFAULT_TMPFS_MB: u64 = 8192;
const DEFAULT_SCOPE: &str = "openid profile offline_access gpu:serve";

/// Which sandbox runtime starts the job containers.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RuntimeKind {
    /// Rootless Podman through the `podman` CLI.
    Podman,
    /// In-process fake used by tests and dry runs.
    Fake,
}

/// Everything the GPU node needs, validated at startup.
#[derive(Debug)]
pub struct GpuConfig {
    /// Node name; the relay maps it to the `gpu://u-<user>/<name>` resource.
    pub resource_name: String,
    /// Concurrent jobs accepted.
    pub max_jobs: u32,
    /// Sandbox images by Python runtime, each pinned by digest.
    pub images: BTreeMap<PythonVersion, String>,
    /// Runtime used when a job does not request one.
    pub default_python: PythonVersion,
    /// Device indexes the node offers.
    pub allowed_indexes: Vec<u32>,
    /// Sandbox runtime.
    pub runtime: RuntimeKind,
    /// Largest job body accepted.
    pub max_job_bytes: usize,
    /// Largest function source accepted.
    pub max_code_bytes: usize,
    /// Hard ceiling on `timeoutSecs`.
    pub max_timeout: Duration,
    /// Container memory ceiling in MiB.
    pub memory_mb: u64,
    /// Container CPU ceiling.
    pub cpus: u32,
    /// Container process ceiling.
    pub pids: u64,
    /// Container writable tmpfs size in MiB.
    pub tmpfs_mb: u64,
    /// Device flow and tunnel settings.
    pub node: NodeConfig,
    /// Owner-scoped host pseudonym, reported only in the private inventory.
    pub host_id: Option<HostId>,
    /// Operator-declared local hostname, reported only in the private inventory.
    pub hostname: Option<HostName>,
}

impl GpuConfig {
    /// Reads and validates the configuration.
    pub fn from_env<F: Fn(&str) -> Option<String>>(env: &Env<F>) -> Result<Self, ConfigError> {
        let relay = BaseUrl::parse("GPU_RELAY_URL", &env.required("GPU_RELAY_URL")?)?;
        let insecure = env.flag("GPU_INSECURE_TRANSPORT")?;
        let issuer = BaseUrl::parse("GPU_AUTH_ISSUER", &env.required("GPU_AUTH_ISSUER")?)?;
        for (key, url) in [("GPU_RELAY_URL", &relay), ("GPU_AUTH_ISSUER", &issuer)] {
            if url.scheme() != &http::uri::Scheme::HTTPS && !url.is_loopback() && !insecure {
                return Err(ConfigError::invalid(
                    key,
                    "plain-text transport to a non-loopback host requires GPU_INSECURE_TRANSPORT=true",
                ));
            }
        }

        let credential_file = PathBuf::from(
            env.optional("GPU_CREDENTIAL_FILE")?
                .unwrap_or_else(|| DEFAULT_CREDENTIAL_FILE.to_owned()),
        );
        let resource_name = match env.optional("GPU_NAME")? {
            Some(raw) => {
                let name = raw.trim().to_ascii_lowercase();
                if !valid_resource_name(&name) {
                    return Err(ConfigError::invalid(
                        "GPU_NAME",
                        "expected 1 to 63 lowercase letters, digits or dashes, starting with a letter or digit",
                    ));
                }
                name
            }
            None => stable_resource_name(&credential_file)?,
        };

        let client_id = env
            .optional("GPU_AUTH_CLIENT_ID")?
            .unwrap_or_else(|| "reverse-agent".to_owned());
        if client_id.is_empty()
            || client_id.len() > 128
            || !client_id.bytes().all(|b| b.is_ascii_graphic())
        {
            return Err(ConfigError::invalid(
                "GPU_AUTH_CLIENT_ID",
                "expected 1 to 128 printable ASCII characters",
            ));
        }
        let resource = BaseUrl::parse(
            "GPU_AUTH_RESOURCE",
            &env.optional("GPU_AUTH_RESOURCE")?
                .unwrap_or_else(|| relay.origin()),
        )?;
        let scope = env
            .optional("GPU_AUTH_SCOPE")?
            .unwrap_or_else(|| DEFAULT_SCOPE.to_owned());
        let tokens: Vec<&str> = scope.split_ascii_whitespace().collect();
        if tokens.is_empty() || scope.bytes().any(|b| !(b == b' ' || b.is_ascii_graphic())) {
            return Err(ConfigError::invalid(
                "GPU_AUTH_SCOPE",
                "expected space-separated scope tokens",
            ));
        }
        if !tokens.contains(&"gpu:serve") {
            return Err(ConfigError::invalid(
                "GPU_AUTH_SCOPE",
                "the scope list must contain gpu:serve for the GPU tunnel",
            ));
        }
        if tokens.contains(&"tunnel:serve") {
            return Err(ConfigError::invalid(
                "GPU_AUTH_SCOPE",
                "the scope list must not contain tunnel:serve; GPU nodes serve their own tunnel only",
            ));
        }

        let max_jobs = env
            .optional("GPU_MAX_JOBS")?
            .map(|raw| raw.parse::<u32>())
            .transpose()
            .map_err(|_| ConfigError::invalid("GPU_MAX_JOBS", "expected a positive integer"))?
            .unwrap_or(DEFAULT_MAX_JOBS);
        if max_jobs == 0 || max_jobs > 64 {
            return Err(ConfigError::invalid(
                "GPU_MAX_JOBS",
                "must be between 1 and 64",
            ));
        }

        let (images, default_python) =
            match (env.optional("GPU_IMAGES")?, env.optional("GPU_IMAGE")?) {
                (Some(raw), _) => {
                    let images = parse_images(&raw)?;
                    let default = match env.optional("GPU_DEFAULT_PYTHON")? {
                        Some(raw) => parse_python_version("GPU_DEFAULT_PYTHON", &raw)?,
                        None => *images
                            .keys()
                            .next_back()
                            .expect("parse_images rejects an empty map"),
                    };
                    if !images.contains_key(&default) {
                        return Err(ConfigError::invalid(
                            "GPU_DEFAULT_PYTHON",
                            "the default runtime must be present in GPU_IMAGES",
                        ));
                    }
                    (images, default)
                }
                (None, Some(image)) => {
                    if !pinned_image(&image) {
                        return Err(ConfigError::invalid(
                            "GPU_IMAGE",
                            "must be pinned by digest (image@sha256:<64 hex>)",
                        ));
                    }
                    let default = match env.optional("GPU_DEFAULT_PYTHON")? {
                        Some(raw) => parse_python_version("GPU_DEFAULT_PYTHON", &raw)?,
                        None => PythonVersion::Py312,
                    };
                    if default != PythonVersion::Py312 {
                        return Err(ConfigError::invalid(
                            "GPU_DEFAULT_PYTHON",
                            "GPU_IMAGE always denotes the Python 3.12 image; use GPU_IMAGES",
                        ));
                    }
                    (BTreeMap::from([(PythonVersion::Py312, image)]), default)
                }
                (None, None) => {
                    return Err(ConfigError::invalid(
                        "GPU_IMAGES",
                        "GPU_IMAGES (or the legacy GPU_IMAGE) is required",
                    ));
                }
            };

        let allowed_indexes = parse_indexes(&env.required("GPU_ALLOWED_INDEXES")?)?;
        if allowed_indexes.len() > 64 {
            return Err(ConfigError::invalid(
                "GPU_ALLOWED_INDEXES",
                "at most 64 devices",
            ));
        }

        let runtime = match env.optional("GPU_RUNTIME")?.as_deref() {
            None | Some("podman") => RuntimeKind::Podman,
            Some("fake") => RuntimeKind::Fake,
            Some(_) => {
                return Err(ConfigError::invalid(
                    "GPU_RUNTIME",
                    "expected podman or fake",
                ));
            }
        };

        let reconnect_min = env.duration_secs("GPU_RECONNECT_MIN_SECS", 1)?;
        let reconnect_max = env.duration_secs("GPU_RECONNECT_MAX_SECS", 30)?;
        if reconnect_min > reconnect_max {
            return Err(ConfigError::invalid(
                "GPU_RECONNECT_MIN_SECS",
                "must not exceed GPU_RECONNECT_MAX_SECS",
            ));
        }
        let host_id = env
            .secret("GPU_MACHINE_ID")?
            .map(|value| {
                HostId::from_machine_id(value.expose())
                    .map_err(|error| ConfigError::invalid("GPU_MACHINE_ID", error))
            })
            .transpose()?;
        let hostname = env
            .optional("GPU_HOSTNAME")?
            .map(|value| {
                HostName::try_from(value)
                    .map_err(|error| ConfigError::invalid("GPU_HOSTNAME", error))
            })
            .transpose()?;

        let config = Self {
            resource_name,
            max_jobs,
            images,
            default_python,
            allowed_indexes,
            runtime,
            max_job_bytes: env.bytes("GPU_MAX_JOB_BYTES", DEFAULT_MAX_JOB_BYTES)?,
            max_code_bytes: env.bytes("GPU_MAX_CODE_BYTES", DEFAULT_MAX_CODE_BYTES)?,
            max_timeout: env.duration_secs("GPU_MAX_TIMEOUT_SECS", DEFAULT_MAX_TIMEOUT_SECS)?,
            memory_mb: env
                .optional("GPU_MEMORY_MB")?
                .map(|raw| raw.parse::<u64>())
                .transpose()
                .map_err(|_| ConfigError::invalid("GPU_MEMORY_MB", "expected a positive integer"))?
                .unwrap_or(DEFAULT_MEMORY_MB),
            cpus: env
                .optional("GPU_CPUS")?
                .map(|raw| raw.parse::<u32>())
                .transpose()
                .map_err(|_| ConfigError::invalid("GPU_CPUS", "expected a positive integer"))?
                .unwrap_or(DEFAULT_CPUS),
            pids: env
                .optional("GPU_PIDS")?
                .map(|raw| raw.parse::<u64>())
                .transpose()
                .map_err(|_| ConfigError::invalid("GPU_PIDS", "expected a positive integer"))?
                .unwrap_or(DEFAULT_PIDS),
            tmpfs_mb: env
                .optional("GPU_TMPFS_MB")?
                .map(|raw| raw.parse::<u64>())
                .transpose()
                .map_err(|_| ConfigError::invalid("GPU_TMPFS_MB", "expected a positive integer"))?
                .unwrap_or(DEFAULT_TMPFS_MB),
            node: NodeConfig {
                relay,
                auth: AuthSettings {
                    issuer,
                    client_id,
                    resource,
                    scope,
                    credential_file,
                    label: "reverse-gpu".to_owned(),
                },
                connect_timeout: env.duration_secs("GPU_CONNECT_TIMEOUT_SECS", 5)?,
                reconnect_min,
                reconnect_max,
            },
            host_id,
            hostname,
        };
        for (key, is_zero) in [
            ("GPU_MEMORY_MB", config.memory_mb == 0),
            ("GPU_CPUS", config.cpus == 0),
            ("GPU_PIDS", config.pids == 0),
            ("GPU_TMPFS_MB", config.tmpfs_mb == 0),
        ] {
            if is_zero {
                return Err(ConfigError::invalid(
                    key,
                    "container limits must be greater than zero",
                ));
            }
        }
        Ok(config)
    }
}

/// The node name, kept beside the credential so a restart keeps the same resource.
///
/// A name drawn at every start would publish a new `gpu://u-<user>/<name>` resource on each
/// restart, orphaning the leases and the owner settings of the previous one.
fn stable_resource_name(credential_file: &Path) -> Result<String, ConfigError> {
    let path = name_file(credential_file);
    match std::fs::read_to_string(&path) {
        Ok(raw) => {
            let name = raw.trim().to_ascii_lowercase();
            if !valid_resource_name(&name) {
                return Err(ConfigError::invalid(
                    "GPU_NAME",
                    format!(
                        "{} holds an invalid node name; remove it or set GPU_NAME",
                        path.display()
                    ),
                ));
            }
            return Ok(name);
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(error) => {
            return Err(ConfigError::invalid(
                "GPU_NAME",
                format!("cannot read {}: {error}", path.display()),
            ));
        }
    }
    let name = generate_resource_name()?;
    store_name(&path, &name)?;
    Ok(name)
}

/// The file the generated node name is kept in, next to the credential.
fn name_file(credential_file: &Path) -> PathBuf {
    let mut name = credential_file.as_os_str().to_owned();
    name.push(".name");
    PathBuf::from(name)
}

/// Stores the name readable by the owner only, atomically.
fn store_name(path: &Path, name: &str) -> Result<(), ConfigError> {
    use std::fs::OpenOptions;
    use std::io::Write;
    use std::os::unix::fs::OpenOptionsExt;

    let written = (|| -> std::io::Result<()> {
        if let Some(parent) = path.parent().filter(|p| !p.as_os_str().is_empty()) {
            std::fs::create_dir_all(parent)?;
        }
        // A name-specific temporary path: `with_extension` would land on the credential's
        // own `credential.tmp` and the two writers could destroy each other's file.
        let mut temporary = path.as_os_str().to_owned();
        temporary.push(".tmp");
        let tmp = PathBuf::from(temporary);
        let mut file = OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(true)
            .mode(0o600)
            .open(&tmp)?;
        file.write_all(name.as_bytes())?;
        file.sync_all()?;
        std::fs::rename(&tmp, path)
    })();
    written.map_err(|error| {
        ConfigError::invalid(
            "GPU_NAME",
            format!("cannot write {}: {error}", path.display()),
        )
    })
}

/// A fresh node name: `<hostname-slug>-<4 hex>`.
fn generate_resource_name() -> Result<String, ConfigError> {
    let host = std::fs::read_to_string("/proc/sys/kernel/hostname")
        .ok()
        .or_else(|| std::env::var("HOSTNAME").ok())
        .unwrap_or_default();
    let slug = slugify(&host);
    let slug = if slug.is_empty() {
        "node".to_owned()
    } else {
        slug
    };
    let mut random = [0_u8; 2];
    getrandom::fill(&mut random).map_err(|error| {
        ConfigError::invalid(
            "GPU_NAME",
            format!("cannot draw a random node name: {error}"),
        )
    })?;
    Ok(format!("{slug}-{:02x}{:02x}", random[0], random[1]))
}

fn slugify(raw: &str) -> String {
    let mut out = String::with_capacity(raw.len().min(32));
    let mut last_dash = true; // trim leading dashes
    for byte in raw.bytes().take(64) {
        let lower = byte.to_ascii_lowercase();
        if lower.is_ascii_alphanumeric() {
            out.push(char::from(lower));
            last_dash = false;
        } else if !last_dash {
            out.push('-');
            last_dash = true;
        }
        if out.len() >= 32 {
            break;
        }
    }
    while out.ends_with('-') {
        out.pop();
    }
    while out.len() > 32 {
        out.pop();
    }
    out
}

/// Whether `image` carries an immutable `@sha256:` digest.
#[must_use]
pub fn pinned_image(image: &str) -> bool {
    let Some((_, digest)) = image.rsplit_once("@sha256:") else {
        return false;
    };
    digest.len() == 64 && digest.bytes().all(|b| b.is_ascii_hexdigit())
}

fn parse_python_version(key: &str, raw: &str) -> Result<PythonVersion, ConfigError> {
    PythonVersion::from_str(raw.trim())
        .map_err(|()| ConfigError::invalid(key, "expected one of 3.12, 3.13 or 3.14"))
}

fn parse_images(raw: &str) -> Result<BTreeMap<PythonVersion, String>, ConfigError> {
    let mut images = BTreeMap::new();
    for entry in raw.split(',') {
        let entry = entry.trim();
        let Some((version, image)) = entry.split_once('=') else {
            return Err(ConfigError::invalid(
                "GPU_IMAGES",
                "expected comma-separated VERSION=IMAGE entries",
            ));
        };
        let version = parse_python_version("GPU_IMAGES", version)?;
        let image = image.trim();
        if image.is_empty() || !pinned_image(image) {
            return Err(ConfigError::invalid(
                "GPU_IMAGES",
                "every image must be pinned by digest (image@sha256:<64 hex>)",
            ));
        }
        if images.insert(version, image.to_owned()).is_some() {
            return Err(ConfigError::invalid(
                "GPU_IMAGES",
                "duplicate Python runtime",
            ));
        }
    }
    if images.is_empty() {
        return Err(ConfigError::invalid(
            "GPU_IMAGES",
            "at least one VERSION=IMAGE entry is required",
        ));
    }
    Ok(images)
}

fn parse_indexes(raw: &str) -> Result<Vec<u32>, ConfigError> {
    let mut indexes = Vec::new();
    for part in raw.split(',') {
        let index = part
            .trim()
            .parse::<u32>()
            .map_err(|_| ConfigError::invalid("GPU_ALLOWED_INDEXES", "expected integers"))?;
        if indexes.contains(&index) {
            return Err(ConfigError::invalid(
                "GPU_ALLOWED_INDEXES",
                "duplicate index",
            ));
        }
        indexes.push(index);
    }
    indexes.sort_unstable();
    Ok(indexes)
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use super::*;

    const BASE: [(&str, &str); 5] = [
        ("GPU_RELAY_URL", "http://127.0.0.1:8443"),
        ("GPU_AUTH_ISSUER", "http://127.0.0.1:9000"),
        ("GPU_NAME", "rig-a"),
        (
            "GPU_IMAGE",
            "ghcr.io/circle-rd/jupyverse-gpu@sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
        ),
        ("GPU_ALLOWED_INDEXES", "0"),
    ];

    fn load(extra: &[(&str, &str)]) -> Result<GpuConfig, ConfigError> {
        let map: HashMap<String, String> = BASE
            .iter()
            .chain(extra.iter())
            .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
            .collect();
        GpuConfig::from_env(&Env::new(move |key| map.get(key).cloned()))
    }

    #[test]
    fn loads_a_minimal_loopback_setup() {
        let cfg = load(&[]).unwrap();
        assert_eq!(cfg.resource_name, "rig-a");
        assert_eq!(cfg.node.auth.scope, DEFAULT_SCOPE);
        assert_eq!(cfg.node.auth.label, "reverse-gpu");
        assert_eq!(cfg.allowed_indexes, vec![0]);
        assert_eq!(cfg.max_jobs, DEFAULT_MAX_JOBS);
        assert_eq!(cfg.runtime, RuntimeKind::Podman);
    }

    #[test]
    fn the_owner_identity_is_optional_and_validated() {
        let cfg = load(&[]).unwrap();
        assert!(cfg.host_id.is_none());
        assert!(cfg.hostname.is_none());
        let cfg = load(&[
            ("GPU_MACHINE_ID", "0123456789abcdef0123456789abcdef"),
            ("GPU_HOSTNAME", "rig-a-local"),
        ])
        .unwrap();
        assert!(cfg.host_id.is_some());
        assert_eq!(
            cfg.hostname.map(String::from).as_deref(),
            Some("rig-a-local")
        );
        assert!(load(&[("GPU_MACHINE_ID", "nope")]).is_err());
        assert!(load(&[("GPU_HOSTNAME", "192.0.2.10")]).is_err());
        assert!(load(&[("GPU_HOSTNAME", "node.example.com")]).is_err());
    }

    #[test]
    fn the_resource_name_matches_the_resource_name_grammar() {
        assert!(valid_resource_name("rig"));
        assert!(valid_resource_name("r1"));
        for bad in ["", "-rig", "Rig", "r_ig", "rig/a", &"a".repeat(64)] {
            assert!(!valid_resource_name(bad), "{bad}");
        }
        assert!(load(&[("GPU_NAME", "rig-1")]).is_ok());
        assert!(load(&[("GPU_NAME", "Rig_1")]).is_err());
    }

    #[test]
    fn a_generated_resource_name_is_unique_and_valid() {
        let a = generate_resource_name().unwrap();
        let b = generate_resource_name().unwrap();
        assert_ne!(a, b);
        assert!(valid_resource_name(&a), "{a}");
    }

    fn state_dir(tag: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!("reverse-gpu-{tag}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        dir
    }

    #[test]
    fn a_generated_resource_name_survives_a_restart() {
        let dir = state_dir("name");
        let credential = dir.join("credential");
        let first = stable_resource_name(&credential).expect("name");
        let second = stable_resource_name(&credential).expect("name");
        assert_eq!(first, second);
        assert_eq!(
            std::fs::read_to_string(name_file(&credential)).expect("stored"),
            first
        );
        assert!(
            !credential.with_extension("tmp").exists(),
            "the credential's own temporary file must stay untouched"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn a_corrupt_name_file_is_refused() {
        let dir = state_dir("corrupt");
        std::fs::create_dir_all(&dir).expect("dir");
        let credential = dir.join("credential");
        std::fs::write(name_file(&credential), "Rig_1").expect("write");
        assert!(stable_resource_name(&credential).is_err());
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn a_node_without_gpu_name_keeps_the_name_it_generated() {
        let dir = state_dir("config");
        let credential = dir.join("credential");
        let load_without_name = || {
            let map: HashMap<String, String> = BASE
                .iter()
                .filter(|(key, _)| *key != "GPU_NAME")
                .chain(std::iter::once(&(
                    "GPU_CREDENTIAL_FILE",
                    credential.to_str().expect("path"),
                )))
                .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
                .collect();
            GpuConfig::from_env(&Env::new(move |key| map.get(key).cloned())).expect("config")
        };
        let first = load_without_name();
        let second = load_without_name();
        assert!(valid_resource_name(&first.resource_name));
        assert_eq!(first.resource_name, second.resource_name);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn the_image_must_be_pinned_by_digest() {
        assert!(!pinned_image("ghcr.io/x/y:latest"));
        assert!(!pinned_image("ghcr.io/x/y@sha256:short"));
        assert!(pinned_image(BASE[3].1));
        assert!(load(&[("GPU_IMAGE", "ghcr.io/x/y:latest")]).is_err());
    }

    #[test]
    fn python_images_are_a_map_and_default_to_the_highest() {
        let images = "3.12=ghcr.io/x/py312@sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa,3.14=ghcr.io/x/py314@sha256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
        let cfg = load(&[("GPU_IMAGES", images)]).unwrap();
        assert_eq!(cfg.images.len(), 2);
        assert_eq!(cfg.default_python, PythonVersion::Py314);
        assert_eq!(
            cfg.images.get(&PythonVersion::Py312).map(String::as_str),
            Some(
                "ghcr.io/x/py312@sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
            )
        );
        assert!(load(&[("GPU_IMAGES", images), ("GPU_DEFAULT_PYTHON", "3.12"),]).is_ok());
        assert!(load(&[("GPU_IMAGES", images), ("GPU_DEFAULT_PYTHON", "3.13"),]).is_err());
        assert!(load(&[("GPU_IMAGES", "3.13=ghcr.io/x/y:latest")]).is_err());
        assert!(load(&[("GPU_IMAGES", "3.99=ghcr.io/x/y@sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa")]).is_err());
        assert!(load(&[("GPU_IMAGES", "3.14=ghcr.io/x/y@sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa,3.14=ghcr.io/x/z@sha256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb")]).is_err());
    }

    #[test]
    fn indexes_are_unique_and_sorted() {
        let cfg = load(&[("GPU_ALLOWED_INDEXES", "2,0,1")]).unwrap();
        assert_eq!(cfg.allowed_indexes, vec![0, 1, 2]);
        assert!(load(&[("GPU_ALLOWED_INDEXES", "0,0")]).is_err());
        assert!(load(&[("GPU_ALLOWED_INDEXES", "x")]).is_err());
    }

    #[test]
    fn limits_are_bounded() {
        assert!(load(&[("GPU_MAX_JOBS", "0")]).is_err());
        assert!(load(&[("GPU_MAX_JOBS", "65")]).is_err());
        assert!(load(&[("GPU_MAX_TIMEOUT_SECS", "0")]).is_err());
    }

    #[test]
    fn plain_text_to_a_remote_host_needs_the_flag() {
        assert!(load(&[("GPU_RELAY_URL", "http://relay.lan:8443")]).is_err());
        assert!(
            load(&[
                ("GPU_RELAY_URL", "http://relay.lan:8443"),
                ("GPU_INSECURE_TRANSPORT", "true"),
            ])
            .is_ok()
        );
    }

    #[test]
    fn the_runtime_is_explicit() {
        assert_eq!(
            load(&[("GPU_RUNTIME", "fake")]).unwrap().runtime,
            RuntimeKind::Fake
        );
        assert!(load(&[("GPU_RUNTIME", "docker")]).is_err());
    }
}
