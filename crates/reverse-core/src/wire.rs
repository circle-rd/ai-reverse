//! Wire contract between the agent and the relay.

use std::fmt;
use std::str::FromStr;

use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use serde::{Deserialize, Serialize};
use thiserror::Error;

use crate::host_identity::{HostId, HostName};
use crate::status::AgentStatus;

/// Protocol token of the HTTP/1.1 upgrade; after it the relay is the HTTP/2 client.
pub const TUNNEL_PROTOCOL: &str = "reverse-h2/1";

/// Path the agent dials to open a tunnel.
pub const TUNNEL_PATH: &str = "/tunnel";

/// Header of the upgrade request naming the agent instance (`AgentId`).
pub const AGENT_ID_HEADER: &str = "x-agent-id";

/// Path the relay polls through the tunnel to learn which models are served.
pub const AGENT_MODELS_PATH: &str = "/_agent/models";

/// Path the relay polls through the tunnel to learn what machine the agent runs on.
pub const AGENT_INFO_PATH: &str = "/_agent/info";

/// Path the relay polls through the tunnel to learn how loaded the agent and its host are.
pub const AGENT_STATUS_PATH: &str = "/_agent/status";

/// Path the relay opens through the tunnel to receive model and status changes as a stream.
pub const AGENT_EVENTS_PATH: &str = "/_agent/events";

/// Path the relay polls through a GPU tunnel to learn what the node offers.
pub const GPU_INFO_PATH: &str = "/_agent/gpu";

/// Path the relay opens through a GPU tunnel to submit one job and stream its events.
pub const GPU_JOBS_PATH: &str = "/_agent/gpu/jobs";

/// Suffix of the cancel route: `GPU_JOBS_PATH/{id}/cancel`.
pub const GPU_CANCEL_SUFFIX: &str = "/cancel";

/// Largest single NDJSON event line the node emits (and the relay accepts).
pub const GPU_MAX_FRAME_BYTES: usize = 1024 * 1024;

/// Public GPU API prefix on the relay's API listener.
pub const GPU_API_PREFIX: &str = "/gpu/v1";
/// `POST /gpu/v1/jobs`.
pub const GPU_JOBS_ROUTE: &str = "/gpu/v1/jobs";
/// `DELETE /gpu/v1/jobs/{lease-id}`.
pub const GPU_CANCEL_ROUTE_PREFIX: &str = "/gpu/v1/jobs/";

/// What a tunnel serves, from the scope of the token that opened it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TunnelKind {
    /// Model proxy (`tunnel:serve`).
    Models,
    /// Team GPU pool (`gpu:serve`).
    Gpu,
}

/// The `gpu://auto` locator routes the job to any resource the caller may use.
pub const GPU_AUTO_URI: &str = "gpu://auto";

/// A node name: lowercase slug, at most 63 bytes.
#[must_use]
pub fn valid_resource_name(name: &str) -> bool {
    let mut bytes = name.bytes();
    let Some(first) = bytes.next() else {
        return false;
    };
    name.len() <= 63
        && (first.is_ascii_lowercase() || first.is_ascii_digit())
        && bytes.all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
}

/// A `gpu://u-<user>/<name>` resource locator.
#[must_use]
pub fn valid_gpu_resource_uri(uri: &str) -> bool {
    let Some(locator) = uri.strip_prefix("gpu://") else {
        return false;
    };
    let Some((user, name)) = locator.split_once('/') else {
        return false;
    };
    let Some(username) = user.strip_prefix("u-") else {
        return false;
    };
    !username.is_empty()
        && username.len() <= 63
        && username
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-' || b == b'_')
        && valid_resource_name(name)
}

/// The public form of a job request: the relay adds the lease and the devices.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct GpuJobSubmission {
    /// A `gpu://<resource>` URI, or `gpu://auto` to let the relay pick.
    pub resource: String,
    /// Routing scope for `gpu://auto`: `mine` (default), `worldwide` or `org:<id>`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub context: Option<String>,
    /// Function source to execute.
    pub code: String,
    /// Base64 (URL-safe, unpadded) safe codec of `(args, kwargs)`.
    pub args: String,
    /// GPUs the job needs.
    pub gpus: u32,
    /// Requested wall-clock limit; the relay caps it and the node enforces it.
    #[serde(default)]
    pub timeout_secs: Option<u64>,
    /// Requested Python runtime; absent on old clients, resolved by the node.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub python_version: Option<PythonVersion>,
}

/// Authority used for requests sent through the tunnel; the connection already picks the peer.
pub const TUNNEL_AUTHORITY: &str = "reverse-agent";

/// The class of machine, as far as the agent can tell; only self-reported.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum HardwareKind {
    /// NVIDIA DGX Spark or another GB10 machine.
    DgxSpark,
    /// Anything else.
    Other,
}

/// What the agent read about its host.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HardwareInfo {
    /// Owner-scoped host identifier, present only in private inventory.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub host_id: Option<HostId>,
    /// Operator-declared hostname, present only in private inventory.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub hostname: Option<HostName>,
    /// The class of machine.
    pub kind: HardwareKind,
    /// DMI product name, e.g. `NVIDIA DGX Spark`.
    pub product: Option<String>,
    /// DMI system vendor.
    pub vendor: Option<String>,
    /// GPU model names reported by the NVIDIA driver.
    pub gpus: Vec<String>,
    /// Total memory in MiB (unified memory on GB10).
    pub memory_mb: u64,
    /// CPU architecture, e.g. `aarch64`.
    pub cpu_arch: String,
    /// Logical CPU count.
    pub cpu_cores: u32,
}

impl HardwareInfo {
    /// Scopes the host pseudonym to one verified owner, so the same machine stays unlinkable
    /// across owners.
    #[must_use]
    pub fn scoped_to_owner(&self, owner: &str) -> Self {
        let mut scoped = self.clone();
        scoped.host_id = self.host_id.as_ref().map(|id| id.for_owner(owner));
        scoped
    }

    /// Removes owner-only identity before publishing model metadata.
    #[must_use]
    pub fn without_private_identity(&self) -> Self {
        let mut public = self.clone();
        public.host_id = None;
        public.hostname = None;
        public
    }
}

/// Static facts about one agent process, served at [`AGENT_INFO_PATH`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AgentInfo {
    /// Agent crate version.
    pub agent_version: String,
    /// Unix time the agent process started.
    pub started_at: u64,
    /// The host machine.
    pub hardware: HardwareInfo,
}

/// A capability tag used to classify an announced model.
///
/// The engine does not expose capabilities, so the agent combines operator declarations with
/// the hub's `pipeline_tag` metadata; models with neither carry no tags. Downstream consumers
/// receive these tags through the relay.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum ModelTag {
    /// Text generation.
    Text,
    /// Tool / function calling.
    Tools,
    /// Image understanding.
    Vision,
    /// Image generation.
    Image,
    /// Video generation or understanding.
    Video,
    /// Speech recognition or synthesis.
    Speech,
    /// Speech to text (audio transcription).
    Transcription,
    /// Embedding vectors.
    Embedding,
    /// Reranking.
    Rerank,
}

impl ModelTag {
    /// Parses a tag written in kebab-case.
    #[must_use]
    pub fn parse(raw: &str) -> Option<Self> {
        match raw {
            "text" => Some(Self::Text),
            "tools" => Some(Self::Tools),
            "vision" => Some(Self::Vision),
            "image" => Some(Self::Image),
            "video" => Some(Self::Video),
            "speech" => Some(Self::Speech),
            "transcription" => Some(Self::Transcription),
            "embedding" => Some(Self::Embedding),
            "rerank" => Some(Self::Rerank),
            _ => None,
        }
    }

    /// The kebab-case spelling used on the wire and in configuration files.
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Text => "text",
            Self::Tools => "tools",
            Self::Vision => "vision",
            Self::Image => "image",
            Self::Video => "video",
            Self::Speech => "speech",
            Self::Transcription => "transcription",
            Self::Embedding => "embedding",
            Self::Rerank => "rerank",
        }
    }

    /// Maps a capability hint reported by an engine or a model hub.
    ///
    /// Hints are free-form metadata, so unlike [`ModelTag::parse`] this accepts common
    /// synonyms and separators. Unknown hints are ignored rather than guessed from a name.
    #[must_use]
    pub fn from_hint(raw: &str) -> Option<Self> {
        let normalized = raw.trim().to_ascii_lowercase().replace(['_', ' '], "-");
        Some(match normalized.as_str() {
            "text" | "chat" | "completion" | "text-generation" => Self::Text,
            "tools" | "tool" | "tool-calling" | "function-calling" | "functions" => Self::Tools,
            "vision" | "image-input" | "image-understanding" => Self::Vision,
            "image" | "image-generation" | "text-to-image" => Self::Image,
            "video" | "video-input" | "video-generation" | "text-to-video" => Self::Video,
            "speech" | "audio" | "audio-input" | "audio-output" | "tts" => Self::Speech,
            "transcription" | "asr" | "speech-to-text" | "audio-transcription" => {
                Self::Transcription
            }
            "embedding" | "embeddings" | "embed" => Self::Embedding,
            "rerank" | "reranking" | "rank" => Self::Rerank,
            _ => return None,
        })
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ModelMetadata {
    #[serde(default)]
    pub tags: Vec<ModelTag>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub hub_owner: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub hub_avatar_url: Option<String>,
    /// Whether the model author advertises it as uncensored (hub tags only), when known.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub uncensored: Option<bool>,
    /// Context window the engine reports for this model, in tokens.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub context_length: Option<u32>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ModelEntry {
    pub id: String,
    #[serde(flatten)]
    pub metadata: ModelMetadata,
}

/// What the inference engine serves right now, as seen by the agent.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ModelsSnapshot {
    /// Incremented on every change of `models` or `engine_available`.
    pub revision: u64,
    /// Whether the engine answered recently. A single failed poll keeps the previous value; the
    /// engine is reported unavailable only after several consecutive failed polls.
    pub engine_available: bool,
    /// Models announced by the agent, including configured extras.
    pub models: Vec<ModelEntry>,
}

impl ModelsSnapshot {
    /// The state before the first poll.
    #[must_use]
    pub fn initial() -> Self {
        Self {
            revision: 0,
            engine_available: false,
            models: Vec::new(),
        }
    }
}

/// One line of the `application/x-ndjson` stream served at [`AGENT_EVENTS_PATH`].
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", content = "value", rename_all = "lowercase")]
pub enum AgentEvent {
    /// The whole model snapshot; sent on connection and on every revision change.
    Models(ModelsSnapshot),
    /// One live status sample.
    Status(AgentStatus),
}

/// One GPU a node offers to its pool.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct GpuDevice {
    /// Device index on the host.
    pub index: u32,
    /// Driver name, e.g. `NVIDIA GeForce RTX 4090`.
    pub name: String,
    /// Total device memory in MiB.
    pub vram_mb: u64,
}

/// Header the relay adds to a job response with the Python runtime it routed.
pub const X_RAIVERSED_PYTHON: &str = "x-raiversed-python";

/// Python runtimes a GPU node can offer.
///
/// The wire spelling lives in [`PythonVersion::as_str`] and [`FromStr`] only; serde goes
/// through them so a new runtime is spelled once.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub enum PythonVersion {
    /// CPython 3.12.
    Py312,
    /// CPython 3.13.
    Py313,
    /// CPython 3.14.
    Py314,
}

impl PythonVersion {
    /// Every runtime this build knows, oldest first.
    pub const ALL: [Self; 3] = [Self::Py312, Self::Py313, Self::Py314];

    /// The wire spelling.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Py312 => "3.12",
            Self::Py313 => "3.13",
            Self::Py314 => "3.14",
        }
    }
}

impl fmt::Display for PythonVersion {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.as_str())
    }
}

impl FromStr for PythonVersion {
    type Err = ();

    fn from_str(raw: &str) -> Result<Self, Self::Err> {
        match raw {
            "3.12" => Ok(Self::Py312),
            "3.13" => Ok(Self::Py313),
            "3.14" => Ok(Self::Py314),
            _ => Err(()),
        }
    }
}

impl TryFrom<String> for PythonVersion {
    type Error = String;

    fn try_from(raw: String) -> Result<Self, Self::Error> {
        raw.parse()
            .map_err(|()| format!("{raw:?} is not a Python runtime this build knows"))
    }
}

impl From<PythonVersion> for String {
    fn from(version: PythonVersion) -> Self {
        version.as_str().to_owned()
    }
}

/// Legacy nodes and relays only ran Python 3.12.
#[must_use]
pub fn default_python_versions() -> Vec<PythonVersion> {
    vec![PythonVersion::Py312]
}

/// The resource a GPU node serves, served at [`GPU_INFO_PATH`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct GpuInfo {
    /// Node name chosen at enrolment; the relay maps it to the resource URI.
    ///
    /// A node built before resources replaced teams answers with `teamSlug`: the alias keeps
    /// such a node attachable, its team slug becoming its resource name. Remove the alias
    /// once no deployed node predates the resource scheme.
    #[serde(alias = "teamSlug")]
    pub resource_name: String,
    /// Devices this node offers.
    pub gpus: Vec<GpuDevice>,
    /// Concurrent jobs the node accepts.
    pub max_jobs: u32,
    /// Python runtimes this node offers.
    #[serde(default = "default_python_versions")]
    pub python_versions: Vec<PythonVersion>,
    /// What the node detected about its host; absent on older nodes.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub hardware: Option<HardwareInfo>,
}

/// A job submitted by the relay through the tunnel, served at [`GPU_JOBS_PATH`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct GpuJobRequest {
    /// Source code of the decorated function body to run.
    pub code: String,
    /// Base64 (URL-safe, unpadded) safe codec of `(args, kwargs)`.
    pub args: String,
    /// GPUs the job needs.
    pub gpus: u32,
    /// Hard wall-clock limit for the job.
    pub timeout_secs: u64,
    /// Relay lease identifier, echoed back for billing correlation.
    pub lease_id: String,
    /// Device indexes the relay granted; the node runs on exactly these.
    #[serde(default)]
    pub gpu_indexes: Vec<u32>,
    /// Requested Python runtime; absent means the node default.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub python_version: Option<PythonVersion>,
}

/// Largest `args` payload accepted after base64 decoding.
pub const GPU_MAX_ARGS_BYTES: usize = 64 * 1024 * 1024;

/// Why a job request could not be accepted.
#[derive(Debug, Error, PartialEq, Eq)]
pub enum GpuRequestError {
    /// The source was empty.
    #[error("code must not be empty")]
    EmptyCode,
    /// The source exceeded the job cap.
    #[error("code exceeded {0} bytes")]
    CodeTooLarge(usize),
    /// The base64 payload was malformed.
    #[error("args is not URL-safe base64")]
    BadArgs,
    /// The decoded arguments exceeded the job cap.
    #[error("args exceeded {0} bytes")]
    ArgsTooLarge(usize),
    /// `gpus` was zero.
    #[error("gpus must be at least 1")]
    NoGpu,
    /// The lease id is missing or malformed.
    #[error("leaseId must be 1 to 128 ASCII alphanumerics, '-' or '_'")]
    BadLeaseId,
    /// The decoded arguments are not the `(positional, keyword)` pair.
    #[error("args must decode to a JSON [positional, keyword] pair")]
    BadArgsShape,
    /// `gpus` exceeded the pool ceiling.
    #[error("gpus exceeded {0}")]
    TooManyGpus(u32),
    /// The timeout was zero or above the node ceiling.
    #[error("timeoutSecs must be between 1 and {0}")]
    BadTimeout(u64),
    /// The requested devices do not match the granted set.
    #[error("gpuIndexes must name exactly {0} available devices")]
    BadIndexes(usize),
}

/// Checks the outer `[positional, keyword]` shape without decoding nested
/// values, so arbitrary-size integers and deep structures reach Python intact.
fn args_pair_shape(bytes: &[u8]) -> bool {
    let mut index = skip_ws(bytes, 0);
    if bytes.get(index) != Some(&b'[') || bytes.get(skip_ws(bytes, index + 1)) != Some(&b'[') {
        return false;
    }
    let Some(after_args) = json_value(bytes, index + 1, 0) else {
        return false;
    };
    index = skip_ws(bytes, after_args);
    if bytes.get(index) != Some(&b',') {
        return false;
    }
    index = skip_ws(bytes, index + 1);
    if bytes.get(index) != Some(&b'{') {
        return false;
    }
    let Some(after_kwargs) = json_value(bytes, index, 0) else {
        return false;
    };
    index = skip_ws(bytes, after_kwargs);
    if bytes.get(index) != Some(&b']') {
        return false;
    }
    index = skip_ws(bytes, index + 1);
    index == bytes.len()
}

/// Skips ASCII JSON whitespace; returns the index past it.
fn skip_ws(bytes: &[u8], mut index: usize) -> usize {
    while matches!(bytes.get(index), Some(b' ' | b'\t' | b'\n' | b'\r')) {
        index += 1;
    }
    index
}

const MAX_JSON_DEPTH: u32 = 128;

/// Parses one JSON value and returns the index after it.
fn json_value(bytes: &[u8], start: usize, depth: u32) -> Option<usize> {
    if depth > MAX_JSON_DEPTH {
        return None;
    }
    let index = skip_ws(bytes, start);
    match bytes.get(index)? {
        b'"' => json_string(bytes, index),
        b'[' => json_array(bytes, index, depth),
        b'{' => json_object(bytes, index, depth),
        b't' => literal(bytes, index, b"true"),
        b'f' => literal(bytes, index, b"false"),
        b'n' => literal(bytes, index, b"null"),
        b'-' | b'0'..=b'9' => json_number(bytes, index),
        _ => None,
    }
}

fn literal(bytes: &[u8], index: usize, word: &[u8]) -> Option<usize> {
    bytes
        .get(index..index + word.len())
        .is_some_and(|slice| slice == word)
        .then_some(index + word.len())
}

fn json_string(bytes: &[u8], start: usize) -> Option<usize> {
    let mut index = start + 1;
    loop {
        let byte = *bytes.get(index)?;
        match byte {
            b'"' => return Some(index + 1),
            b'\\' => {
                index += 1;
                match bytes.get(index)? {
                    b'"' | b'\\' | b'/' | b'b' | b'f' | b'n' | b'r' | b't' => index += 1,
                    b'u' => {
                        let hex = bytes.get(index + 1..index + 5)?;
                        if !hex.iter().all(u8::is_ascii_hexdigit) {
                            return None;
                        }
                        index += 5;
                    }
                    _ => return None,
                }
            }
            0x00..=0x1f => return None,
            _ => index += 1,
        }
    }
}

fn json_number(bytes: &[u8], start: usize) -> Option<usize> {
    let mut index = start;
    if bytes.get(index) == Some(&b'-') {
        index += 1;
    }
    let digits = index;
    while bytes.get(index).is_some_and(u8::is_ascii_digit) {
        index += 1;
    }
    if index == digits {
        return None;
    }
    if bytes.get(index) == Some(&b'.') {
        index += 1;
        let fraction = index;
        while bytes.get(index).is_some_and(u8::is_ascii_digit) {
            index += 1;
        }
        if index == fraction {
            return None;
        }
    }
    if matches!(bytes.get(index), Some(b'e' | b'E')) {
        index += 1;
        if matches!(bytes.get(index), Some(b'+' | b'-')) {
            index += 1;
        }
        let exponent = index;
        while bytes.get(index).is_some_and(u8::is_ascii_digit) {
            index += 1;
        }
        if index == exponent {
            return None;
        }
    }
    Some(index)
}

fn json_array(bytes: &[u8], start: usize, depth: u32) -> Option<usize> {
    let mut index = skip_ws(bytes, start + 1);
    if bytes.get(index) == Some(&b']') {
        return Some(index + 1);
    }
    loop {
        index = json_value(bytes, index, depth + 1)?;
        index = skip_ws(bytes, index);
        match bytes.get(index) {
            Some(b',') => index = skip_ws(bytes, index + 1),
            Some(b']') => return Some(index + 1),
            _ => return None,
        }
    }
}

fn json_object(bytes: &[u8], start: usize, depth: u32) -> Option<usize> {
    let mut index = skip_ws(bytes, start + 1);
    if bytes.get(index) == Some(&b'}') {
        return Some(index + 1);
    }
    loop {
        index = skip_ws(bytes, index);
        if bytes.get(index) != Some(&b'"') {
            return None;
        }
        index = json_string(bytes, index)?;
        index = skip_ws(bytes, index);
        if bytes.get(index) != Some(&b':') {
            return None;
        }
        index = json_value(bytes, index + 1, depth + 1)?;
        index = skip_ws(bytes, index);
        match bytes.get(index) {
            Some(b',') => index = skip_ws(bytes, index + 1),
            Some(b'}') => return Some(index + 1),
            _ => return None,
        }
    }
}

fn valid_lease_id(id: &str) -> bool {
    !id.is_empty()
        && id.len() <= 128
        && id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_'))
}

impl GpuJobRequest {
    /// Validates the request against the node's limits before any container starts.
    pub fn validate(
        &self,
        max_code_bytes: usize,
        max_gpus: u32,
        max_timeout_secs: u64,
        available: &[u32],
    ) -> Result<(), GpuRequestError> {
        if self.code.is_empty() {
            return Err(GpuRequestError::EmptyCode);
        }
        if !valid_lease_id(&self.lease_id) {
            return Err(GpuRequestError::BadLeaseId);
        }
        if self.code.len() > max_code_bytes {
            return Err(GpuRequestError::CodeTooLarge(max_code_bytes));
        }
        if self.gpus == 0 {
            return Err(GpuRequestError::NoGpu);
        }
        if self.gpus > max_gpus {
            return Err(GpuRequestError::TooManyGpus(max_gpus));
        }
        if self.timeout_secs == 0 || self.timeout_secs > max_timeout_secs {
            return Err(GpuRequestError::BadTimeout(max_timeout_secs));
        }
        if usize::try_from(self.gpus).unwrap_or(0) != self.gpu_indexes.len()
            || self
                .gpu_indexes
                .iter()
                .any(|index| !available.contains(index))
            || self
                .gpu_indexes
                .iter()
                .enumerate()
                .any(|(offset, index)| self.gpu_indexes[..offset].contains(index))
        {
            return Err(GpuRequestError::BadIndexes(self.gpu_indexes.len()));
        }
        let args = self.decode_args()?;
        if args.len() > GPU_MAX_ARGS_BYTES {
            return Err(GpuRequestError::ArgsTooLarge(GPU_MAX_ARGS_BYTES));
        }
        if !args_pair_shape(&args) {
            return Err(GpuRequestError::BadArgsShape);
        }
        Ok(())
    }

    /// Decodes `args` from its URL-safe, unpadded base64 spelling.
    pub fn decode_args(&self) -> Result<Vec<u8>, GpuRequestError> {
        URL_SAFE_NO_PAD
            .decode(self.args.as_bytes())
            .map_err(|_| GpuRequestError::BadArgs)
    }
}

/// One line of the `application/x-ndjson` stream served at [`GPU_JOBS_PATH`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(
    tag = "type",
    rename_all = "lowercase",
    rename_all_fields = "camelCase"
)]
pub enum GpuEvent {
    /// Waiting for a device; `position` is 1-based.
    Queued { position: u32 },
    /// The sandbox started.
    Started { lease_secs: u64 },
    /// Standard output text.
    Stdout { text: String },
    /// Standard error text.
    Stderr { text: String },
    /// A safe-codec encoded result.
    Result { data: String },
    /// The remote raised; the traceback is already sanitised.
    Error {
        ename: String,
        evalue: String,
        traceback: Vec<String>,
    },
    /// The job ended; `billed_seconds` is the relay's `ceil` of its duration.
    Done { billed_seconds: u64 },
}

#[cfg(test)]
mod tests {
    use super::*;

    fn shape(input: &str) -> bool {
        args_pair_shape(input.as_bytes())
    }

    #[test]
    fn the_pair_shape_accepts_valid_arguments() {
        assert!(shape("[[], {}]"));
        assert!(shape(
            r#"[[1, "two", null, true, 2.5e3, {"k": [1, 2, {"n": null}]}], {"a": [true, false], "b": {}}]"#
        ));
        assert!(shape(r#"[ [ 1 ] , { } ]"#));
        assert!(shape(r#"[["a\u0041b"], {}]"#));
    }

    #[test]
    fn the_pair_shape_rejects_malformed_arguments() {
        assert!(!shape("[[}, {}]"));
        assert!(!shape("[[1 2], {}]"));
        assert!(!shape("[[1,],{}]"));
        assert!(!shape("[[1,], ]"));
        assert!(!shape("[{}, {}]"));
        assert!(!shape("[[], []]"));
        assert!(!shape("[[1], "));
        assert!(!shape("[[1], {}] trailing"));
        assert!(!shape("[[01x], {}]"));
        assert!(!shape("[[\"unterminated], {}]"));
        assert!(!shape(""));
        assert!(!shape("[]"));
    }

    #[test]
    fn the_pair_shape_bounds_nesting() {
        let deep = format!("[{}{}], {}]", "[".repeat(200), "]".repeat(200), "{}");
        assert!(!shape(&deep));
    }

    #[test]
    fn snapshot_uses_camel_case_on_the_wire() {
        let json = serde_json::to_string(&ModelsSnapshot::initial()).unwrap();
        assert_eq!(
            json,
            r#"{"revision":0,"engineAvailable":false,"models":[]}"#
        );
    }

    #[test]
    fn a_model_entry_carries_kebab_case_tags() {
        let entry = ModelEntry {
            id: "perplexity-ai/pplx-embed-v1-0.6b".to_owned(),
            metadata: ModelMetadata {
                tags: vec![ModelTag::Embedding],
                ..ModelMetadata::default()
            },
        };
        let json = serde_json::to_string(&entry).unwrap();
        assert_eq!(
            json,
            r#"{"id":"perplexity-ai/pplx-embed-v1-0.6b","tags":["embedding"]}"#
        );
        assert_eq!(serde_json::from_str::<ModelEntry>(&json).unwrap(), entry);
        assert_eq!(
            serde_json::from_str::<ModelEntry>(r#"{"id":"legacy/model","tags":[]}"#).unwrap(),
            ModelEntry {
                id: "legacy/model".to_owned(),
                metadata: ModelMetadata::default(),
            }
        );
    }

    #[test]
    fn model_metadata_serializes_the_uncensored_flag() {
        let entry = ModelEntry {
            id: "owner/model".to_owned(),
            metadata: ModelMetadata {
                tags: vec![],
                hub_owner: Some("owner".to_owned()),
                hub_avatar_url: Some("https://huggingface.co/avatar.png".to_owned()),
                uncensored: Some(true),
                context_length: None,
            },
        };
        assert_eq!(
            serde_json::to_value(&entry).unwrap(),
            serde_json::json!({
                "id": "owner/model",
                "tags": [],
                "hubOwner": "owner",
                "hubAvatarUrl": "https://huggingface.co/avatar.png",
                "uncensored": true
            })
        );
        assert_eq!(
            serde_json::from_value::<ModelEntry>(serde_json::to_value(&entry).unwrap()).unwrap(),
            entry
        );
    }

    #[test]
    fn tags_round_trip_through_their_wire_spelling() {
        for tag in [
            ModelTag::Text,
            ModelTag::Tools,
            ModelTag::Vision,
            ModelTag::Image,
            ModelTag::Video,
            ModelTag::Speech,
            ModelTag::Transcription,
            ModelTag::Embedding,
            ModelTag::Rerank,
        ] {
            assert_eq!(ModelTag::parse(tag.as_str()), Some(tag));
        }
        assert_eq!(ModelTag::parse("embeddings"), None);
    }

    #[test]
    fn capability_hints_accept_common_synonyms() {
        assert_eq!(
            ModelTag::from_hint("function_calling"),
            Some(ModelTag::Tools)
        );
        assert_eq!(ModelTag::from_hint("Tool Calling"), Some(ModelTag::Tools));
        assert_eq!(ModelTag::from_hint("embeddings"), Some(ModelTag::Embedding));
        assert_eq!(ModelTag::from_hint("audio-input"), Some(ModelTag::Speech));
        assert_eq!(
            ModelTag::from_hint("image-generation"),
            Some(ModelTag::Image)
        );
        assert_eq!(ModelTag::from_hint("unrelated-metadata"), None);
    }

    #[test]
    fn serde_and_the_config_spelling_cannot_drift() {
        for tag in [
            ModelTag::Text,
            ModelTag::Tools,
            ModelTag::Vision,
            ModelTag::Image,
            ModelTag::Video,
            ModelTag::Speech,
            ModelTag::Transcription,
            ModelTag::Embedding,
            ModelTag::Rerank,
        ] {
            let json = serde_json::to_string(&tag).unwrap();
            assert_eq!(json, format!("\"{}\"", tag.as_str()));
            let parsed: ModelTag = serde_json::from_str(&json).unwrap();
            assert_eq!(ModelTag::parse(parsed.as_str()), Some(parsed));
        }
    }

    #[test]
    fn hardware_is_scoped_per_owner_and_the_same_machine_stays_unlinkable() {
        let hardware = HardwareInfo {
            host_id: Some(
                crate::host_identity::HostId::from_machine_id("0123456789abcdef0123456789abcdef")
                    .unwrap(),
            ),
            hostname: None,
            kind: HardwareKind::Other,
            product: None,
            vendor: None,
            gpus: Vec::new(),
            memory_mb: 0,
            cpu_arch: "x86_64".to_owned(),
            cpu_cores: 1,
        };
        let alice = hardware.scoped_to_owner("alice");
        let bob = hardware.scoped_to_owner("bob");
        assert_ne!(alice.host_id, hardware.host_id);
        assert_ne!(alice.host_id, bob.host_id);
        assert_eq!(alice, hardware.scoped_to_owner("alice"));
    }

    #[test]
    fn agent_info_round_trips_with_camel_case_and_kebab_kind() {
        let json = r#"{"agentVersion":"0.1.0","startedAt":5,"hardware":{"kind":"dgx-spark","product":null,"vendor":null,"gpus":["NVIDIA GB10"],"memoryMb":122880,"cpuArch":"aarch64","cpuCores":20}}"#;
        let info: AgentInfo = serde_json::from_str(json).unwrap();
        assert_eq!(info.hardware.kind, HardwareKind::DgxSpark);
        assert_eq!(serde_json::to_string(&info).unwrap(), json);
    }

    #[test]
    fn agent_events_are_tagged_lines_of_the_existing_wire_models() {
        let models = AgentEvent::Models(ModelsSnapshot::initial());
        assert_eq!(
            serde_json::to_string(&models).unwrap(),
            r#"{"kind":"models","value":{"revision":0,"engineAvailable":false,"models":[]}}"#
        );
        let status = AgentEvent::Status(AgentStatus::initial());
        let line = serde_json::to_string(&status).unwrap();
        assert!(line.starts_with(r#"{"kind":"status","value":{"agentUptimeSecs":"#));
        for event in [models, status] {
            assert_eq!(
                serde_json::from_str::<AgentEvent>(&serde_json::to_string(&event).unwrap())
                    .unwrap(),
                event
            );
        }
    }

    #[test]
    fn gpu_job_events_use_the_contract_spelling() {
        let lines = [
            (
                GpuEvent::Queued { position: 2 },
                r#"{"type":"queued","position":2}"#,
            ),
            (
                GpuEvent::Started { lease_secs: 0 },
                r#"{"type":"started","leaseSecs":0}"#,
            ),
            (
                GpuEvent::Stdout {
                    text: "hi".to_owned(),
                },
                r#"{"type":"stdout","text":"hi"}"#,
            ),
            (
                GpuEvent::Done { billed_seconds: 12 },
                r#"{"type":"done","billedSeconds":12}"#,
            ),
            (
                GpuEvent::Error {
                    ename: "ValueError".to_owned(),
                    evalue: "bad".to_owned(),
                    traceback: vec!["line".to_owned()],
                },
                r#"{"type":"error","ename":"ValueError","evalue":"bad","traceback":["line"]}"#,
            ),
        ];
        for (event, expected) in lines {
            let json = serde_json::to_string(&event).unwrap();
            assert_eq!(json, expected);
            assert_eq!(serde_json::from_str::<GpuEvent>(&json).unwrap(), event);
        }
    }

    #[test]
    fn gpu_info_round_trips_in_camel_case() {
        let info = GpuInfo {
            resource_name: "rig-a".to_owned(),
            gpus: vec![GpuDevice {
                index: 0,
                name: "NVIDIA GB10".to_owned(),
                vram_mb: 122880,
            }],
            max_jobs: 2,
            python_versions: vec![PythonVersion::Py314],
            hardware: None,
        };
        let json = serde_json::to_string(&info).unwrap();
        assert_eq!(
            json,
            r#"{"resourceName":"rig-a","gpus":[{"index":0,"name":"NVIDIA GB10","vramMb":122880}],"maxJobs":2,"pythonVersions":["3.14"]}"#
        );
        assert_eq!(serde_json::from_str::<GpuInfo>(&json).unwrap(), info);
    }

    #[test]
    fn a_gpu_job_request_validates_limits_and_indexes() {
        let job = GpuJobRequest {
            code: "return 1".to_owned(),
            args: URL_SAFE_NO_PAD.encode(b"[[],{}]"),
            gpus: 1,
            timeout_secs: 30,
            lease_id: "lease".to_owned(),
            gpu_indexes: vec![0],
            python_version: None,
        };
        assert_eq!(job.decode_args().unwrap(), b"[[],{}]");
        assert_eq!(job.validate(1024, 2, 60, &[0, 1]), Ok(()));
        assert_eq!(
            job.validate(1024, 2, 60, &[1]),
            Err(GpuRequestError::BadIndexes(1))
        );
        assert!(matches!(
            GpuJobRequest {
                gpus: 0,
                ..job.clone()
            }
            .validate(1024, 2, 60, &[0]),
            Err(GpuRequestError::NoGpu)
        ));
        assert!(matches!(
            GpuJobRequest {
                args: "not base64!".to_owned(),
                ..job.clone()
            }
            .validate(1024, 2, 60, &[0]),
            Err(GpuRequestError::BadArgs)
        ));
        assert!(matches!(
            GpuJobRequest {
                timeout_secs: 0,
                ..job.clone()
            }
            .validate(1024, 2, 60, &[0]),
            Err(GpuRequestError::BadTimeout(60))
        ));
        assert!(matches!(
            GpuJobRequest {
                gpus: 2,
                gpu_indexes: vec![0, 0],
                ..job.clone()
            }
            .validate(1024, 2, 60, &[0, 1]),
            Err(GpuRequestError::BadIndexes(2))
        ));
        assert!(matches!(
            GpuJobRequest {
                args: URL_SAFE_NO_PAD.encode(b"{}"),
                ..job.clone()
            }
            .validate(1024, 2, 60, &[0]),
            Err(GpuRequestError::BadArgsShape)
        ));
        let big = URL_SAFE_NO_PAD.encode(b"[[9007199254740993],{}]");
        assert_eq!(
            GpuJobRequest {
                args: big,
                ..job.clone()
            }
            .validate(1024, 2, 60, &[0]),
            Ok(())
        );
    }

    #[test]
    fn python_runtimes_round_trip_and_legacy_payloads_default_to_312() {
        assert_eq!("3.14".parse::<PythonVersion>(), Ok(PythonVersion::Py314));
        assert!("3.11".parse::<PythonVersion>().is_err());
        let info: GpuInfo =
            serde_json::from_str(r#"{"resourceName":"rig-a","gpus":[],"maxJobs":1}"#)
                .expect("info");
        assert_eq!(info.python_versions, vec![PythonVersion::Py312]);
        let info = GpuInfo {
            resource_name: "rig-a".to_owned(),
            gpus: Vec::new(),
            max_jobs: 1,
            python_versions: vec![PythonVersion::Py314],
            hardware: None,
        };
        let json = serde_json::to_string(&info).expect("info json");
        assert!(json.contains("\"pythonVersions\":[\"3.14\"]"));
        let submission: GpuJobSubmission = serde_json::from_str(
            r#"{"resource":"gpu://u-alice/rig","code":"return 1","args":"","gpus":1}"#,
        )
        .expect("legacy submission");
        assert_eq!(submission.python_version, None);
    }

    #[test]
    fn the_python_wire_spelling_is_the_one_table() {
        for version in PythonVersion::ALL {
            let json = serde_json::to_string(&version).expect("json");
            assert_eq!(json, format!("\"{}\"", version.as_str()));
            assert_eq!(
                serde_json::from_str::<PythonVersion>(&json).expect("runtime"),
                version
            );
        }
        assert!(serde_json::from_str::<PythonVersion>("\"3.11\"").is_err());
    }

    #[test]
    fn a_node_built_before_resources_answers_with_its_team_slug() {
        let info: GpuInfo = serde_json::from_str(r#"{"teamSlug":"team-a","gpus":[],"maxJobs":1}"#)
            .expect("legacy info");
        assert_eq!(info.resource_name, "team-a");
        assert_eq!(info.python_versions, vec![PythonVersion::Py312]);
    }
}
