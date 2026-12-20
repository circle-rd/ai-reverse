//! Rootless Podman sandbox runtime: one short-lived container per job.
//!
//! The node never passes the user's token, identity or IP to the container. It
//! starts the pinned image with no network, no host mount and no capability,
//! forwards the job on stdin and relays the image's NDJSON events.

use std::collections::BTreeMap;
use std::future::Future;
use std::pin::Pin;
use std::process::Stdio;
use std::time::Duration;

use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use reverse_core::wire::{GPU_MAX_FRAME_BYTES, GpuEvent, PythonVersion};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::sync::{mpsc, watch};

use crate::jobs::{JobRuntime, JobSpec, RuntimeError};

const IMAGE_WORKDIR: &str = "/work";

/// A runtime that accepts every job and returns a fixed result. It starts no
/// container: it is the dry-run mode and the e2e fake for downstream packages.
#[derive(Debug, Default, Clone, Copy)]
pub struct FakeRuntime;

impl JobRuntime for FakeRuntime {
    fn run(
        &self,
        spec: JobSpec,
        events: mpsc::Sender<GpuEvent>,
        mut cancel: watch::Receiver<bool>,
    ) -> Pin<Box<dyn Future<Output = Result<(), RuntimeError>> + Send>> {
        Box::pin(async move {
            tokio::select! {
                () = tokio::time::sleep(Duration::from_millis(10)) => {}
                changed = cancel.changed() => {
                    if changed.is_ok() && *cancel.borrow() {
                        return Err(RuntimeError::Cancelled);
                    }
                }
            }
            let _ = events.send(GpuEvent::Started { lease_secs: 0 }).await;
            let _ = events
                .send(GpuEvent::Stdout {
                    text: format!("fake runtime: {} GPU(s)\n", spec.gpu_indexes.len()),
                })
                .await;
            let _ = events
                .send(GpuEvent::Result {
                    data: URL_SAFE_NO_PAD.encode(b"null"),
                })
                .await;
            Ok(())
        })
    }
}

/// Runs the pinned image with `podman run`, rootless, without network or host mounts.
#[derive(Debug, Clone)]
pub struct PodmanRuntime {
    images: BTreeMap<PythonVersion, String>,
    memory_mb: u64,
    cpus: u32,
    pids: u64,
    tmpfs_mb: u64,
}

impl PodmanRuntime {
    /// Builds the runtime for the pinned images and its resource ceilings.
    #[must_use]
    pub fn new(
        images: BTreeMap<PythonVersion, String>,
        memory_mb: u64,
        cpus: u32,
        pids: u64,
        tmpfs_mb: u64,
    ) -> Self {
        Self {
            images,
            memory_mb,
            cpus,
            pids,
            tmpfs_mb,
        }
    }

    /// The exact `podman run` argv, kept pure for inspection and tests.
    pub fn args(&self, spec: &JobSpec) -> Result<Vec<String>, RuntimeError> {
        let image = self.images.get(&spec.python_version).ok_or_else(|| {
            RuntimeError::Spawn(format!(
                "no sandbox image is configured for Python {}",
                spec.python_version
            ))
        })?;
        let mut args = vec![
            "run".to_owned(),
            "--rm".to_owned(),
            "--interactive".to_owned(),
            "--pull=never".to_owned(),
            format!("--name=reverse-gpu-{}", spec.lease_id),
            "--security-opt=no-new-privileges".to_owned(),
            "--cap-drop=ALL".to_owned(),
            "--read-only".to_owned(),
            "--network=none".to_owned(),
            format!("--pids-limit={}", self.pids),
            format!("--memory={}m", self.memory_mb),
            format!("--cpus={}", self.cpus),
            format!(
                "--tmpfs={IMAGE_WORKDIR}:rw,nosuid,nodev,size={}m,mode=1777",
                self.tmpfs_mb
            ),
            format!("--workdir={IMAGE_WORKDIR}"),
            "--env=PYTHONUNBUFFERED=1".to_owned(),
        ];
        for index in &spec.gpu_indexes {
            // Rootless Podman resolves the NVIDIA CDI device by index, not by `gpu<idx>`.
            args.push(format!("--device=nvidia.com/gpu={index}"));
        }
        args.push(image.clone());
        Ok(args)
    }
}

impl JobRuntime for PodmanRuntime {
    fn reap(&self, lease_id: &str) -> Pin<Box<dyn Future<Output = ()> + Send>> {
        let lease_id = lease_id.to_owned();
        Box::pin(async move {
            cleanup(&lease_id).await;
        })
    }

    fn run(
        &self,
        spec: JobSpec,
        events: mpsc::Sender<GpuEvent>,
        mut cancel: watch::Receiver<bool>,
    ) -> Pin<Box<dyn Future<Output = Result<(), RuntimeError>> + Send>> {
        let args = match self.args(&spec) {
            Ok(args) => args,
            Err(error) => return Box::pin(async move { Err(error) }),
        };
        Box::pin(async move {
            let mut child = tokio::process::Command::new("podman")
                .args(&args)
                .stdin(Stdio::piped())
                .stdout(Stdio::piped())
                .stderr(Stdio::piped())
                .kill_on_drop(true)
                .spawn()
                .map_err(|error| RuntimeError::Spawn(error.to_string()))?;
            let _ = events.send(GpuEvent::Started { lease_secs: 0 }).await;
            let payload = payload(&spec)?;
            let mut stdin_error: Option<String> = None;
            if let Some(mut stdin) = child.stdin.take() {
                // A broken pipe means the podman client died before the payload
                // arrived. Drain the output anyway so podman's stderr explains why,
                // then surface that failure instead of the sandbox's exit status.
                if let Err(error) = stdin.write_all(&payload).await {
                    tracing::warn!(%error, "gpu.stdin_write_failed");
                    stdin_error = Some(error.to_string());
                }
            }
            let stdout = child
                .stdout
                .take()
                .ok_or_else(|| RuntimeError::Spawn("missing stdout".to_owned()))?;
            let stderr = child
                .stderr
                .take()
                .ok_or_else(|| RuntimeError::Spawn("missing stderr".to_owned()))?;
            // The reader tasks own the pipes. Lines are assembled there, not in the
            // select below, so a branch dropped by `select!` never loses half a line.
            let (lines, mut lines_rx) = mpsc::channel::<StreamEvent>(8);
            tokio::spawn(read_stream(stdout, Stream::Stdout, lines.clone()));
            tokio::spawn(read_stream(stderr, Stream::Stderr, lines));

            let mut cancelled = false;
            let mut open = 2_u8;
            let mut saw_error_event = false;
            let mut read_failure: Option<String> = None;
            while open > 0 {
                tokio::select! {
                    changed = cancel.changed() => {
                        if changed.is_ok() && *cancel.borrow() {
                            let _ = child.start_kill();
                            cleanup(&spec.lease_id).await;
                            cancelled = true;
                            break;
                        }
                    }
                    event = lines_rx.recv() => match event {
                        Some(StreamEvent::Line { stream: Stream::Stdout, line }) => {
                            saw_error_event |= forward_stdout(&events, &line).await;
                        }
                        Some(StreamEvent::Line { stream: Stream::Stderr, line }) => {
                            forward_stderr(&events, &line).await;
                        }
                        Some(StreamEvent::Ended) => open -= 1,
                        Some(StreamEvent::Failed { stream, message }) => {
                            tracing::warn!(stream = stream.label(), %message, "gpu.stream_read_failed");
                            let _ = child.start_kill();
                            cleanup(&spec.lease_id).await;
                            read_failure = Some(message);
                            break;
                        }
                        None => break,
                    }
                }
            }
            let status = child
                .wait()
                .await
                .map_err(|error| RuntimeError::Failed(error.to_string()))?;
            if cancelled {
                return Err(RuntimeError::Cancelled);
            }
            if let Some(message) = read_failure {
                return Err(RuntimeError::Failed(format!(
                    "reading the sandbox output: {message}"
                )));
            }
            if let Some(message) = stdin_error {
                cleanup(&spec.lease_id).await;
                return Err(RuntimeError::Failed(format!(
                    "the job could not be written to the sandbox ({message}); podman exited with {status}"
                )));
            }
            if !status.success() {
                return if saw_error_event {
                    Err(RuntimeError::JobReported)
                } else {
                    Err(RuntimeError::Failed(format!("podman exited with {status}")))
                };
            }
            Ok(())
        })
    }
}

/// Kills and removes the named container after a cancellation or a dropped job;
/// `--rm` alone does not run when the podman client is killed.
pub(crate) async fn cleanup(lease_id: &str) {
    let outcome = tokio::time::timeout(
        Duration::from_secs(10),
        tokio::process::Command::new("podman")
            .args(["rm", "--force", &format!("reverse-gpu-{lease_id}")])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .kill_on_drop(true)
            .status(),
    )
    .await;
    match outcome {
        Ok(Ok(status)) if status.success() => {}
        Ok(Ok(status)) => {
            tracing::warn!(lease = lease_id, %status, "gpu.cleanup_failed");
        }
        Ok(Err(error)) => {
            tracing::warn!(lease = lease_id, %error, "gpu.cleanup_failed");
        }
        Err(_) => {
            tracing::warn!(lease = lease_id, "gpu.cleanup_timeout");
        }
    }
}

fn payload(spec: &JobSpec) -> Result<Vec<u8>, RuntimeError> {
    let request = serde_json::json!({
        "leaseId": spec.lease_id,
        "code": spec.code,
        "args": URL_SAFE_NO_PAD.encode(&spec.args),
        "gpuIndexes": spec.gpu_indexes,
        "timeoutSecs": spec.timeout.as_secs(),
    });
    serde_json::to_vec(&request).map_err(|error| RuntimeError::Spawn(error.to_string()))
}

/// Forwards a stdout line; returns true when the line carried an error event the sandbox
/// already reported, so the caller can avoid emitting a second, generic one.
async fn forward_stdout(events: &mpsc::Sender<GpuEvent>, line: &[u8]) -> bool {
    let trimmed = trim_newline(line);
    if trimmed.is_empty() {
        return false;
    }
    match serde_json::from_slice::<GpuEvent>(trimmed) {
        Ok(event) => {
            let reported = matches!(event, GpuEvent::Error { .. });
            let _ = events.send(event).await;
            reported
        }
        Err(error) => {
            tracing::warn!(%error, "gpu.event_malformed");
            let _ = events
                .send(GpuEvent::Error {
                    ename: "ProtocolError".to_owned(),
                    evalue: "the sandbox emitted an invalid event".to_owned(),
                    traceback: Vec::new(),
                })
                .await;
            true
        }
    }
}

async fn forward_stderr(events: &mpsc::Sender<GpuEvent>, line: &[u8]) {
    let text = String::from_utf8_lossy(trim_newline(line)).into_owned();
    if text.is_empty() {
        return;
    }
    let _ = events.send(GpuEvent::Stderr { text }).await;
}

fn trim_newline(line: &[u8]) -> &[u8] {
    line.strip_suffix(b"\n").unwrap_or(line)
}

#[derive(Clone, Copy)]
enum Stream {
    Stdout,
    Stderr,
}

impl Stream {
    fn label(self) -> &'static str {
        match self {
            Stream::Stdout => "stdout",
            Stream::Stderr => "stderr",
        }
    }
}

enum StreamEvent {
    Line { stream: Stream, line: Vec<u8> },
    Ended,
    Failed { stream: Stream, message: String },
}

/// Reads `reader` line by line, forwarding complete lines until EOF or failure.
async fn read_stream<R: tokio::io::AsyncRead + Unpin>(
    reader: R,
    stream: Stream,
    lines: mpsc::Sender<StreamEvent>,
) {
    let mut reader = BufReader::new(reader);
    loop {
        match read_line(&mut reader).await {
            Ok(Some(line)) => {
                if lines
                    .send(StreamEvent::Line { stream, line })
                    .await
                    .is_err()
                {
                    return;
                }
            }
            Ok(None) => {
                let _ = lines.send(StreamEvent::Ended).await;
                return;
            }
            Err(error) => {
                let _ = lines
                    .send(StreamEvent::Failed {
                        stream,
                        message: error.to_string(),
                    })
                    .await;
                return;
            }
        }
    }
}

/// Reads one newline-terminated line without ever buffering more than the frame
/// cap: an overlong line is a protocol failure, not an allocation.
async fn read_line<R: AsyncBufReadExt + Unpin>(reader: &mut R) -> std::io::Result<Option<Vec<u8>>> {
    let mut line = Vec::new();
    loop {
        let available = reader.fill_buf().await?;
        if available.is_empty() {
            return Ok((!line.is_empty()).then_some(line));
        }
        let end = available.iter().position(|byte| *byte == b'\n');
        let (chunk, consumed) = match end {
            Some(position) => (&available[..=position], position + 1),
            None => (available, available.len()),
        };
        if line.len() + chunk.len() > GPU_MAX_FRAME_BYTES + 1 {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "event frame exceeded the limit",
            ));
        }
        line.extend_from_slice(chunk);
        reader.consume(consumed);
        if end.is_some() {
            return Ok(Some(line));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn spec() -> JobSpec {
        JobSpec {
            lease_id: "lease-1".to_owned(),
            code: "return 1".to_owned(),
            args: b"[]".to_vec(),
            python_version: PythonVersion::Py314,
            gpu_indexes: vec![0, 1],
            timeout: Duration::from_secs(30),
        }
    }

    #[test]
    fn the_container_is_rootless_networkless_and_device_scoped() {
        let runtime = PodmanRuntime::new(
            BTreeMap::from([(PythonVersion::Py314, "ghcr.io/x/y@sha256:abc".to_owned())]),
            8192,
            4,
            512,
            4096,
        );
        let args = runtime.args(&spec()).expect("args");
        for expected in [
            "--network=none",
            "--pull=never",
            "--read-only",
            "--cap-drop=ALL",
            "--security-opt=no-new-privileges",
            "--device=nvidia.com/gpu=0",
            "--device=nvidia.com/gpu=1",
            "--pids-limit=512",
            "--memory=8192m",
            "--cpus=4",
            "--tmpfs=/work:rw,nosuid,nodev,size=4096m,mode=1777",
        ] {
            assert!(args.iter().any(|arg| arg == expected), "{expected}");
        }
        assert!(!args.iter().any(|arg| arg.starts_with("--volume")));
        assert!(!args.iter().any(|arg| arg.contains("podman.sock")));
        assert_eq!(
            args.last().map(String::as_str),
            Some("ghcr.io/x/y@sha256:abc")
        );
    }

    #[test]
    fn a_missing_runtime_image_is_an_error_not_a_fallback() {
        let runtime = PodmanRuntime::new(
            BTreeMap::from([(PythonVersion::Py312, "ghcr.io/x/y@sha256:abc".to_owned())]),
            8192,
            4,
            512,
            4096,
        );
        assert!(runtime.args(&spec()).is_err());
    }

    #[tokio::test]
    async fn an_overlong_line_is_a_protocol_error() {
        let data = vec![b'x'; GPU_MAX_FRAME_BYTES + 2];
        let mut reader = BufReader::new(std::io::Cursor::new(data));
        assert!(read_line(&mut reader).await.is_err());
    }

    #[tokio::test]
    async fn lines_split_on_newline_and_report_the_last_partial_line() {
        let mut reader = BufReader::new(std::io::Cursor::new(b"one\ntwo".to_vec()));
        assert_eq!(
            read_line(&mut reader).await.expect("line"),
            Some(b"one\n".to_vec())
        );
        assert_eq!(
            read_line(&mut reader).await.expect("line"),
            Some(b"two".to_vec())
        );
        assert_eq!(read_line(&mut reader).await.expect("eof"), None);
    }
}
