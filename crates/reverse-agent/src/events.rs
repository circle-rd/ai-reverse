//! Streams model and status changes to the relay as newline-delimited JSON.

use bytes::Bytes;
use futures_util::stream;
use http_body_util::{BodyExt, StreamBody};
use hyper::body::Frame;
use reverse_core::body::{BodyError, ProxyBody};
use reverse_core::shutdown::triggered;
use reverse_core::status::AgentStatus;
use reverse_core::wire::{AgentEvent, ModelsSnapshot};
use tokio::sync::{mpsc, watch};

/// One event line is bounded like the relay's snapshot read.
const MAX_EVENT_BYTES: usize = 1024 * 1024;
/// Lines waiting for a slow reader; the watches hold the only other copy of the latest value.
const CHANNEL_CAPACITY: usize = 2;

/// The streamed body of one `/_agent/events` response.
///
/// The producer keeps only the latest value of each watch, so a relay that stops reading
/// cannot grow the agent's memory: it blocks the send and the watches coalesce.
#[must_use]
pub fn body(
    models: watch::Receiver<ModelsSnapshot>,
    status: watch::Receiver<AgentStatus>,
    shutdown: watch::Receiver<bool>,
) -> ProxyBody {
    let (lines, receiver) = mpsc::channel::<Bytes>(CHANNEL_CAPACITY);
    tokio::spawn(run(models, status, shutdown, lines));
    let frames = stream::unfold(receiver, |mut receiver| async move {
        receiver
            .recv()
            .await
            .map(|line| (Ok::<Frame<Bytes>, BodyError>(Frame::data(line)), receiver))
    });
    StreamBody::new(frames).boxed_unsync()
}

/// Writes one line per event until the client leaves, the tunnel closes or shutdown starts.
async fn run(
    mut models: watch::Receiver<ModelsSnapshot>,
    mut status: watch::Receiver<AgentStatus>,
    mut shutdown: watch::Receiver<bool>,
    lines: mpsc::Sender<Bytes>,
) {
    let first = AgentEvent::Models(models.borrow_and_update().clone());
    if !send(&lines, &first).await {
        return;
    }
    let first = AgentEvent::Status(status.borrow_and_update().clone());
    if !send(&lines, &first).await {
        return;
    }
    loop {
        tokio::select! {
            result = models.changed() => {
                if result.is_err() {
                    return;
                }
                let event = AgentEvent::Models(models.borrow_and_update().clone());
                if !send(&lines, &event).await {
                    return;
                }
            }
            result = status.changed() => {
                if result.is_err() {
                    return;
                }
                let event = AgentEvent::Status(status.borrow_and_update().clone());
                if !send(&lines, &event).await {
                    return;
                }
            }
            () = triggered(&mut shutdown) => return,
            () = lines.closed() => return,
        }
    }
}

/// Queues one line; `false` means the reader is gone.
async fn send(lines: &mpsc::Sender<Bytes>, event: &AgentEvent) -> bool {
    let mut line = match serde_json::to_vec(event) {
        Ok(line) => line,
        Err(error) => {
            tracing::error!(%error, "events.serialize_failed");
            return true;
        }
    };
    if line.len() > MAX_EVENT_BYTES {
        tracing::error!(
            bytes = line.len(),
            limit = MAX_EVENT_BYTES,
            "events.line_too_large"
        );
        return true;
    }
    line.push(b'\n');
    lines.send(Bytes::from(line)).await.is_ok()
}

#[cfg(test)]
mod tests {
    use super::*;
    use reverse_core::status::EngineStatus;
    use std::time::Duration;
    use tokio::time::timeout;

    fn model_snapshot(revision: u64) -> ModelsSnapshot {
        ModelsSnapshot {
            revision,
            engine_available: true,
            models: Vec::new(),
        }
    }

    fn status_sample(at: u64) -> AgentStatus {
        let mut status = AgentStatus::initial();
        status.sampled_at = at;
        status.engine = EngineStatus {
            available: true,
            ..status.engine
        };
        status
    }

    fn parse(line: &[u8]) -> AgentEvent {
        assert_eq!(line.last(), Some(&b'\n'));
        serde_json::from_slice(&line[..line.len() - 1]).unwrap()
    }

    #[tokio::test]
    async fn a_connection_starts_with_both_current_values_then_follows_changes() {
        let (models, models_rx) = watch::channel(model_snapshot(1));
        let (status, status_rx) = watch::channel(status_sample(10));
        let (_stop, shutdown) = reverse_core::shutdown::channel();
        let (lines, mut receiver) = mpsc::channel(4);
        let task = tokio::spawn(run(models_rx, status_rx, shutdown, lines));

        assert!(
            matches!(parse(&receiver.recv().await.unwrap()), AgentEvent::Models(s) if s.revision == 1)
        );
        assert!(
            matches!(parse(&receiver.recv().await.unwrap()), AgentEvent::Status(s) if s.sampled_at == 10)
        );

        models.send(model_snapshot(2)).unwrap();
        let event = timeout(Duration::from_secs(1), receiver.recv())
            .await
            .unwrap()
            .unwrap();
        assert!(matches!(parse(&event), AgentEvent::Models(s) if s.revision == 2));

        status.send(status_sample(11)).unwrap();
        let event = timeout(Duration::from_secs(1), receiver.recv())
            .await
            .unwrap()
            .unwrap();
        assert!(matches!(parse(&event), AgentEvent::Status(s) if s.sampled_at == 11));

        drop(receiver);
        timeout(Duration::from_secs(1), task)
            .await
            .unwrap()
            .unwrap();
    }

    #[tokio::test]
    async fn a_slow_reader_cannot_grow_the_queue_beyond_its_bound() {
        let (models, models_rx) = watch::channel(model_snapshot(0));
        let (_status, status_rx) = watch::channel(status_sample(0));
        let (_stop, shutdown) = reverse_core::shutdown::channel();
        let (lines, mut receiver) = mpsc::channel(2);
        let task = tokio::spawn(run(models_rx, status_rx, shutdown, lines));

        for revision in 1..50 {
            models.send(model_snapshot(revision)).unwrap();
        }
        let mut seen = Vec::new();
        while let Ok(Some(line)) = timeout(Duration::from_millis(100), receiver.recv()).await {
            seen.push(parse(&line));
        }
        let revisions: Vec<u64> = seen
            .into_iter()
            .filter_map(|event| match event {
                AgentEvent::Models(snapshot) => Some(snapshot.revision),
                AgentEvent::Status(_) => None,
            })
            .collect();
        assert!(
            revisions.len() <= 4,
            "coalescing keeps the queue bounded: {revisions:?}"
        );
        assert_eq!(
            revisions.last(),
            Some(&49),
            "the reader still receives the latest value"
        );

        drop(receiver);
        timeout(Duration::from_secs(1), task)
            .await
            .unwrap()
            .unwrap();
    }

    #[tokio::test]
    async fn the_stream_ends_when_shutdown_is_requested() {
        let (_models, models_rx) = watch::channel(model_snapshot(0));
        let (_status, status_rx) = watch::channel(status_sample(0));
        let (stop, shutdown) = reverse_core::shutdown::channel();
        let (lines, mut receiver) = mpsc::channel(4);
        let task = tokio::spawn(run(models_rx, status_rx, shutdown, lines));

        let _ = receiver.recv().await;
        let _ = receiver.recv().await;
        stop.send(true).unwrap();
        timeout(Duration::from_secs(1), task)
            .await
            .unwrap()
            .unwrap();
        assert!(receiver.recv().await.is_none());
    }

    #[test]
    fn a_serialized_line_is_valid_ndjson() {
        let event = AgentEvent::Models(model_snapshot(3));
        let line = serde_json::to_vec(&event).unwrap();
        assert!(line.len() < MAX_EVENT_BYTES);
        assert!(!line.contains(&b'\n'));
    }
}
