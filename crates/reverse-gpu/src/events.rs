//! NDJSON framing of job events, bounded to the wire frame cap.

use bytes::Bytes;
use futures_util::stream;
use http_body_util::{BodyExt, StreamBody};
use hyper::body::Frame;
use reverse_core::body::{BodyError, ProxyBody};
use reverse_core::wire::{GPU_MAX_FRAME_BYTES, GpuEvent};
use tokio::sync::mpsc;

/// Encodes one event as a newline-terminated JSON line. An event whose framed
/// form would exceed the cap is replaced by a small error event rather than
/// truncating structured JSON.
#[must_use]
pub fn encode(event: &GpuEvent) -> Vec<u8> {
    match serde_json::to_vec(event) {
        Ok(mut line) if line.len() < GPU_MAX_FRAME_BYTES => {
            line.push(b'\n');
            line
        }
        Ok(_) | Err(_) => {
            let fallback = GpuEvent::Error {
                ename: "FrameTooLarge".to_owned(),
                evalue: "an event exceeded the frame limit".to_owned(),
                traceback: Vec::new(),
            };
            let mut line = serde_json::to_vec(&fallback).unwrap_or_else(|_| {
                b"{\"type\":\"error\",\"ename\":\"Encode\",\"evalue\":\"failed\",\"traceback\":[]}"
                    .to_vec()
            });
            line.push(b'\n');
            line
        }
    }
}

/// Streams encoded events as an `application/x-ndjson` body.
///
/// Dropping the body drops the receiver; that alone does not stop the sandbox.
/// The job keeps running on its GPU until the sandbox exits or the runner is
/// told to cancel; see `jobs::JobManager`.
#[must_use]
pub fn body(events: mpsc::Receiver<GpuEvent>) -> ProxyBody {
    let frames = stream::unfold(events, |mut events| async move {
        let event = events.recv().await?;
        Some((
            Ok::<_, BodyError>(Frame::data(Bytes::from(encode(&event)))),
            events,
        ))
    });
    StreamBody::new(frames).boxed_unsync()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn frames_are_one_json_line_each() {
        let (tx, rx) = mpsc::channel(2);
        tx.send(GpuEvent::Stdout {
            text: "hello".to_owned(),
        })
        .await
        .expect("send");
        tx.send(GpuEvent::Done { billed_seconds: 3 })
            .await
            .expect("send");
        drop(tx);
        let bytes = body(rx).collect().await.expect("body").to_bytes();
        let text = std::str::from_utf8(&bytes).expect("utf8");
        let lines: Vec<&str> = text.lines().collect();
        assert_eq!(lines.len(), 2);
        assert_eq!(lines[0], r#"{"type":"stdout","text":"hello"}"#);
        assert_eq!(lines[1], r#"{"type":"done","billedSeconds":3}"#);
    }

    #[test]
    fn an_oversized_event_becomes_a_small_error_frame() {
        let event = GpuEvent::Stdout {
            text: "x".repeat(GPU_MAX_FRAME_BYTES + 1),
        };
        let line = encode(&event);
        assert!(line.len() <= GPU_MAX_FRAME_BYTES + 1);
        let parsed: GpuEvent = serde_json::from_slice(&line).expect("event");
        assert!(matches!(parsed, GpuEvent::Error { ename, .. } if ename == "FrameTooLarge"));
    }
}
