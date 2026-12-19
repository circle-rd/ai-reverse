//! Reads load and capacity from the local inference engine's Prometheus metrics.
//!
//! The engine family is recognised from the metric prefix, so nothing has to be configured.
//! When the engine serves no metrics every reading stays [`UNKNOWN`] and a hint tells the
//! operator how to turn them on.

use std::collections::{BTreeMap, VecDeque};
use std::time::{Duration, Instant};

use http::StatusCode;
use reverse_core::status::{EngineHint, EngineKind, UNKNOWN, UNKNOWN_F64};
use serde::Deserialize;

use crate::upstream::Upstream;

const PROBE_BUDGET: Duration = Duration::from_secs(3);
const MAX_METRICS_BYTES: usize = 4 * 1024 * 1024;
const MAX_SMALL_BYTES: usize = 64 * 1024;
/// vLLM counters only move while it generates; a window keeps the reported speed meaningful.
const RATE_WINDOW: Duration = Duration::from_secs(30);

/// One reading of the engine.
#[derive(Debug, Clone, PartialEq)]
pub struct Reading {
    pub kind: EngineKind,
    pub version: Option<String>,
    pub metrics_enabled: bool,
    pub max_slots: i32,
    pub running: i32,
    pub queued: i32,
    pub tokens_per_second: f64,
}

impl Reading {
    fn unread() -> Self {
        Self {
            kind: EngineKind::Unknown,
            version: None,
            metrics_enabled: false,
            max_slots: UNKNOWN,
            running: UNKNOWN,
            queued: UNKNOWN,
            tokens_per_second: UNKNOWN_F64,
        }
    }

    /// The reading of an engine that does not answer.
    #[must_use]
    pub fn unavailable(operator_slots: Option<i32>) -> Self {
        let mut reading = Self::unread();
        if let Some(slots) = operator_slots {
            reading.max_slots = slots;
        }
        reading
    }

    /// The hint that explains a missing figure, if any.
    #[must_use]
    pub fn hint(&self) -> Option<EngineHint> {
        if !self.metrics_enabled {
            Some(EngineHint::MetricsDisabled)
        } else if self.max_slots == UNKNOWN {
            Some(EngineHint::CapacityNotExposed)
        } else {
            None
        }
    }
}

/// What earlier probes learned, so an engine that lacks an endpoint is not asked again.
#[derive(Debug, Default)]
pub struct Memo {
    props_supported: Option<bool>,
    version_tried: bool,
    version: Option<String>,
    /// vLLM generation-token counters over the rate window, oldest first.
    vllm_tokens: VecDeque<(Instant, f64)>,
    /// Whether a counter was read before; an empty window then means idle, not unread.
    vllm_seen: bool,
    /// TEI `/info` is read once to keep its capacity and version in the live status.
    tei_info_supported: Option<bool>,
    tei_max_slots: Option<i32>,
    tei_version: Option<String>,
}

impl Memo {
    /// Forgets everything: the engine may come back as a different server.
    pub fn reset(&mut self) {
        *self = Self::default();
    }

    /// Turns a monotonic generation counter into a speed over the last [`RATE_WINDOW`].
    ///
    /// The counter only moves while the engine generates, so the window keeps the figure
    /// meaningful between requests and lets it fall back to zero after the window passes.
    fn token_rate(&mut self, total: f64, now: Instant) -> f64 {
        if self
            .vllm_tokens
            .back()
            .is_some_and(|(_, previous)| total < *previous)
        {
            self.vllm_tokens.clear();
        }
        let first_reading = !self.vllm_seen;
        self.vllm_seen = true;
        self.vllm_tokens.push_back((now, total));
        while self
            .vllm_tokens
            .front()
            .is_some_and(|(at, _)| now.duration_since(*at) > RATE_WINDOW)
        {
            self.vllm_tokens.pop_front();
        }
        let (Some((start, before)), Some((_, latest))) =
            (self.vllm_tokens.front(), self.vllm_tokens.back())
        else {
            return UNKNOWN_F64;
        };
        let seconds = now.duration_since(*start).as_secs_f64();
        if self.vllm_tokens.len() < 2 {
            return if first_reading { UNKNOWN_F64 } else { 0.0 };
        }
        if seconds <= 0.0 {
            UNKNOWN_F64
        } else {
            (latest - before) / seconds
        }
    }
}

/// Reads the engine once. `operator_slots` is the capacity the operator declared, which wins
/// over anything the engine reports.
pub async fn read(upstream: &Upstream, memo: &mut Memo, operator_slots: Option<i32>) -> Reading {
    let mut reading = Reading::unread();

    match upstream
        .get_text("/metrics", MAX_METRICS_BYTES, PROBE_BUDGET)
        .await
    {
        Ok((StatusCode::OK, text)) => {
            let samples = parse_metrics(&text);
            reading.metrics_enabled = !samples.is_empty();
            apply_metrics(&mut reading, &samples, memo, Instant::now());
        }
        Ok((status, _)) => tracing::debug!(status = status.as_u16(), "engine.metrics_unavailable"),
        Err(error) => tracing::debug!(%error, "engine.metrics_failed"),
    }

    if matches!(reading.kind, EngineKind::Unknown | EngineKind::LlamaCpp)
        && memo.props_supported != Some(false)
    {
        match upstream
            .get_text("/props", crate::servers::MAX_PROPS_BYTES, PROBE_BUDGET)
            .await
        {
            Ok((StatusCode::OK, text)) => match parse_props(&text) {
                Some(props) => {
                    memo.props_supported = Some(true);
                    reading.kind = EngineKind::LlamaCpp;
                    reading.max_slots = props.slots;
                    memo.version = props.version;
                }
                None => memo.props_supported = Some(false),
            },
            Ok(_) => memo.props_supported = Some(false),
            Err(error) => tracing::debug!(%error, "engine.props_failed"),
        }
    }

    if reading.kind == EngineKind::Unknown && memo.props_supported == Some(false) {
        if memo.tei_info_supported == Some(true) {
            reading.max_slots = memo.tei_max_slots.unwrap_or(UNKNOWN);
            memo.version.clone_from(&memo.tei_version);
        } else if memo.tei_info_supported.is_none() {
            match upstream
                .get_text("/info", MAX_SMALL_BYTES, PROBE_BUDGET)
                .await
            {
                Ok((StatusCode::OK, text)) => {
                    match serde_json::from_str::<serde_json::Value>(&text) {
                        Ok(info) if crate::servers::tei::is_info(&info) => {
                            memo.tei_info_supported = Some(true);
                            memo.tei_max_slots =
                                crate::servers::tei::max_concurrent_requests(&info);
                            memo.tei_version = crate::servers::tei::version(&info);
                            reading.max_slots = memo.tei_max_slots.unwrap_or(UNKNOWN);
                            memo.version.clone_from(&memo.tei_version);
                        }
                        _ => memo.tei_info_supported = Some(false),
                    }
                }
                Ok(_) => memo.tei_info_supported = Some(false),
                Err(error) => tracing::debug!(%error, "engine.tei_info_failed"),
            }
        }
    }

    if !memo.version_tried && matches!(reading.kind, EngineKind::Sglang | EngineKind::Vllm) {
        memo.version_tried = true;
        if let Ok((StatusCode::OK, text)) = upstream
            .get_text("/version", MAX_SMALL_BYTES, PROBE_BUDGET)
            .await
        {
            memo.version = parse_version(&text);
        }
    }
    reading.version.clone_from(&memo.version);

    if let Some(slots) = operator_slots {
        reading.max_slots = slots;
    }
    reading
}

fn apply_metrics(
    reading: &mut Reading,
    samples: &BTreeMap<String, f64>,
    memo: &mut Memo,
    now: Instant,
) {
    let gauge = |name: &str| samples.get(name).copied();
    let count = |name: &str| gauge(name).map_or(UNKNOWN, to_count);
    let rate = |name: &str| gauge(name).map_or(UNKNOWN_F64, |v| v.max(0.0));
    if samples.keys().any(|name| name.starts_with("sglang:")) {
        reading.kind = EngineKind::Sglang;
        reading.running = count("sglang:num_running_reqs");
        reading.queued = count("sglang:num_queue_reqs");
        reading.tokens_per_second = rate("sglang:gen_throughput");
    } else if samples.keys().any(|name| name.starts_with("vllm:")) {
        reading.kind = EngineKind::Vllm;
        reading.running = count("vllm:num_requests_running");
        reading.queued = count("vllm:num_requests_waiting");
        // vLLM exposes no throughput gauge in the versions we support: derive it from the
        // monotonic generation-token counter, or use the gauge when a newer build adds one.
        reading.tokens_per_second = match gauge("vllm:avg_generation_throughput_toks_per_s") {
            Some(value) => value.max(0.0),
            None => gauge("vllm:generation_tokens_total")
                .map_or(UNKNOWN_F64, |total| memo.token_rate(total, now)),
        };
    } else if samples.keys().any(|name| name.starts_with("llamacpp:")) {
        reading.kind = EngineKind::LlamaCpp;
        reading.running = count("llamacpp:requests_processing");
        reading.queued = count("llamacpp:requests_deferred");
        reading.tokens_per_second = rate("llamacpp:predicted_tokens_seconds");
    } else if samples.keys().any(|name| name.starts_with("te_")) {
        reading.queued = count("te_queue_size");
    }
}

#[allow(clippy::cast_possible_truncation)]
fn to_count(value: f64) -> i32 {
    value.round().clamp(0.0, f64::from(i32::MAX)) as i32
}

/// Parses the Prometheus text format into the largest value seen per metric name.
///
/// Labels are dropped: engines repeat the same gauge once per tensor-parallel rank and every
/// rank reports the same load, so the maximum is the figure, not the sum.
fn parse_metrics(text: &str) -> BTreeMap<String, f64> {
    let mut samples = BTreeMap::new();
    for line in text.lines() {
        let line = line.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        let Some(end) = line.find(['{', ' ']) else {
            continue;
        };
        let (name, rest) = line.split_at(end);
        let rest = rest.rsplit_once('}').map_or(rest, |(_, after)| after);
        let Some(value) = rest
            .split_whitespace()
            .next()
            .and_then(|raw| raw.parse::<f64>().ok())
            .filter(|value| value.is_finite())
        else {
            continue;
        };
        samples
            .entry(name.to_owned())
            .and_modify(|seen: &mut f64| *seen = seen.max(value))
            .or_insert(value);
    }
    samples
}

struct Props {
    slots: i32,
    version: Option<String>,
}

#[derive(Deserialize)]
struct PropsBody {
    total_slots: u32,
    #[serde(default)]
    build_info: Option<String>,
}

fn parse_props(text: &str) -> Option<Props> {
    let body: PropsBody = serde_json::from_str(text).ok()?;
    Some(Props {
        slots: i32::try_from(body.total_slots).ok()?,
        version: body.build_info.and_then(|v| bounded(&v)),
    })
}

#[derive(Deserialize)]
struct VersionBody {
    version: String,
}

fn parse_version(text: &str) -> Option<String> {
    let body: VersionBody = serde_json::from_str(text).ok()?;
    bounded(&body.version)
}

/// A version is shown to people, so it stays short and printable.
fn bounded(raw: &str) -> Option<String> {
    let value = raw.trim();
    (!value.is_empty() && value.len() <= 64 && value.chars().all(|c| !c.is_control()))
        .then(|| value.to_owned())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_support::upstream_serving;

    // Taken from an SGLang 0.5 server started with `--enable-metrics`.
    const SGLANG: &str = r#"# HELP sglang:num_running_reqs The number of running requests.
# TYPE sglang:num_running_reqs gauge
sglang:num_running_reqs{engine_type="unified",model_name="m",tp_rank="0"} 3.0
sglang:num_queue_reqs{engine_type="unified",model_name="m",tp_rank="0"} 1.0
sglang:gen_throughput{engine_type="unified",model_name="m",tp_rank="0"} 41.5
sglang:max_total_num_tokens{engine_type="unified",model_name="m",tp_rank="0"} 375680.0
"#;

    fn reading(text: &str) -> Reading {
        let mut reading = Reading::unread();
        reading.metrics_enabled = true;
        apply_metrics(
            &mut reading,
            &parse_metrics(text),
            &mut Memo::default(),
            Instant::now(),
        );
        reading
    }

    #[test]
    fn sglang_load_is_read_from_its_gauges() {
        let r = reading(SGLANG);
        assert_eq!(r.kind, EngineKind::Sglang);
        assert_eq!((r.running, r.queued), (3, 1));
        assert!((r.tokens_per_second - 41.5).abs() < f64::EPSILON);
        assert_eq!(r.max_slots, UNKNOWN);
        assert_eq!(r.hint(), Some(EngineHint::CapacityNotExposed));
    }

    #[test]
    fn llama_cpp_load_is_read_from_its_gauges() {
        let r = reading(
            "llamacpp:requests_processing 1\nllamacpp:requests_deferred 2\nllamacpp:predicted_tokens_seconds 17.25\n",
        );
        assert_eq!(r.kind, EngineKind::LlamaCpp);
        assert_eq!((r.running, r.queued), (1, 2));
    }

    #[test]
    fn vllm_load_is_read_from_its_gauges() {
        let r = reading(
            "vllm:num_requests_running{model_name=\"m\"} 5.0\nvllm:num_requests_waiting{model_name=\"m\"} 0.0\n",
        );
        assert_eq!(r.kind, EngineKind::Vllm);
        assert_eq!((r.running, r.queued), (5, 0));
        assert!(r.tokens_per_second < 0.0);
    }

    #[test]
    fn vllm_throughput_is_derived_from_its_generation_counter() {
        let mut memo = Memo::default();
        let start = Instant::now();
        let mut first = Reading::unread();
        apply_metrics(
            &mut first,
            &parse_metrics("vllm:generation_tokens_total{model_name=\"m\"} 1000.0\n"),
            &mut memo,
            start,
        );
        assert_eq!(first.tokens_per_second, UNKNOWN_F64);
        let mut second = Reading::unread();
        apply_metrics(
            &mut second,
            &parse_metrics("vllm:generation_tokens_total{model_name=\"m\"} 1100.0\n"),
            &mut memo,
            start + Duration::from_secs(2),
        );
        assert!((second.tokens_per_second - 50.0).abs() < 1e-9);
    }

    #[test]
    fn vllm_speed_is_a_window_that_falls_back_to_zero_when_generation_stops() {
        let mut memo = Memo::default();
        let start = Instant::now();
        assert_eq!(memo.token_rate(1000.0, start), UNKNOWN_F64);
        assert!((memo.token_rate(1100.0, start + Duration::from_secs(2)) - 50.0).abs() < 1e-9);
        assert!((memo.token_rate(1100.0, start + Duration::from_secs(4)) - 25.0).abs() < 1e-9);
        assert_eq!(
            memo.token_rate(1100.0, start + Duration::from_secs(40)),
            0.0
        );
    }

    #[test]
    fn ranks_repeating_one_gauge_are_not_summed() {
        let samples = parse_metrics(
            "sglang:num_running_reqs{tp_rank=\"0\"} 4.0\nsglang:num_running_reqs{tp_rank=\"1\"} 4.0\n",
        );
        assert!((samples["sglang:num_running_reqs"] - 4.0).abs() < f64::EPSILON);
    }

    #[test]
    fn metrics_without_a_known_prefix_identify_no_engine() {
        let r = reading("process_cpu_seconds_total 12.5\n");
        assert_eq!(r.kind, EngineKind::Unknown);
        assert_eq!(r.running, UNKNOWN);
    }

    #[test]
    fn a_missing_gauge_is_unknown_not_zero() {
        let r = reading("sglang:num_running_reqs 2\n");
        assert_eq!(r.queued, UNKNOWN);
    }

    #[test]
    fn nan_and_garbage_samples_are_ignored() {
        let samples = parse_metrics("sglang:num_running_reqs NaN\nnot a metric line\n# comment\n");
        assert!(samples.is_empty());
    }

    #[test]
    fn disabled_metrics_hint_how_to_enable_them() {
        assert_eq!(Reading::unread().hint(), Some(EngineHint::MetricsDisabled));
        let mut known = reading(SGLANG);
        known.max_slots = 8;
        assert_eq!(known.hint(), None);
    }

    #[test]
    fn llama_cpp_props_give_the_slot_count() {
        let props = parse_props(r#"{"total_slots": 4, "build_info": "b6000-abc"}"#).unwrap();
        assert_eq!(props.slots, 4);
        assert_eq!(props.version.as_deref(), Some("b6000-abc"));
        assert!(parse_props(r#"{"model": "x"}"#).is_none());
    }

    #[test]
    fn a_version_with_control_characters_is_dropped() {
        assert_eq!(
            parse_version(r#"{"version":"0.5.1"}"#).as_deref(),
            Some("0.5.1")
        );
        assert_eq!(parse_version("{\"version\":\"1\\u0007\"}"), None);
    }

    #[tokio::test]
    async fn tei_info_reports_capacity_and_version_without_claiming_generation_speed() {
        let upstream = upstream_serving(&[
            ("/metrics", 200, "te_queue_size 2\n"),
            (
                "/info",
                200,
                r#"{"served_model_name":"pplx-embed-v1-0.6b","model_type":{"embedding":{"pooling":"mean"}},"max_input_length":2048,"max_concurrent_requests":512,"version":"1.9.4"}"#,
            ),
        ])
        .await;
        let reading = read(&upstream, &mut Memo::default(), None).await;
        assert_eq!(reading.kind, EngineKind::Unknown);
        assert_eq!(reading.max_slots, 512);
        assert_eq!(reading.queued, 2);
        assert_eq!(reading.running, UNKNOWN);
        assert_eq!(reading.tokens_per_second, UNKNOWN_F64);
        assert_eq!(reading.version.as_deref(), Some("1.9.4"));
        assert_eq!(reading.hint(), None);
    }

    #[tokio::test]
    async fn tei_without_prometheus_samples_keeps_capacity_but_reports_metrics_disabled() {
        let upstream = upstream_serving(&[
            ("/metrics", 200, ""),
            (
                "/info",
                200,
                r#"{"served_model_name":"pplx-embed-v1-0.6b","model_type":{"embedding":{"pooling":"mean"}},"max_concurrent_requests":512,"version":"1.9.4"}"#,
            ),
        ])
        .await;
        let reading = read(&upstream, &mut Memo::default(), None).await;
        assert!(!reading.metrics_enabled);
        assert_eq!(reading.max_slots, 512);
        assert_eq!(reading.running, UNKNOWN);
        assert_eq!(reading.queued, UNKNOWN);
        assert_eq!(reading.hint(), Some(EngineHint::MetricsDisabled));
    }

    #[tokio::test]
    async fn an_sglang_engine_is_recognised_and_the_operator_declares_its_capacity() {
        let upstream = upstream_serving(&[
            ("/metrics", 200, SGLANG),
            ("/version", 200, r#"{"version":"0.5.1"}"#),
        ])
        .await;
        let r = read(&upstream, &mut Memo::default(), Some(8)).await;
        assert_eq!(r.kind, EngineKind::Sglang);
        assert_eq!((r.running, r.queued, r.max_slots), (3, 1, 8));
        assert_eq!(r.version.as_deref(), Some("0.5.1"));
        assert_eq!(r.hint(), None);
    }

    #[tokio::test]
    async fn llama_cpp_without_metrics_still_reports_its_slots_and_asks_for_metrics() {
        let upstream = upstream_serving(&[
            ("/metrics", 501, r#"{"error":"metrics disabled"}"#),
            ("/props", 200, r#"{"total_slots":4,"build_info":"b6000"}"#),
        ])
        .await;
        let r = read(&upstream, &mut Memo::default(), None).await;
        assert_eq!(r.kind, EngineKind::LlamaCpp);
        assert_eq!(r.max_slots, 4);
        assert_eq!(r.running, UNKNOWN);
        assert_eq!(r.version.as_deref(), Some("b6000"));
        assert_eq!(r.hint(), Some(EngineHint::MetricsDisabled));
    }

    #[tokio::test]
    async fn a_llama_cpp_props_larger_than_the_small_probe_cap_is_still_read() {
        let template = "x".repeat(200 * 1024);
        let body: &'static str = Box::leak(
            format!(r#"{{"total_slots":1,"build_info":"b13119","chat_template":"{template}"}}"#)
                .into_boxed_str(),
        );
        let routes: &'static [crate::test_support::Route] =
            Box::leak(Box::new([("/metrics", 501, ""), ("/props", 200, body)]));
        let upstream = upstream_serving(routes).await;
        let r = read(&upstream, &mut Memo::default(), None).await;
        assert_eq!(r.kind, EngineKind::LlamaCpp);
        assert_eq!(r.max_slots, 1);
        assert_eq!(r.version.as_deref(), Some("b13119"));
    }

    #[tokio::test]
    async fn a_silent_engine_is_unknown_with_a_hint_and_is_not_asked_for_props_twice() {
        let upstream = upstream_serving(&[]).await;
        let mut memo = Memo::default();
        let r = read(&upstream, &mut memo, None).await;
        assert_eq!(r.kind, EngineKind::Unknown);
        assert_eq!(r.max_slots, UNKNOWN);
        assert_eq!(r.hint(), Some(EngineHint::MetricsDisabled));
        assert_eq!(memo.props_supported, Some(false));
    }
}
