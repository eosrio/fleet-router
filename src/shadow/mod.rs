//! Non-blocking dual-client SHiP shadow comparator runtime.
//!
//! Compares a reference primary SHiP stream against a candidate shadow SHiP
//! endpoint (such as `antelope-node`) without routing client traffic to the
//! shadow or applying backpressure to production sessions.
//!
//! Supports two modes:
//! - `probe` (default): comparator opens its own dedicated SHiP link to the
//!   configured primary server. Zero impact on production client sessions.
//! - `tee` (opt-in): taps one sampled production client session via a bounded,
//!   non-blocking `try_send` + byte budget.

pub mod compare;
pub mod report;

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant};

use bytes::Bytes;
use futures::{SinkExt, StreamExt};
use serde::Serialize;
use tokio::sync::{broadcast, mpsc, watch};
use tokio::time::{sleep, timeout};
use tokio_tungstenite::{
    connect_async_with_config, tungstenite::Message, MaybeTlsStream, WebSocketStream,
};

use crate::abi::{accept_upstream_abi, AbiEntry};
use crate::fleet::{Histogram, HistogramSnapshot};
use crate::models::{dial_url, ResolvedShadow, ShadowMode};
use crate::shadow::compare::{sha256_hex, Comparator, ComparatorConfig, ComparatorStats};
use crate::shadow::report::{
    BlockDivergence, BlockRange, EndpointTelemetry, ShadowReportMeta, ShipDiffReport,
    SHIP_DIFF_FIELDS, SHIP_DIFF_REPORT_SCHEMA,
};
use crate::ship::wire::{
    self, classify_upstream, decode_status, encode_ack, encode_blocks_request,
    encode_status_request, BlocksRequest, DecodedStatus, ResultHead, UpstreamMsg,
};
use crate::ship::BlockPos;
use crate::tasks::{hex_32, upstream_ws_config};
use crate::telemetry::{self, Event, EventKind, Level};

/// Initial credit window requested on comparator-owned SHiP links.
const LINK_MAX_IN_FLIGHT: u32 = 64;

/// Minimum interval between `EventKind::ShadowDivergence` telemetry events per listener.
const DIVERGENCE_EVENT_MIN_INTERVAL: Duration = Duration::from_secs(1);

/// Maximum reconnect backoff (ms).
const MAX_BACKOFF_MS: u64 = 30_000;

/// Maximum small frame size copied into an independent buffer before handoff in tee mode
/// so the session's `FastWs` read buffer can reclaim immediately.
pub const TEE_COPY_MAX: usize = 64 * 1024;

type ShadowWs = WebSocketStream<MaybeTlsStream<tokio::net::TcpStream>>;

/// Target stream parameters shared from the primary side (probe or tee) to the shadow link.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct StreamTarget {
    pub generation: u64,
    pub v1: bool,
    pub start: u32,
    pub irreversible_only: bool,
    pub fetch_block: bool,
    pub fetch_traces: bool,
    pub fetch_deltas: bool,
    pub fetch_finality_data: bool,
}

struct InboundFrame {
    frame: Bytes,
    head: ResultHead,
    recv: Instant,
    accounted_bytes: usize,
}

#[derive(Clone)]
struct AbiSnapshot {
    sha256: String,
    fp: u64,
}

#[derive(Default)]
struct SideTelemetryTracker {
    url: String,
    resolved_addr: String,
    connect_ms: f64,
    status_rtt_ms: f64,
    abi: Option<AbiSnapshot>,
    head_block_num: u32,
    head_block_id: [u8; 32],
    last_irreversible_block_num: u32,
    available: BlockRange,
    messages: u64,
    payload_bytes: u64,
    stream_started: Option<Instant>,
    last_arrival: Option<Instant>,
    first_block_ms: Option<f64>,
    inter_arrival_count: u64,
    inter_arrival_sum_ms: f64,
    inter_arrival_max_ms: f64,
}

impl SideTelemetryTracker {
    fn new(url: String) -> Self {
        Self {
            url,
            ..Self::default()
        }
    }

    fn reset_window(&mut self) {
        self.messages = 0;
        self.payload_bytes = 0;
        self.stream_started = None;
        self.last_arrival = None;
        self.first_block_ms = None;
        self.inter_arrival_count = 0;
        self.inter_arrival_sum_ms = 0.0;
        self.inter_arrival_max_ms = 0.0;
    }

    fn record_block(
        &mut self,
        h: &ResultHead,
        payload_bytes: u64,
        recv: Instant,
    ) -> Option<Duration> {
        self.head_block_num = h.head.num;
        self.head_block_id = h.head.id;
        self.last_irreversible_block_num = h.lib.num;
        self.messages = self.messages.saturating_add(1);
        self.payload_bytes = self.payload_bytes.saturating_add(payload_bytes);

        let stream_start = *self.stream_started.get_or_insert(recv);
        if self.first_block_ms.is_none() {
            self.first_block_ms = Some(recv.duration_since(stream_start).as_secs_f64() * 1000.0);
        }
        let delta = self
            .last_arrival
            .map(|prev| recv.saturating_duration_since(prev));
        if let Some(d) = delta {
            let ms = d.as_secs_f64() * 1000.0;
            self.inter_arrival_count += 1;
            self.inter_arrival_sum_ms += ms;
            if ms > self.inter_arrival_max_ms {
                self.inter_arrival_max_ms = ms;
            }
        }
        self.last_arrival = Some(recv);
        delta
    }

    fn to_endpoint_telemetry(&self, rewinds: u64) -> EndpointTelemetry {
        let stream_secs = match (self.stream_started, self.last_arrival) {
            (Some(s), Some(e)) => e.saturating_duration_since(s).as_secs_f64(),
            _ => 0.0,
        };
        let blocks_per_sec = if stream_secs > 0.0 {
            self.messages as f64 / stream_secs
        } else {
            0.0
        };
        let mib_per_sec = if stream_secs > 0.0 {
            (self.payload_bytes as f64 / (1024.0 * 1024.0)) / stream_secs
        } else {
            0.0
        };
        EndpointTelemetry {
            url: self.url.clone(),
            resolved_addr: self.resolved_addr.clone(),
            connect_ms: self.connect_ms,
            status_rtt_ms: self.status_rtt_ms,
            abi_sha256: self
                .abi
                .as_ref()
                .map(|a| a.sha256.clone())
                .unwrap_or_default(),
            head_block_num: self.head_block_num,
            head_block_id: hex_32(&self.head_block_id),
            last_irreversible_block_num: self.last_irreversible_block_num,
            available: self.available,
            messages: self.messages,
            payload_bytes: self.payload_bytes,
            rewinds,
            first_block_ms: self.first_block_ms,
            mean_inter_arrival_ms: (self.inter_arrival_count > 0)
                .then(|| self.inter_arrival_sum_ms / self.inter_arrival_count as f64),
            max_inter_arrival_ms: (self.inter_arrival_count > 0)
                .then_some(self.inter_arrival_max_ms),
            stream_secs,
            blocks_per_sec,
            mib_per_sec,
        }
    }
}

struct ShadowLiveState {
    comparator: Comparator,
    started_at: Instant,
    chain_id_primary: Option<[u8; 32]>,
    chain_id_shadow: Option<[u8; 32]>,
    protocol_v1: bool,
    abi_mismatch_warned: bool,
    telemetry_primary: SideTelemetryTracker,
    telemetry_shadow: SideTelemetryTracker,
    last_error: Option<String>,
    last_divergence_event_at: Option<Instant>,
    last_divergence_event_block: Option<u32>,
    suppressed_divergence_events: u64,
    last_finalized_pos: Option<BlockPos>,
    generation: u64,
}

/// Prometheus metrics snapshot for one listener's shadow comparator.
#[derive(Debug, Clone)]
pub struct ShadowMetricSnapshot {
    pub up: bool,
    pub stats: ComparatorStats,
    pub dropped_queue_full: u64,
    pub dropped_byte_budget: u64,
    pub bytes_primary: u64,
    pub bytes_shadow: u64,
    pub frame_latency_primary: HistogramSnapshot,
    pub frame_latency_shadow: HistogramSnapshot,
}

/// Concise per-listener summary returned by `GET /api/v1/shadow` and dashboard feeds.
#[derive(Debug, Clone, Serialize)]
pub struct ShadowSummary {
    pub listener: String,
    pub mode: &'static str,
    pub primary_name: String,
    pub primary_endpoint: String,
    pub shadow_name: String,
    pub shadow_endpoint: String,
    pub up: bool,
    pub blocks_compared: u64,
    pub blocks_identical: u64,
    pub divergent_blocks: u64,
    pub last_divergence_block: Option<u32>,
    pub head_primary: u32,
    pub head_shadow: u32,
    pub lag_blocks: i64,
    pub dropped_queue_full: u64,
    pub dropped_byte_budget: u64,
    pub evicted_primary: u64,
    pub evicted_shadow: u64,
    pub rewinds_primary: u64,
    pub rewinds_shadow: u64,
    pub field_divergence_counts: BTreeMap<String, u64>,
    pub recent_divergences: Vec<BlockDivergence>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub sampled_session: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub last_error: Option<String>,
}

/// Shared handle to a running per-listener shadow comparator.
pub struct ShadowHandle {
    listener: String,
    config: ResolvedShadow,
    expected_chain_id: Option<[u8; 32]>,
    up: AtomicBool,
    dropped_queue_full: AtomicU64,
    dropped_byte_budget: AtomicU64,
    bytes_primary: AtomicU64,
    bytes_shadow: AtomicU64,
    frame_latency_primary: Histogram,
    frame_latency_shadow: Histogram,
    in_flight_bytes: AtomicUsize,
    tee_claimed: AtomicBool,
    tee_session_id: AtomicU64,
    tee_generation: AtomicU64,
    primary_tx: mpsc::Sender<InboundFrame>,
    target_tx: watch::Sender<Option<StreamTarget>>,
    state: Mutex<ShadowLiveState>,
}

impl ShadowHandle {
    fn lock_state(&self) -> MutexGuard<'_, ShadowLiveState> {
        self.state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    /// Spawn the shadow comparator task(s) for one listener.
    pub fn spawn(
        listener: String,
        config: ResolvedShadow,
        expected_chain_id: Option<[u8; 32]>,
        max_message_bytes: usize,
        connect_timeout_ms: u64,
        stop: broadcast::Receiver<()>,
    ) -> Arc<Self> {
        let (primary_tx, primary_rx) = mpsc::channel(config.queue_frames.max(1));
        let (shadow_tx, shadow_rx) = mpsc::channel(config.queue_frames.max(1));
        let (target_tx, target_rx) = watch::channel(None);

        let cmp_cfg = ComparatorConfig {
            max_pending_blocks: config.max_pending_blocks,
            max_pending_bytes: config.queue_bytes,
            report_divergences: config.report_divergences,
            fields: config.fields,
        };
        let primary_url = dial_url(&config.primary_endpoint);
        let shadow_url = dial_url(&config.shadow_endpoint);

        let handle = Arc::new(Self {
            listener: listener.clone(),
            config: config.clone(),
            expected_chain_id,
            up: AtomicBool::new(false),
            dropped_queue_full: AtomicU64::new(0),
            dropped_byte_budget: AtomicU64::new(0),
            bytes_primary: AtomicU64::new(0),
            bytes_shadow: AtomicU64::new(0),
            frame_latency_primary: Histogram::default(),
            frame_latency_shadow: Histogram::default(),
            in_flight_bytes: AtomicUsize::new(0),
            tee_claimed: AtomicBool::new(false),
            tee_session_id: AtomicU64::new(0),
            tee_generation: AtomicU64::new(0),
            primary_tx,
            target_tx,
            state: Mutex::new(ShadowLiveState {
                comparator: Comparator::new(cmp_cfg),
                started_at: Instant::now(),
                chain_id_primary: expected_chain_id,
                chain_id_shadow: None,
                protocol_v1: true,
                abi_mismatch_warned: false,
                telemetry_primary: SideTelemetryTracker::new(primary_url),
                telemetry_shadow: SideTelemetryTracker::new(shadow_url),
                last_error: None,
                last_divergence_event_at: None,
                last_divergence_event_block: None,
                suppressed_divergence_events: 0,
                last_finalized_pos: None,
                generation: 1,
            }),
        });

        let stop_cmp = stop.resubscribe();
        let h_cmp = handle.clone();
        tokio::spawn(async move {
            run_comparator_loop(h_cmp, primary_rx, shadow_rx, stop_cmp).await;
        });

        let stop_shadow = stop.resubscribe();
        let h_shadow = handle.clone();
        tokio::spawn(async move {
            run_shadow_link(
                h_shadow,
                shadow_tx,
                target_rx,
                max_message_bytes,
                connect_timeout_ms,
                stop_shadow,
            )
            .await;
        });

        if config.mode == ShadowMode::Probe {
            let h_primary = handle.clone();
            tokio::spawn(async move {
                run_probe_primary_link(h_primary, max_message_bytes, connect_timeout_ms, stop)
                    .await;
            });
        }

        handle
    }

    /// Non-blocking handoff of one primary block result into the comparator queue.
    ///
    /// Never awaits; drops and counts on byte-budget or channel exhaustion.
    pub(crate) fn offer_primary_nonblocking(&self, frame: Bytes, head: ResultHead) -> bool {
        let len = frame.len();
        // Reserve from the bounded byte budget with a compare-exchange loop.
        loop {
            let current = self.in_flight_bytes.load(Ordering::Relaxed);
            let Some(next) = current.checked_add(len) else {
                self.dropped_byte_budget.fetch_add(1, Ordering::Relaxed);
                return false;
            };
            if next > self.config.queue_bytes {
                self.dropped_byte_budget.fetch_add(1, Ordering::Relaxed);
                return false;
            }
            if self
                .in_flight_bytes
                .compare_exchange_weak(current, next, Ordering::AcqRel, Ordering::Relaxed)
                .is_ok()
            {
                break;
            }
        }

        let recv = Instant::now();
        let msg = InboundFrame {
            frame,
            head,
            recv,
            accounted_bytes: len,
        };
        match self.primary_tx.try_send(msg) {
            Ok(()) => {
                self.bytes_primary.fetch_add(len as u64, Ordering::Relaxed);
                true
            }
            Err(_) => {
                self.in_flight_bytes.fetch_sub(len, Ordering::AcqRel);
                self.dropped_queue_full.fetch_add(1, Ordering::Relaxed);
                false
            }
        }
    }

    /// Snapshot for Prometheus metrics rendering.
    pub fn prometheus_snapshot(&self) -> ShadowMetricSnapshot {
        let stats = self.lock_state().comparator.stats();
        ShadowMetricSnapshot {
            up: self.up.load(Ordering::Relaxed),
            stats,
            dropped_queue_full: self.dropped_queue_full.load(Ordering::Relaxed),
            dropped_byte_budget: self.dropped_byte_budget.load(Ordering::Relaxed),
            bytes_primary: self.bytes_primary.load(Ordering::Relaxed),
            bytes_shadow: self.bytes_shadow.load(Ordering::Relaxed),
            frame_latency_primary: self.frame_latency_primary.snapshot(),
            frame_latency_shadow: self.frame_latency_shadow.snapshot(),
        }
    }

    /// Concise summary for `GET /api/v1/shadow` and the dashboard Shadow card.
    pub fn summary(&self) -> ShadowSummary {
        let guard = self.lock_state();
        let stats = guard.comparator.stats();
        let all_divs = guard.comparator.divergences();
        let recent_start = all_divs.len().saturating_sub(10);
        let recent_divergences = all_divs[recent_start..].to_vec();
        let sampled_session =
            if self.config.mode == ShadowMode::Tee && self.tee_claimed.load(Ordering::Relaxed) {
                let sid = self.tee_session_id.load(Ordering::Relaxed);
                (sid > 0).then_some(sid)
            } else {
                None
            };
        ShadowSummary {
            listener: self.listener.clone(),
            mode: self.config.mode.as_str(),
            primary_name: self.config.primary_name.clone(),
            primary_endpoint: self.config.primary_endpoint.clone(),
            shadow_name: self.config.shadow_name.clone(),
            shadow_endpoint: self.config.shadow_endpoint.clone(),
            up: self.up.load(Ordering::Relaxed),
            blocks_compared: stats.blocks_compared,
            blocks_identical: stats.blocks_identical,
            divergent_blocks: stats.divergent_blocks,
            last_divergence_block: stats.last_divergence_block,
            head_primary: stats.head_primary,
            head_shadow: stats.head_shadow,
            lag_blocks: i64::from(stats.head_primary) - i64::from(stats.head_shadow),
            dropped_queue_full: self.dropped_queue_full.load(Ordering::Relaxed),
            dropped_byte_budget: self.dropped_byte_budget.load(Ordering::Relaxed),
            evicted_primary: stats.evicted_primary,
            evicted_shadow: stats.evicted_shadow,
            rewinds_primary: stats.rewinds_primary,
            rewinds_shadow: stats.rewinds_shadow,
            field_divergence_counts: stats.field_divergence_counts,
            recent_divergences,
            sampled_session,
            last_error: guard.last_error.clone(),
        }
    }

    /// Full `antelope-ship-diff/v1` report built from the current comparator window.
    pub fn report(&self) -> ShipDiffReport {
        let active_target = self.target_tx.borrow().clone();
        let guard = self.lock_state();
        let stats = guard.comparator.stats();
        let chain_id = guard
            .chain_id_primary
            .or(guard.chain_id_shadow)
            .or(self.expected_chain_id)
            .unwrap_or([0u8; 32]);
        let abi_identical = match (&guard.telemetry_primary.abi, &guard.telemetry_shadow.abi) {
            (Some(p), Some(s)) => p.sha256 == s.sha256,
            _ => false,
        };
        let protocol_v1 = active_target.as_ref().map_or(guard.protocol_v1, |t| t.v1);
        let protocol = if protocol_v1 { "v1" } else { "v0" }.to_string();
        let overlap = guard
            .telemetry_primary
            .available
            .intersect(&guard.telemetry_shadow.available);
        let range = guard.comparator.compared_range();
        let spring = guard
            .telemetry_primary
            .to_endpoint_telemetry(stats.rewinds_primary);
        let rust = guard
            .telemetry_shadow
            .to_endpoint_telemetry(stats.rewinds_shadow);
        let elapsed_ms = guard.started_at.elapsed().as_secs_f64() * 1000.0;
        let (irreversible_only, fetch_block, fetch_traces, fetch_deltas, fetch_finality_data) =
            match active_target {
                Some(t) => (
                    t.irreversible_only,
                    t.fetch_block,
                    t.fetch_traces,
                    t.fetch_deltas,
                    t.v1 && t.fetch_finality_data,
                ),
                None => (
                    self.config.irreversible_only,
                    self.config.fetch.block,
                    self.config.fetch.traces,
                    self.config.fetch.deltas,
                    protocol_v1 && self.config.fetch.finality_data,
                ),
            };

        ShipDiffReport {
            schema: SHIP_DIFF_REPORT_SCHEMA.to_string(),
            chain_id: hex_32(&chain_id),
            abi_identical,
            protocol,
            overlap,
            range,
            irreversible_only,
            fetch_block,
            fetch_traces,
            fetch_deltas,
            fetch_finality_data,
            blocks_compared: stats.blocks_compared,
            blocks_identical: stats.blocks_identical,
            divergent_blocks: stats.divergent_blocks,
            unmatched_blocks: stats.unmatched_blocks,
            divergences: guard.comparator.divergences(),
            divergences_truncated: stats.divergences_truncated,
            field_divergence_counts: stats.field_divergence_counts,
            bytes_compared: stats.bytes_compared,
            aborted_fail_fast: false,
            arrival_skew_ms_mean: stats.arrival_skew_ms_mean,
            arrival_skew_ms_max_abs: stats.arrival_skew_ms_max_abs,
            spring,
            rust,
            elapsed_ms,
            shadow: Some(ShadowReportMeta {
                listener: self.listener.clone(),
                mode: self.config.mode.as_str().to_string(),
                primary_name: self.config.primary_name.clone(),
                shadow_name: self.config.shadow_name.clone(),
                up: self.up.load(Ordering::Relaxed),
                dropped_queue_full: self.dropped_queue_full.load(Ordering::Relaxed),
                dropped_byte_budget: self.dropped_byte_budget.load(Ordering::Relaxed),
                evicted_primary: stats.evicted_primary,
                evicted_shadow: stats.evicted_shadow,
                skipped_no_this_block: stats.skipped_no_this_block,
                skipped_decode_error: stats.skipped_decode_error,
                skipped_already_finalized: stats.skipped_already_finalized,
                last_error: guard.last_error.clone(),
            }),
        }
    }

    /// Clear comparator counters and divergence ring (`POST /api/v1/shadow/{listener}/reset`).
    pub fn reset(&self) {
        self.dropped_queue_full.store(0, Ordering::Relaxed);
        self.dropped_byte_budget.store(0, Ordering::Relaxed);
        self.bytes_primary.store(0, Ordering::Relaxed);
        self.bytes_shadow.store(0, Ordering::Relaxed);
        let mut guard = self.lock_state();
        guard.comparator.reset();
        guard.started_at = Instant::now();
        guard.telemetry_primary.reset_window();
        guard.telemetry_shadow.reset_window();
        guard.last_divergence_event_at = None;
        guard.last_divergence_event_block = None;
        guard.suppressed_divergence_events = 0;
        guard.last_finalized_pos = None;
    }

    /// Release the currently sampled tee session so the next eligible live session
    /// claims it (`POST /api/v1/shadow/{listener}/resample`). Returns `false` if not in tee mode.
    pub fn resample(&self) -> bool {
        if self.config.mode != ShadowMode::Tee {
            return false;
        }
        self.tee_generation.fetch_add(1, Ordering::AcqRel);
        self.tee_claimed.store(false, Ordering::Release);
        self.tee_session_id.store(0, Ordering::Relaxed);
        let _ = self.target_tx.send(None);
        true
    }

    /// Claim the single tee slot for an open-ended (`end == u32::MAX`) live production
    /// session when this comparator runs in `tee` mode.
    pub fn try_claim_tee(
        self: &Arc<Self>,
        session_id: u64,
        req: &BlocksRequest,
        primary_endpoint: Option<&str>,
    ) -> Option<TeeHandle> {
        if self.config.mode != ShadowMode::Tee || req.end != u32::MAX {
            return None;
        }
        if self
            .tee_claimed
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .is_err()
        {
            return None;
        }
        let generation = self.tee_generation.load(Ordering::Acquire);
        self.tee_session_id.store(session_id, Ordering::Relaxed);
        let target = {
            let mut guard = self.lock_state();
            guard.generation = guard.generation.saturating_add(1);
            guard.protocol_v1 = req.v1;
            if let Some(ep) = primary_endpoint {
                guard.telemetry_primary.url = dial_url(ep);
                guard.telemetry_primary.resolved_addr = ep.to_string();
            }
            guard.telemetry_primary.stream_started = Some(Instant::now());
            StreamTarget {
                generation: guard.generation,
                v1: req.v1,
                start: req.start,
                irreversible_only: req.irreversible_only,
                fetch_block: req.fetch_block,
                fetch_traces: req.fetch_traces,
                fetch_deltas: req.fetch_deltas,
                fetch_finality_data: req.v1 && req.fetch_finality_data,
            }
        };
        let _ = self.target_tx.send(Some(target));
        Some(TeeHandle {
            shadow: Arc::clone(self),
            generation,
        })
    }

    /// Stop accepting frames from any active tee handle (used on shadow reload/shutdown).
    pub fn revoke_tee(&self) {
        self.tee_generation.fetch_add(1, Ordering::AcqRel);
        self.tee_claimed.store(false, Ordering::Release);
        self.tee_session_id.store(0, Ordering::Relaxed);
    }

    fn set_shadow_up(&self, up: bool, reason: Option<String>) {
        let prev = self.up.swap(up, Ordering::AcqRel);
        if up {
            self.lock_state().last_error = None;
            if !prev {
                telemetry::global().emit(
                    Event::new(
                        Level::Info,
                        EventKind::ShadowUp,
                        format!(
                            "shadow '{}' ({}) connected",
                            self.config.shadow_name, self.config.shadow_endpoint
                        ),
                    )
                    .listener(&self.listener)
                    .upstream(&self.config.shadow_endpoint),
                );
            }
        } else {
            let msg = reason
                .clone()
                .unwrap_or_else(|| "shadow disconnected".to_string());
            self.lock_state().last_error = Some(msg.clone());
            if prev || reason.as_deref().is_some_and(|r| r.contains("chain_id")) {
                let level = if msg.contains("chain_id") {
                    Level::Error
                } else {
                    Level::Warn
                };
                telemetry::global().emit(
                    Event::new(
                        level,
                        EventKind::ShadowDown,
                        format!(
                            "shadow '{}' ({}): {msg}",
                            self.config.shadow_name, self.config.shadow_endpoint
                        ),
                    )
                    .listener(&self.listener)
                    .upstream(&self.config.shadow_endpoint),
                );
            }
        }
    }

    fn emit_divergence_events(&self, divergences: Vec<BlockDivergence>) {
        let now = Instant::now();
        for div in divergences {
            let should_emit = {
                let mut guard = self.lock_state();
                let same_block = guard.last_divergence_event_block == Some(div.block_num);
                let rate_limited = guard.last_divergence_event_at.is_some_and(|t| {
                    now.saturating_duration_since(t) < DIVERGENCE_EVENT_MIN_INTERVAL
                });
                if same_block || rate_limited {
                    guard.suppressed_divergence_events += 1;
                    false
                } else {
                    guard.last_divergence_event_at = Some(now);
                    guard.last_divergence_event_block = Some(div.block_num);
                    true
                }
            };
            if should_emit {
                let detail = if let Some(first) = div.fields.first() {
                    match first.first_diff_offset {
                        Some(off) => {
                            format!(
                                "block {}: {} differs at offset {off}",
                                div.block_num, first.field
                            )
                        }
                        None => {
                            format!("block {}: {} presence differs", div.block_num, first.field)
                        }
                    }
                } else {
                    format!("block {}: divergence detected", div.block_num)
                };
                tracing::error!(
                    listener = %self.listener,
                    shadow = %self.config.shadow_endpoint,
                    block = div.block_num,
                    fields = div.fields.len(),
                    "{detail}"
                );
                telemetry::global().emit(
                    Event::new(Level::Error, EventKind::ShadowDivergence, detail)
                        .listener(&self.listener)
                        .upstream(&self.config.shadow_endpoint),
                );
            }
        }
    }
}

/// Non-blocking handle held by the single sampled production session in `tee` mode.
///
/// Dropping the handle releases the tee slot so the next eligible live session can
/// claim it. Every method is strictly non-blocking (never awaits).
pub struct TeeHandle {
    shadow: Arc<ShadowHandle>,
    generation: u64,
}

impl TeeHandle {
    /// Whether this handle is still the active sampled session (not revoked by `resample` or reload).
    #[inline]
    pub fn is_active(&self) -> bool {
        self.shadow.tee_generation.load(Ordering::Acquire) == self.generation
    }

    /// Hand off one unpatched primary block frame into the comparator queue without ever awaiting.
    #[inline]
    pub fn offer(&self, frame: Bytes, head: ResultHead) -> bool {
        if !self.is_active() {
            return false;
        }
        self.shadow.offer_primary_nonblocking(frame, head)
    }

    /// Mirror a new open-ended `get_blocks` request from the sampled session onto the shadow link.
    pub fn update_request(&self, req: &BlocksRequest, primary_endpoint: Option<&str>) -> bool {
        if !self.is_active() || req.end != u32::MAX {
            return false;
        }
        let target = {
            let mut guard = self.shadow.lock_state();
            guard.generation = guard.generation.saturating_add(1);
            guard.protocol_v1 = req.v1;
            if let Some(ep) = primary_endpoint {
                guard.telemetry_primary.url = dial_url(ep);
                guard.telemetry_primary.resolved_addr = ep.to_string();
            }
            StreamTarget {
                generation: guard.generation,
                v1: req.v1,
                start: req.start,
                irreversible_only: req.irreversible_only,
                fetch_block: req.fetch_block,
                fetch_traces: req.fetch_traces,
                fetch_deltas: req.fetch_deltas,
                fetch_finality_data: req.v1 && req.fetch_finality_data,
            }
        };
        let _ = self.shadow.target_tx.send(Some(target));
        true
    }
}

impl Drop for TeeHandle {
    fn drop(&mut self) {
        if self.is_active() {
            self.shadow.tee_claimed.store(false, Ordering::Release);
            self.shadow.tee_session_id.store(0, Ordering::Relaxed);
            let _ = self.shadow.target_tx.send(None);
        }
    }
}

async fn run_comparator_loop(
    handle: Arc<ShadowHandle>,
    mut primary_rx: mpsc::Receiver<InboundFrame>,
    mut shadow_rx: mpsc::Receiver<InboundFrame>,
    mut stop: broadcast::Receiver<()>,
) {
    loop {
        // When the shadow side has stalled/throttled far behind (nothing buffered on shadow
        // while primary's pending buffer is already full), pause draining `primary_rx` so the
        // bounded channel fills and `offer_primary_nonblocking` drops immediately with
        // `reason="queue_full"` instead of churning evictions.
        let pause_primary = {
            let guard = handle.lock_state();
            guard.comparator.primary_is_saturated()
        };
        tokio::select! {
            _ = stop.recv() => break,
            Some(msg) = primary_rx.recv(), if !pause_primary => {
                if msg.accounted_bytes > 0 {
                    handle.in_flight_bytes.fetch_sub(msg.accounted_bytes, Ordering::AcqRel);
                }
                let divs = {
                    let mut guard = handle.lock_state();
                    let payload_len = payload_bytes_of(&msg.frame, &msg.head);
                    if let Some(delta) = guard.telemetry_primary.record_block(&msg.head, payload_len, msg.recv) {
                        handle.frame_latency_primary.observe(delta);
                    }
                    guard.comparator.offer_primary(msg.frame, msg.head, msg.recv);
                    finalize_locked(&mut guard)
                };
                if !divs.is_empty() {
                    handle.emit_divergence_events(divs);
                }
            }
            Some(msg) = shadow_rx.recv() => {
                let divs = {
                    let mut guard = handle.lock_state();
                    let payload_len = payload_bytes_of(&msg.frame, &msg.head);
                    if let Some(delta) = guard.telemetry_shadow.record_block(&msg.head, payload_len, msg.recv) {
                        handle.frame_latency_shadow.observe(delta);
                    }
                    guard.comparator.offer_shadow(msg.frame, msg.head, msg.recv);
                    finalize_locked(&mut guard)
                };
                if !divs.is_empty() {
                    handle.emit_divergence_events(divs);
                }
            }
        }
    }
}

fn finalize_locked(guard: &mut ShadowLiveState) -> Vec<BlockDivergence> {
    let finalized = guard.comparator.finalize();
    let mut divs = Vec::new();
    for fb in finalized {
        if let Some(d) = fb.divergence {
            divs.push(d);
        }
    }
    if let Some(lf) = guard.comparator.last_finalized() {
        let id = guard.telemetry_primary.head_block_id;
        // Track last finalized block num (id is refreshed on next frame if needed).
        if guard.last_finalized_pos.is_none_or(|p| p.num < lf) {
            guard.last_finalized_pos = Some(BlockPos { num: lf, id });
        }
    }
    divs
}

fn payload_bytes_of(frame: &[u8], h: &ResultHead) -> u64 {
    wire::result_fields(frame, h).map_or(0, |spans| {
        [spans.block, spans.traces, spans.deltas, spans.finality]
            .into_iter()
            .flatten()
            .map(|s| s.len() as u64)
            .sum()
    })
}

fn compute_available_range(
    status: &DecodedStatus,
    fetch: crate::models::ShadowFetchConfig,
) -> BlockRange {
    let mut ranges = Vec::new();
    if fetch.traces && status.trace.end > status.trace.begin {
        ranges.push(BlockRange {
            begin: status.trace.begin,
            end: status.trace.end,
        });
    }
    if fetch.deltas && status.chain_state.end > status.chain_state.begin {
        ranges.push(BlockRange {
            begin: status.chain_state.begin,
            end: status.chain_state.end,
        });
    }
    if fetch.finality_data {
        if let Some(fin) = status.finality {
            if fin.end > fin.begin {
                ranges.push(BlockRange {
                    begin: fin.begin,
                    end: fin.end,
                });
            }
        }
    }
    if ranges.is_empty() {
        return BlockRange {
            begin: status.trace.begin.max(1),
            end: status.head.num.saturating_add(1),
        };
    }
    let mut acc = ranges[0];
    for r in &ranges[1..] {
        acc = acc.intersect(r);
    }
    acc
}

fn peer_addr_string(ws: &ShadowWs, fallback_url: &str) -> String {
    match ws.get_ref() {
        MaybeTlsStream::Plain(tcp) => tcp
            .peer_addr()
            .map_or_else(|_| fallback_url.to_string(), |a| a.to_string()),
        _ => fallback_url.to_string(),
    }
}

async fn dial_and_handshake(
    url: &str,
    max_message_bytes: usize,
    connect_timeout: Duration,
    prefer_v1: bool,
) -> Result<(ShadowWs, String, f64, f64, AbiSnapshot, DecodedStatus), String> {
    let t0 = Instant::now();
    let ws_cfg = upstream_ws_config(max_message_bytes);
    let (mut ws, _) = timeout(
        connect_timeout,
        connect_async_with_config(url, Some(ws_cfg), false),
    )
    .await
    .map_err(|_| format!("connect to {url} timed out"))?
    .map_err(|e| format!("connect to {url} failed: {e}"))?;
    let resolved = peer_addr_string(&ws, url);

    // 1. Read ABI text frame.
    let abi_text = loop {
        let msg = timeout(connect_timeout, ws.next())
            .await
            .map_err(|_| format!("ABI handshake from {url} timed out"))?
            .ok_or_else(|| format!("{url} closed before sending ABI"))?
            .map_err(|e| format!("ABI read from {url} failed: {e}"))?;
        match msg {
            Message::Text(text) => break text.to_string(),
            Message::Ping(p) => {
                let _ = ws.send(Message::Pong(p)).await;
            }
            Message::Pong(_) => {}
            Message::Close(_) => return Err(format!("{url} closed during ABI handshake")),
            _ => return Err(format!("{url} sent non-text frame before ABI")),
        }
    };
    accept_upstream_abi(&abi_text).map_err(|e| format!("invalid ABI from {url}: {e}"))?;
    let abi_entry = AbiEntry::new(&abi_text);
    let abi = AbiSnapshot {
        sha256: sha256_hex(abi_text.as_bytes()),
        fp: abi_entry.fp,
    };
    let connect_ms = t0.elapsed().as_secs_f64() * 1000.0;

    // 2. Request status (v1 first if preferred).
    let t_status = Instant::now();
    let req = encode_status_request(prefer_v1);
    ws.send(Message::Binary(req.into()))
        .await
        .map_err(|e| format!("status request to {url} failed: {e}"))?;

    let status = loop {
        let msg = timeout(connect_timeout, ws.next())
            .await
            .map_err(|_| format!("status reply from {url} timed out"))?
            .ok_or_else(|| format!("{url} closed waiting for status"))?
            .map_err(|e| format!("status read from {url} failed: {e}"))?;
        match msg {
            Message::Binary(data) => {
                if let Ok(st) = decode_status(&data) {
                    break st;
                }
            }
            Message::Ping(p) => {
                let _ = ws.send(Message::Pong(p)).await;
            }
            Message::Pong(_) => {}
            Message::Close(_) => return Err(format!("{url} closed waiting for status")),
            _ => {}
        }
    };
    let status_rtt_ms = t_status.elapsed().as_secs_f64() * 1000.0;

    Ok((ws, resolved, connect_ms, status_rtt_ms, abi, status))
}

fn jittered_backoff(base_ms: u64, attempts: &mut u32) -> Duration {
    let exp = base_ms
        .saturating_mul(1u64 << (*attempts).min(5))
        .min(MAX_BACKOFF_MS);
    *attempts = attempts.saturating_add(1);
    // Deterministic lightweight ±12.5% jitter using current nanos.
    let jitter_span = (exp / 4).max(1);
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.subsec_nanos() as u64);
    let offset = nanos % jitter_span;
    Duration::from_millis(exp.saturating_sub(jitter_span / 2).saturating_add(offset))
}

async fn wait_or_stop(dur: Duration, stop: &mut broadcast::Receiver<()>) -> bool {
    tokio::select! {
        _ = stop.recv() => false,
        _ = sleep(dur) => true,
    }
}

async fn run_probe_primary_link(
    handle: Arc<ShadowHandle>,
    max_message_bytes: usize,
    connect_timeout_ms: u64,
    mut stop: broadcast::Receiver<()>,
) {
    let url = dial_url(&handle.config.primary_endpoint);
    let connect_timeout = Duration::from_millis(connect_timeout_ms.max(1000));
    let mut attempts = 0u32;
    let mut prefer_v1 = true;

    loop {
        if stop.try_recv().is_ok() {
            return;
        }
        let handshake = tokio::select! {
            _ = stop.recv() => return,
            res = dial_and_handshake(&url, max_message_bytes, connect_timeout, prefer_v1) => res,
        };
        let (mut ws, resolved, connect_ms, status_rtt_ms, abi, status) = match handshake {
            Ok(ok) => {
                attempts = 0;
                ok
            }
            Err(err) => {
                if prefer_v1 {
                    prefer_v1 = false;
                    // Quick retry with v0 before backing off.
                    if !wait_or_stop(Duration::from_millis(100), &mut stop).await {
                        return;
                    }
                    continue;
                }
                tracing::debug!(
                    listener = %handle.listener,
                    primary = %handle.config.primary_endpoint,
                    %err,
                    "shadow primary probe connect failed"
                );
                let delay = jittered_backoff(handle.config.reconnect_ms, &mut attempts);
                if !wait_or_stop(delay, &mut stop).await {
                    return;
                }
                continue;
            }
        };

        // Check chain_id against listener pin and shadow (if already connected).
        if let Some(cid) = status.chain_id {
            if let Some(pin) = handle.expected_chain_id {
                if cid != pin {
                    tracing::error!(
                        listener = %handle.listener,
                        primary = %handle.config.primary_endpoint,
                        "shadow primary chain_id does not match listener chain_id"
                    );
                    let delay = jittered_backoff(handle.config.reconnect_ms, &mut attempts);
                    if !wait_or_stop(delay, &mut stop).await {
                        return;
                    }
                    continue;
                }
            }
            let scid = { handle.lock_state().chain_id_shadow };
            if let Some(scid) = scid {
                if cid != scid {
                    let msg = format!(
                        "chain_id mismatch: shadow={} primary={}",
                        hex_32(&scid),
                        hex_32(&cid)
                    );
                    tracing::error!(
                        listener = %handle.listener,
                        shadow = %handle.config.shadow_endpoint,
                        "{msg}"
                    );
                    handle.set_shadow_up(false, Some(msg));
                    let _ = handle.target_tx.send(None);
                    let delay = jittered_backoff(handle.config.reconnect_ms, &mut attempts);
                    if !wait_or_stop(delay, &mut stop).await {
                        return;
                    }
                    continue;
                }
            }
        }

        let available = compute_available_range(&status, handle.config.fetch);
        let (target, have_positions) = {
            let mut guard = handle.lock_state();
            guard.telemetry_primary.resolved_addr = resolved;
            guard.telemetry_primary.connect_ms = connect_ms;
            guard.telemetry_primary.status_rtt_ms = status_rtt_ms;
            guard.telemetry_primary.abi = Some(abi.clone());
            guard.telemetry_primary.head_block_num = status.head.num;
            guard.telemetry_primary.head_block_id = status.head.id;
            guard.telemetry_primary.last_irreversible_block_num = status.lib.num;
            guard.telemetry_primary.available = available;
            guard.telemetry_primary.stream_started = Some(Instant::now());
            if let Some(cid) = status.chain_id {
                guard.chain_id_primary = Some(cid);
            }
            guard.protocol_v1 = status.v1;

            if let Some(shadow_abi) = &guard.telemetry_shadow.abi {
                if shadow_abi.fp != abi.fp && !guard.abi_mismatch_warned {
                    guard.abi_mismatch_warned = true;
                    tracing::warn!(
                        listener = %handle.listener,
                        "shadow ABI fingerprint differs from primary; continuing comparison"
                    );
                }
            }

            let start = if let Some(lf) = guard.comparator.last_finalized() {
                lf.saturating_add(1)
            } else if let Some(sb) = handle.config.start_block {
                sb
            } else {
                status.lib.num.max(1)
            };
            let target = StreamTarget {
                generation: guard.generation,
                v1: status.v1,
                start,
                irreversible_only: handle.config.irreversible_only,
                fetch_block: handle.config.fetch.block,
                fetch_traces: handle.config.fetch.traces,
                fetch_deltas: handle.config.fetch.deltas,
                fetch_finality_data: status.v1 && handle.config.fetch.finality_data,
            };
            let have_positions = guard
                .last_finalized_pos
                .filter(|p| p.num < start)
                .into_iter()
                .collect();
            (target, have_positions)
        };

        // Publish start/flags so the shadow link aligns on the exact same stream.
        if handle.target_tx.borrow().as_ref() != Some(&target) {
            let _ = handle.target_tx.send(Some(target.clone()));
        }

        let req = BlocksRequest {
            v1: target.v1,
            start: target.start,
            end: u32::MAX,
            max_in_flight: LINK_MAX_IN_FLIGHT,
            have_positions,
            irreversible_only: target.irreversible_only,
            fetch_block: target.fetch_block,
            fetch_traces: target.fetch_traces,
            fetch_deltas: target.fetch_deltas,
            fetch_finality_data: target.fetch_finality_data,
        };
        if ws
            .send(Message::Binary(encode_blocks_request(&req).into()))
            .await
            .is_err()
        {
            let delay = jittered_backoff(handle.config.reconnect_ms, &mut attempts);
            if !wait_or_stop(delay, &mut stop).await {
                return;
            }
            continue;
        }

        loop {
            let next = tokio::select! {
                _ = stop.recv() => {
                    let _ = ws.send(Message::Close(None)).await;
                    return;
                }
                msg = ws.next() => msg,
            };
            match next {
                Some(Ok(Message::Binary(data))) => {
                    let bytes = data;
                    if let UpstreamMsg::Blocks(h) = classify_upstream(&bytes) {
                        handle.offer_primary_nonblocking(bytes, h);
                        if ws
                            .send(Message::Binary(encode_ack(1).into()))
                            .await
                            .is_err()
                        {
                            break;
                        }
                    }
                }
                Some(Ok(Message::Ping(p))) => {
                    if ws.send(Message::Pong(p)).await.is_err() {
                        break;
                    }
                }
                Some(Ok(Message::Pong(_))) => {}
                Some(Ok(Message::Close(_))) | Some(Err(_)) | None => break,
                _ => {}
            }
        }

        let delay = jittered_backoff(handle.config.reconnect_ms, &mut attempts);
        if !wait_or_stop(delay, &mut stop).await {
            return;
        }
    }
}

async fn run_shadow_link(
    handle: Arc<ShadowHandle>,
    shadow_tx: mpsc::Sender<InboundFrame>,
    mut target_rx: watch::Receiver<Option<StreamTarget>>,
    max_message_bytes: usize,
    connect_timeout_ms: u64,
    mut stop: broadcast::Receiver<()>,
) {
    let url = dial_url(&handle.config.shadow_endpoint);
    let connect_timeout = Duration::from_millis(connect_timeout_ms.max(1000));
    let mut attempts = 0u32;
    let mut prefer_v1 = true;

    'outer: loop {
        if stop.try_recv().is_ok() {
            return;
        }
        let handshake = tokio::select! {
            _ = stop.recv() => return,
            res = dial_and_handshake(&url, max_message_bytes, connect_timeout, prefer_v1) => res,
        };
        let (mut ws, resolved, connect_ms, status_rtt_ms, abi, status) = match handshake {
            Ok(ok) => {
                attempts = 0;
                ok
            }
            Err(err) => {
                if prefer_v1 && err.contains("closed waiting for status") {
                    prefer_v1 = false;
                    if !wait_or_stop(Duration::from_millis(100), &mut stop).await {
                        return;
                    }
                    continue;
                }
                handle.set_shadow_up(false, Some(err));
                let delay = jittered_backoff(handle.config.reconnect_ms, &mut attempts);
                if !wait_or_stop(delay, &mut stop).await {
                    return;
                }
                continue;
            }
        };

        // Validate chain_id against listener pin and primary chain_id.
        let chain_err = {
            let guard = handle.lock_state();
            if let Some(cid) = status.chain_id {
                if let Some(pin) = handle.expected_chain_id {
                    if cid != pin {
                        Some(format!(
                            "chain_id mismatch: shadow={} expected={}",
                            hex_32(&cid),
                            hex_32(&pin)
                        ))
                    } else {
                        None
                    }
                } else if let Some(pcid) = guard.chain_id_primary {
                    if cid != pcid {
                        Some(format!(
                            "chain_id mismatch: shadow={} primary={}",
                            hex_32(&cid),
                            hex_32(&pcid)
                        ))
                    } else {
                        None
                    }
                } else {
                    None
                }
            } else {
                None
            }
        };
        if let Some(err) = chain_err {
            tracing::error!(
                listener = %handle.listener,
                shadow = %handle.config.shadow_endpoint,
                "{err}"
            );
            handle.set_shadow_up(false, Some(err));
            let _ = ws.send(Message::Close(None)).await;
            let delay = jittered_backoff(handle.config.reconnect_ms, &mut attempts);
            if !wait_or_stop(delay, &mut stop).await {
                return;
            }
            continue;
        }

        let available = compute_available_range(&status, handle.config.fetch);
        {
            let mut guard = handle.lock_state();
            guard.telemetry_shadow.resolved_addr = resolved;
            guard.telemetry_shadow.connect_ms = connect_ms;
            guard.telemetry_shadow.status_rtt_ms = status_rtt_ms;
            guard.telemetry_shadow.abi = Some(abi.clone());
            guard.telemetry_shadow.head_block_num = status.head.num;
            guard.telemetry_shadow.head_block_id = status.head.id;
            guard.telemetry_shadow.last_irreversible_block_num = status.lib.num;
            guard.telemetry_shadow.available = available;
            if let Some(cid) = status.chain_id {
                guard.chain_id_shadow = Some(cid);
            }
            if let Some(primary_abi) = &guard.telemetry_primary.abi {
                if primary_abi.fp != abi.fp && !guard.abi_mismatch_warned {
                    guard.abi_mismatch_warned = true;
                    tracing::warn!(
                        listener = %handle.listener,
                        "shadow ABI fingerprint differs from primary; continuing comparison"
                    );
                }
            }
        }
        handle.set_shadow_up(true, None);

        // Wait for primary side (probe or tee) to publish a target stream.
        let target = loop {
            if let Some(t) = target_rx.borrow_and_update().clone() {
                break t;
            }
            tokio::select! {
                _ = stop.recv() => {
                    let _ = ws.send(Message::Close(None)).await;
                    return;
                }
                res = target_rx.changed() => {
                    if res.is_err() {
                        return;
                    }
                }
                msg = ws.next() => {
                    match msg {
                        Some(Ok(Message::Ping(p))) => {
                            if ws.send(Message::Pong(p)).await.is_err() {
                                handle.set_shadow_up(false, Some("shadow ping failed".into()));
                                let delay = jittered_backoff(handle.config.reconnect_ms, &mut attempts);
                                if !wait_or_stop(delay, &mut stop).await {
                                    return;
                                }
                                continue 'outer;
                            }
                        }
                        Some(Ok(Message::Close(_))) | Some(Err(_)) | None => {
                            handle.set_shadow_up(false, Some("shadow closed while idle".into()));
                            let delay = jittered_backoff(handle.config.reconnect_ms, &mut attempts);
                            if !wait_or_stop(delay, &mut stop).await {
                                return;
                            }
                            continue 'outer;
                        }
                        _ => {}
                    }
                }
            }
        };

        let (start, have_positions) = {
            let mut guard = handle.lock_state();
            guard.telemetry_shadow.stream_started = Some(Instant::now());
            let start = match guard.comparator.last_finalized() {
                Some(lf) if lf >= target.start => lf.saturating_add(1),
                _ => target.start,
            };
            let have_positions = guard
                .last_finalized_pos
                .filter(|p| p.num < start)
                .into_iter()
                .collect();
            (start, have_positions)
        };
        let req_v1 = target.v1 && status.v1;
        let req = BlocksRequest {
            v1: req_v1,
            start,
            end: u32::MAX,
            max_in_flight: LINK_MAX_IN_FLIGHT,
            have_positions,
            irreversible_only: target.irreversible_only,
            fetch_block: target.fetch_block,
            fetch_traces: target.fetch_traces,
            fetch_deltas: target.fetch_deltas,
            fetch_finality_data: req_v1 && target.fetch_finality_data,
        };
        if ws
            .send(Message::Binary(encode_blocks_request(&req).into()))
            .await
            .is_err()
        {
            handle.set_shadow_up(false, Some("shadow get_blocks write failed".into()));
            let delay = jittered_backoff(handle.config.reconnect_ms, &mut attempts);
            if !wait_or_stop(delay, &mut stop).await {
                return;
            }
            continue;
        }

        let mut reconnect_reason: Option<String> = None;
        loop {
            tokio::select! {
                _ = stop.recv() => {
                    let _ = ws.send(Message::Close(None)).await;
                    return;
                }
                changed = target_rx.changed() => {
                    if changed.is_err() {
                        return;
                    }
                    // Target changed (e.g. tee resample or new sampled session): reconnect cleanly.
                    let _ = ws.send(Message::Close(None)).await;
                    break;
                }
                msg = ws.next() => {
                    match msg {
                        Some(Ok(Message::Binary(data))) => {
                            let bytes = data;
                            if let UpstreamMsg::Blocks(h) = classify_upstream(&bytes) {
                                let len = bytes.len();
                                handle.bytes_shadow.fetch_add(len as u64, Ordering::Relaxed);
                                let frame = InboundFrame {
                                    frame: bytes,
                                    head: h,
                                    recv: Instant::now(),
                                    accounted_bytes: 0,
                                };
                                // Backpressure here throttles ONLY the shadow link, never primary.
                                if shadow_tx.send(frame).await.is_err() {
                                    return;
                                }
                                if ws.send(Message::Binary(encode_ack(1).into())).await.is_err() {
                                    reconnect_reason = Some("shadow ack write failed".into());
                                    break;
                                }
                            }
                        }
                        Some(Ok(Message::Ping(p))) => {
                            if ws.send(Message::Pong(p)).await.is_err() {
                                reconnect_reason = Some("shadow pong write failed".into());
                                break;
                            }
                        }
                        Some(Ok(Message::Pong(_))) => {}
                        Some(Ok(Message::Close(_))) => {
                            reconnect_reason = Some("shadow closed connection".into());
                            break;
                        }
                        Some(Err(e)) => {
                            reconnect_reason = Some(format!("shadow read error: {e}"));
                            break;
                        }
                        None => {
                            reconnect_reason = Some("shadow stream ended".into());
                            break;
                        }
                        _ => {}
                    }
                }
            }
        }

        if let Some(reason) = reconnect_reason {
            handle.set_shadow_up(false, Some(reason));
            let delay = jittered_backoff(handle.config.reconnect_ms, &mut attempts);
            if !wait_or_stop(delay, &mut stop).await {
                return;
            }
        }
    }
}

/// Ordered field names exposed for Prometheus metric rendering.
pub const fn diff_fields() -> [&'static str; 6] {
    SHIP_DIFF_FIELDS
}
