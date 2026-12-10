//! Pure, I/O-free SHiP block comparator core.
//!
//! Aligns `get_blocks_result_v0/v1` frames from a primary endpoint and a shadow
//! endpoint by `this_block.num`, tracks each side's LIB watermark, handles fork
//! re-deliveries above LIB, enforces both frame-count and byte-budget caps with
//! oldest-first eviction, and compares finalized blocks byte-for-byte across the
//! configured SHiP fields.
//!
//! Steady-state matching blocks execute only a fast `memcmp` per field; SHA-256
//! digests (via `rustls::crypto::aws_lc_rs::hash::SHA256`) are computed only on
//! actual divergences.

use std::collections::{BTreeMap, VecDeque};
use std::time::Instant;

use bytes::Bytes;
use rustls::SupportedCipherSuite;

use crate::shadow::report::{BlockDivergence, BlockRange, FieldDiff, SHIP_DIFF_FIELDS};
use crate::ship::wire::{result_fields, ResultFields, ResultHead};
use crate::ship::BlockPos;
use crate::tasks::hex_32;

/// Compute lowercase hex SHA-256 of `bytes` using the `aws-lc-rs` SHA-256 provider
/// already linked via `rustls` (zero extra crate dependencies).
pub fn sha256_hex(bytes: &[u8]) -> String {
    let SupportedCipherSuite::Tls13(suite) =
        rustls::crypto::aws_lc_rs::cipher_suite::TLS13_AES_128_GCM_SHA256
    else {
        unreachable!("TLS13_AES_128_GCM_SHA256 is a TLS 1.3 suite");
    };
    let digest = suite.common.hash_provider.hash(bytes);
    let mut arr = [0u8; 32];
    arr.copy_from_slice(digest.as_ref());
    hex_32(&arr)
}

/// Returns the first differing byte offset between `a` and `b` (`None` when identical).
///
/// When one slice is a strict prefix of the other, returns the shorter length.
pub fn first_diff_offset(a: &[u8], b: &[u8]) -> Option<usize> {
    if a == b {
        return None;
    }
    const CHUNK: usize = 64;
    let common = a.len().min(b.len());
    let mut base = 0usize;
    for (ca, cb) in a[..common].chunks(CHUNK).zip(b[..common].chunks(CHUNK)) {
        if ca != cb {
            let pos = ca
                .iter()
                .zip(cb.iter())
                .position(|(x, y)| x != y)
                .unwrap_or(0);
            return Some(base + pos);
        }
        base += ca.len();
    }
    Some(common)
}

/// Compares one field; returns `Some(FieldDiff)` on any difference (including
/// absent vs present-empty). Computes SHA-256 only when a difference is found.
pub fn diff_field(field: &str, spring: Option<&[u8]>, rust: Option<&[u8]>) -> Option<FieldDiff> {
    let offset = match (spring, rust) {
        (None, None) => return None,
        (Some(s), Some(r)) => Some(first_diff_offset(s, r)? as u64),
        _ => None,
    };
    let spring_len = spring.map(|b| b.len() as u64);
    let rust_len = rust.map(|b| b.len() as u64);
    let len_delta = rust_len.unwrap_or(0) as i64 - spring_len.unwrap_or(0) as i64;
    Some(FieldDiff {
        field: field.to_string(),
        spring_len,
        rust_len,
        len_delta,
        first_diff_offset: offset,
        spring_sha256: spring.map(sha256_hex),
        rust_sha256: rust.map(sha256_hex),
    })
}

/// Stack-encoded `fc::raw` optional `block_position`: `[0]` when `None`, or
/// `[1][u32 LE num][32-byte id]` (37 bytes) when `Some`. Matches `antelope-node ship diff`.
fn encode_position(pos: Option<&BlockPos>) -> ([u8; 37], usize) {
    let mut out = [0u8; 37];
    match pos {
        None => (out, 1),
        Some(p) => {
            out[0] = 1;
            out[1..5].copy_from_slice(&p.num.to_le_bytes());
            out[5..37].copy_from_slice(&p.id);
            (out, 37)
        }
    }
}

/// Which of the 6 SHiP fields the comparator checks.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CompareFields {
    pub this_block: bool,
    pub prev_block: bool,
    pub block: bool,
    pub traces: bool,
    pub deltas: bool,
    pub finality_data: bool,
}

impl CompareFields {
    pub const fn all() -> Self {
        Self {
            this_block: true,
            prev_block: true,
            block: true,
            traces: true,
            deltas: true,
            finality_data: true,
        }
    }

    pub fn from_names(names: &[String]) -> Result<Self, String> {
        if names.is_empty() {
            return Err("shadow.fields must contain at least one field".to_string());
        }
        let mut out = Self {
            this_block: false,
            prev_block: false,
            block: false,
            traces: false,
            deltas: false,
            finality_data: false,
        };
        for name in names {
            match name.as_str() {
                "this_block" => out.this_block = true,
                "prev_block" => out.prev_block = true,
                "block" => out.block = true,
                "traces" => out.traces = true,
                "deltas" => out.deltas = true,
                "finality_data" => out.finality_data = true,
                other => {
                    return Err(format!(
                        "unknown shadow field '{other}'; expected one of {}",
                        SHIP_DIFF_FIELDS.join(", ")
                    ));
                }
            }
        }
        Ok(out)
    }
}

impl Default for CompareFields {
    fn default() -> Self {
        Self::all()
    }
}

/// Configuration for the pure [`Comparator`].
#[derive(Debug, Clone)]
pub struct ComparatorConfig {
    /// Maximum pending unmatched blocks held per side.
    pub max_pending_blocks: usize,
    /// Maximum total bytes of pending frame buffers across both sides combined.
    pub max_pending_bytes: usize,
    /// Maximum detailed [`BlockDivergence`] entries retained in the ring buffer.
    pub report_divergences: usize,
    /// Which fields to compare on finalized blocks.
    pub fields: CompareFields,
}

impl Default for ComparatorConfig {
    fn default() -> Self {
        Self {
            max_pending_blocks: 4096,
            max_pending_bytes: 256 * 1024 * 1024,
            report_divergences: 1000,
            fields: CompareFields::all(),
        }
    }
}

/// Which side offered a frame.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Side {
    Primary,
    Shadow,
}

/// Outcome of [`Comparator::offer_primary`] / [`Comparator::offer_shadow`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OfferOutcome {
    /// Frame buffered in the side's pending map (with optional rewind flag).
    Buffered { rewound: bool },
    /// Duplicate replay of an already-pending block with identical id; ignored.
    Duplicate,
    /// Skipped because the block result carried no `this_block` (e.g. head keep-alive).
    SkippedNoThisBlock,
    /// Skipped because payload field spans failed wire validation.
    SkippedDecodeError,
    /// Skipped because the block number is already at or below `last_finalized`.
    SkippedAlreadyFinalized,
    /// Dropped because this single frame exceeded `max_pending_bytes`.
    EvictedOverBudget,
}

/// Result of comparing one finalized block.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FinalizedBlock {
    pub block_num: u32,
    pub bytes_compared: u64,
    pub divergence: Option<BlockDivergence>,
}

/// Snapshot of comparator counters for metrics and summary views.
#[derive(Debug, Clone, Default)]
pub struct ComparatorStats {
    pub blocks_compared: u64,
    pub blocks_identical: u64,
    pub divergent_blocks: u64,
    pub unmatched_blocks: u64,
    pub bytes_compared: u64,
    pub field_divergence_counts: BTreeMap<String, u64>,
    pub rewinds_primary: u64,
    pub rewinds_shadow: u64,
    pub evicted_primary: u64,
    pub evicted_shadow: u64,
    pub skipped_no_this_block: u64,
    pub skipped_decode_error: u64,
    pub skipped_already_finalized: u64,
    pub head_primary: u32,
    pub head_shadow: u32,
    pub lib_primary: u32,
    pub lib_shadow: u32,
    pub last_finalized: Option<u32>,
    pub last_divergence_block: Option<u32>,
    pub first_compared: Option<u32>,
    pub last_compared: Option<u32>,
    pub pending_primary: usize,
    pub pending_shadow: usize,
    pub pending_bytes: usize,
    pub divergences_truncated: bool,
    pub arrival_skew_ms_mean: Option<f64>,
    pub arrival_skew_ms_max_abs: Option<f64>,
}

struct SideFrame {
    this_block: BlockPos,
    prev_block: Option<BlockPos>,
    frame: Bytes,
    spans: ResultFields,
    recv: Instant,
}

impl SideFrame {
    fn payload_bytes(&self) -> u64 {
        [
            self.spans.block,
            self.spans.traces,
            self.spans.deltas,
            self.spans.finality,
        ]
        .into_iter()
        .flatten()
        .map(|s| s.len() as u64)
        .sum()
    }
}

/// Stateful, pure-memory SHiP block comparator.
pub struct Comparator {
    cfg: ComparatorConfig,
    pending_primary: BTreeMap<u32, SideFrame>,
    pending_shadow: BTreeMap<u32, SideFrame>,
    pending_bytes: usize,
    head_primary: u32,
    head_shadow: u32,
    lib_primary: u32,
    lib_shadow: u32,
    last_finalized: Option<u32>,
    first_compared: Option<u32>,
    last_compared: Option<u32>,
    last_divergence_block: Option<u32>,
    blocks_compared: u64,
    blocks_identical: u64,
    divergent_blocks: u64,
    unmatched_blocks: u64,
    bytes_compared: u64,
    field_divergence_counts: BTreeMap<String, u64>,
    divergences: VecDeque<BlockDivergence>,
    divergences_truncated: bool,
    rewinds_primary: u64,
    rewinds_shadow: u64,
    evicted_primary: u64,
    evicted_shadow: u64,
    skipped_no_this_block: u64,
    skipped_decode_error: u64,
    skipped_already_finalized: u64,
    arrival_skew_count: u64,
    arrival_skew_sum_ms: f64,
    arrival_skew_max_abs_ms: f64,
}

impl Comparator {
    pub fn new(cfg: ComparatorConfig) -> Self {
        Self {
            cfg,
            pending_primary: BTreeMap::new(),
            pending_shadow: BTreeMap::new(),
            pending_bytes: 0,
            head_primary: 0,
            head_shadow: 0,
            lib_primary: 0,
            lib_shadow: 0,
            last_finalized: None,
            first_compared: None,
            last_compared: None,
            last_divergence_block: None,
            blocks_compared: 0,
            blocks_identical: 0,
            divergent_blocks: 0,
            unmatched_blocks: 0,
            bytes_compared: 0,
            field_divergence_counts: BTreeMap::new(),
            divergences: VecDeque::new(),
            divergences_truncated: false,
            rewinds_primary: 0,
            rewinds_shadow: 0,
            evicted_primary: 0,
            evicted_shadow: 0,
            skipped_no_this_block: 0,
            skipped_decode_error: 0,
            skipped_already_finalized: 0,
            arrival_skew_count: 0,
            arrival_skew_sum_ms: 0.0,
            arrival_skew_max_abs_ms: 0.0,
        }
    }

    /// Clear all counters, divergence ring, and window metadata while keeping
    /// the current configuration (used by `POST /api/v1/shadow/{listener}/reset`).
    pub fn reset(&mut self) {
        self.pending_primary.clear();
        self.pending_shadow.clear();
        self.pending_bytes = 0;
        self.last_finalized = None;
        self.first_compared = None;
        self.last_compared = None;
        self.last_divergence_block = None;
        self.blocks_compared = 0;
        self.blocks_identical = 0;
        self.divergent_blocks = 0;
        self.unmatched_blocks = 0;
        self.bytes_compared = 0;
        self.field_divergence_counts.clear();
        self.divergences.clear();
        self.divergences_truncated = false;
        self.rewinds_primary = 0;
        self.rewinds_shadow = 0;
        self.evicted_primary = 0;
        self.evicted_shadow = 0;
        self.skipped_no_this_block = 0;
        self.skipped_decode_error = 0;
        self.skipped_already_finalized = 0;
        self.arrival_skew_count = 0;
        self.arrival_skew_sum_ms = 0.0;
        self.arrival_skew_max_abs_ms = 0.0;
    }

    pub fn config(&self) -> &ComparatorConfig {
        &self.cfg
    }

    pub fn pending_bytes(&self) -> usize {
        self.pending_bytes
    }

    pub fn last_finalized(&self) -> Option<u32> {
        self.last_finalized
    }

    pub fn compared_range(&self) -> BlockRange {
        match (self.first_compared, self.last_compared) {
            (Some(first), Some(last)) => BlockRange {
                begin: first,
                end: last.saturating_add(1),
            },
            _ => BlockRange::default(),
        }
    }

    pub fn divergences(&self) -> Vec<BlockDivergence> {
        self.divergences.iter().cloned().collect()
    }

    pub fn stats(&self) -> ComparatorStats {
        let arrival_skew_ms_mean = if self.arrival_skew_count > 0 {
            Some(self.arrival_skew_sum_ms / self.arrival_skew_count as f64)
        } else {
            None
        };
        let arrival_skew_ms_max_abs = if self.arrival_skew_count > 0 {
            Some(self.arrival_skew_max_abs_ms)
        } else {
            None
        };
        ComparatorStats {
            blocks_compared: self.blocks_compared,
            blocks_identical: self.blocks_identical,
            divergent_blocks: self.divergent_blocks,
            unmatched_blocks: self.unmatched_blocks,
            bytes_compared: self.bytes_compared,
            field_divergence_counts: self.field_divergence_counts.clone(),
            rewinds_primary: self.rewinds_primary,
            rewinds_shadow: self.rewinds_shadow,
            evicted_primary: self.evicted_primary,
            evicted_shadow: self.evicted_shadow,
            skipped_no_this_block: self.skipped_no_this_block,
            skipped_decode_error: self.skipped_decode_error,
            skipped_already_finalized: self.skipped_already_finalized,
            head_primary: self.head_primary,
            head_shadow: self.head_shadow,
            lib_primary: self.lib_primary,
            lib_shadow: self.lib_shadow,
            last_finalized: self.last_finalized,
            last_divergence_block: self.last_divergence_block,
            first_compared: self.first_compared,
            last_compared: self.last_compared,
            pending_primary: self.pending_primary.len(),
            pending_shadow: self.pending_shadow.len(),
            pending_bytes: self.pending_bytes,
            divergences_truncated: self.divergences_truncated,
            arrival_skew_ms_mean,
            arrival_skew_ms_max_abs,
        }
    }

    /// Offer one decoded block result frame from the primary endpoint.
    pub fn offer_primary(&mut self, frame: Bytes, h: ResultHead, recv: Instant) -> OfferOutcome {
        self.offer(Side::Primary, frame, h, recv)
    }

    /// Offer one decoded block result frame from the shadow endpoint.
    pub fn offer_shadow(&mut self, frame: Bytes, h: ResultHead, recv: Instant) -> OfferOutcome {
        self.offer(Side::Shadow, frame, h, recv)
    }

    fn offer(&mut self, side: Side, frame: Bytes, h: ResultHead, recv: Instant) -> OfferOutcome {
        match side {
            Side::Primary => {
                self.head_primary = h.head.num;
                self.lib_primary = self.lib_primary.max(h.lib.num);
            }
            Side::Shadow => {
                self.head_shadow = h.head.num;
                self.lib_shadow = self.lib_shadow.max(h.lib.num);
            }
        }

        let Some(this_block) = h.this_block else {
            self.skipped_no_this_block += 1;
            return OfferOutcome::SkippedNoThisBlock;
        };

        let Ok(spans) = result_fields(&frame, &h) else {
            self.skipped_decode_error += 1;
            return OfferOutcome::SkippedDecodeError;
        };

        let num = this_block.num;
        if self.last_finalized.is_some_and(|lf| num <= lf) {
            self.skipped_already_finalized += 1;
            return OfferOutcome::SkippedAlreadyFinalized;
        }

        let frame_len = frame.len();
        if frame_len > self.cfg.max_pending_bytes {
            match side {
                Side::Primary => self.evicted_primary += 1,
                Side::Shadow => self.evicted_shadow += 1,
            }
            return OfferOutcome::EvictedOverBudget;
        }

        let (map, rewinds) = match side {
            Side::Primary => (&mut self.pending_primary, &mut self.rewinds_primary),
            Side::Shadow => (&mut self.pending_shadow, &mut self.rewinds_shadow),
        };

        let mut rewound = false;
        let has_higher = map.keys().next_back().is_some_and(|&max_k| max_k > num);
        if let Some(existing) = map.get(&num) {
            if existing.this_block.id == this_block.id {
                if !has_higher {
                    // Benign duplicate replay of the current tip: leave state intact.
                    return OfferOutcome::Duplicate;
                }
                // Stream rewound to an already-seen ancestor (e.g. reconnect resume):
                // drop stale pending blocks > `num` so a higher `h.lib` on the new
                // stream cannot prematurely finalize pre-fork buffered tips.
                rewound = true;
                *rewinds += 1;
                let tail = map.split_off(&num.saturating_add(1));
                for (_, dropped) in tail {
                    self.pending_bytes = self.pending_bytes.saturating_sub(dropped.frame.len());
                }
                return OfferOutcome::Buffered { rewound };
            }
            // Fork re-delivery: replace `num` and drop all pending blocks > `num` on this side.
            rewound = true;
            *rewinds += 1;
            let tail = map.split_off(&num);
            for (_, dropped) in tail {
                self.pending_bytes = self.pending_bytes.saturating_sub(dropped.frame.len());
            }
        } else if has_higher {
            // Stream rewound to a block earlier than buffered tips (after prior eviction).
            rewound = true;
            *rewinds += 1;
            let tail = map.split_off(&num);
            for (_, dropped) in tail {
                self.pending_bytes = self.pending_bytes.saturating_sub(dropped.frame.len());
            }
        }

        map.insert(
            num,
            SideFrame {
                this_block,
                prev_block: h.prev_block,
                frame,
                spans,
                recv,
            },
        );
        self.pending_bytes += frame_len;
        self.enforce_limits(side);

        OfferOutcome::Buffered { rewound }
    }

    fn enforce_limits(&mut self, inserted_side: Side) {
        // 1. Per-side frame-count cap (evict oldest first).
        let (map, evicted) = match inserted_side {
            Side::Primary => (&mut self.pending_primary, &mut self.evicted_primary),
            Side::Shadow => (&mut self.pending_shadow, &mut self.evicted_shadow),
        };
        while map.len() > self.cfg.max_pending_blocks {
            if let Some((_, old)) = map.pop_first() {
                self.pending_bytes = self.pending_bytes.saturating_sub(old.frame.len());
                *evicted += 1;
            }
        }

        // 2. Combined pending byte budget across both sides (evict oldest block number first).
        while self.pending_bytes > self.cfg.max_pending_bytes {
            let p_min = self.pending_primary.keys().next().copied();
            let s_min = self.pending_shadow.keys().next().copied();
            let evict_side = match (p_min, s_min) {
                (Some(pk), Some(sk)) => {
                    if pk < sk {
                        Side::Primary
                    } else if sk < pk {
                        Side::Shadow
                    } else if self.pending_primary.len() >= self.pending_shadow.len() {
                        Side::Primary
                    } else {
                        Side::Shadow
                    }
                }
                (Some(_), None) => Side::Primary,
                (None, Some(_)) => Side::Shadow,
                (None, None) => break,
            };
            match evict_side {
                Side::Primary => {
                    if let Some((_, old)) = self.pending_primary.pop_first() {
                        self.pending_bytes = self.pending_bytes.saturating_sub(old.frame.len());
                        self.evicted_primary += 1;
                    }
                }
                Side::Shadow => {
                    if let Some((_, old)) = self.pending_shadow.pop_first() {
                        self.pending_bytes = self.pending_bytes.saturating_sub(old.frame.len());
                        self.evicted_shadow += 1;
                    }
                }
            }
        }
    }

    /// Compare and retire every block present on both sides with
    /// `block_num <= min(lib_primary, lib_shadow)`, in ascending block order.
    pub fn finalize(&mut self) -> Vec<FinalizedBlock> {
        let watermark = self.lib_primary.min(self.lib_shadow);
        if watermark == 0 {
            return Vec::new();
        }

        let ready: Vec<u32> = self
            .pending_primary
            .range(..=watermark)
            .filter_map(|(&num, _)| self.pending_shadow.contains_key(&num).then_some(num))
            .collect();

        let mut out = Vec::with_capacity(ready.len());
        for num in ready {
            let Some(p) = self.pending_primary.remove(&num) else {
                continue;
            };
            let Some(s) = self.pending_shadow.remove(&num) else {
                self.pending_primary.insert(num, p);
                continue;
            };
            self.pending_bytes = self
                .pending_bytes
                .saturating_sub(p.frame.len() + s.frame.len());

            // Evict any strictly older unmatched frames below this finalized block?
            // Wait: leave older unmatched entries only if they might still arrive, unless
            // we have finalized past them (once `last_finalized` advances to `num`, any
            // entry `< num` could never match a future arrival because offers <= last_finalized
            // are skipped). Prune stale unmatched entries `< num` and count them as evicted.
            self.prune_below(num);

            let skew_ms = if s.recv >= p.recv {
                s.recv.duration_since(p.recv).as_secs_f64() * 1000.0
            } else {
                -(p.recv.duration_since(s.recv).as_secs_f64() * 1000.0)
            };
            self.arrival_skew_count += 1;
            self.arrival_skew_sum_ms += skew_ms;
            let abs_skew = skew_ms.abs();
            if abs_skew > self.arrival_skew_max_abs_ms {
                self.arrival_skew_max_abs_ms = abs_skew;
            }

            let compared_bytes = p.payload_bytes().saturating_add(s.payload_bytes());
            self.bytes_compared = self.bytes_compared.saturating_add(compared_bytes);
            self.blocks_compared += 1;
            self.first_compared = Some(self.first_compared.map_or(num, |f| f.min(num)));
            self.last_compared = Some(self.last_compared.map_or(num, |l| l.max(num)));
            self.last_finalized = Some(self.last_finalized.map_or(num, |lf| lf.max(num)));

            let divergence = self.compare_pair(num, &p, &s);
            if let Some(ref div) = divergence {
                self.divergent_blocks += 1;
                self.last_divergence_block = Some(num);
                for f in &div.fields {
                    *self
                        .field_divergence_counts
                        .entry(f.field.clone())
                        .or_insert(0) += 1;
                }
                if self.cfg.report_divergences > 0 {
                    if self.divergences.len() >= self.cfg.report_divergences {
                        self.divergences.pop_front();
                        self.divergences_truncated = true;
                    }
                    self.divergences.push_back(div.clone());
                } else {
                    self.divergences_truncated = true;
                }
            } else {
                self.blocks_identical += 1;
            }

            out.push(FinalizedBlock {
                block_num: num,
                bytes_compared: compared_bytes,
                divergence,
            });
        }
        out
    }

    fn prune_below(&mut self, floor: u32) {
        while self
            .pending_primary
            .keys()
            .next()
            .is_some_and(|&k| k < floor)
        {
            if let Some((_, old)) = self.pending_primary.pop_first() {
                self.pending_bytes = self.pending_bytes.saturating_sub(old.frame.len());
                self.evicted_primary += 1;
            }
        }
        while self
            .pending_shadow
            .keys()
            .next()
            .is_some_and(|&k| k < floor)
        {
            if let Some((_, old)) = self.pending_shadow.pop_first() {
                self.pending_bytes = self.pending_bytes.saturating_sub(old.frame.len());
                self.evicted_shadow += 1;
            }
        }
    }

    fn compare_pair(
        &self,
        block_num: u32,
        p: &SideFrame,
        s: &SideFrame,
    ) -> Option<BlockDivergence> {
        let mut fields = Vec::new();
        let cfg = &self.cfg.fields;

        if cfg.this_block {
            let (pb, pl) = encode_position(Some(&p.this_block));
            let (sb, sl) = encode_position(Some(&s.this_block));
            if let Some(d) = diff_field(SHIP_DIFF_FIELDS[0], Some(&pb[..pl]), Some(&sb[..sl])) {
                fields.push(d);
            }
        }
        if cfg.prev_block {
            let (pb, pl) = encode_position(p.prev_block.as_ref());
            let (sb, sl) = encode_position(s.prev_block.as_ref());
            if let Some(d) = diff_field(SHIP_DIFF_FIELDS[1], Some(&pb[..pl]), Some(&sb[..sl])) {
                fields.push(d);
            }
        }
        if cfg.block {
            if let Some(d) = diff_field(
                SHIP_DIFF_FIELDS[2],
                p.spans.block_slice(&p.frame),
                s.spans.block_slice(&s.frame),
            ) {
                fields.push(d);
            }
        }
        if cfg.traces {
            if let Some(d) = diff_field(
                SHIP_DIFF_FIELDS[3],
                p.spans.traces_slice(&p.frame),
                s.spans.traces_slice(&s.frame),
            ) {
                fields.push(d);
            }
        }
        if cfg.deltas {
            if let Some(d) = diff_field(
                SHIP_DIFF_FIELDS[4],
                p.spans.deltas_slice(&p.frame),
                s.spans.deltas_slice(&s.frame),
            ) {
                fields.push(d);
            }
        }
        if cfg.finality_data {
            if let Some(d) = diff_field(
                SHIP_DIFF_FIELDS[5],
                p.spans.finality_slice(&p.frame),
                s.spans.finality_slice(&s.frame),
            ) {
                fields.push(d);
            }
        }

        if fields.is_empty() {
            return None;
        }
        Some(BlockDivergence {
            block_num,
            spring_block_id: Some(hex_32(&p.this_block.id)),
            rust_block_id: Some(hex_32(&s.this_block.id)),
            missing_on: None,
            fields,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ship::wire::{classify_upstream, UpstreamMsg};
    use mock_ship::protocol::{encode_blocks_result, BlockFields};

    struct Rng(u64);

    impl Rng {
        fn new(seed: u64) -> Self {
            Self(seed.max(1))
        }
        fn next(&mut self) -> u64 {
            let mut x = self.0;
            x ^= x >> 12;
            x ^= x << 25;
            x ^= x >> 27;
            self.0 = x;
            x.wrapping_mul(0x2545_f491_4f6c_dd1d)
        }
        fn below(&mut self, n: u64) -> u64 {
            self.next() % n.max(1)
        }
        fn chance(&mut self, pct: u64) -> bool {
            self.below(100) < pct
        }
    }

    /// Fork-seeded chain model matching `src/session/lockstep.rs`.
    struct Chain {
        head: u32,
        lib: u32,
        forks: Vec<(u32, u8)>,
    }

    impl Chain {
        fn new() -> Self {
            Self {
                head: 20,
                lib: 10,
                forks: Vec::new(),
            }
        }
        fn id_at(&self, n: u32, fork_count: usize) -> [u8; 32] {
            let seed = self.forks[..fork_count]
                .iter()
                .rev()
                .find(|(from, _)| *from <= n)
                .map_or(0, |(_, seed)| *seed);
            let mut id = [seed; 32];
            id[..4].copy_from_slice(&n.to_be_bytes());
            id
        }
        fn id(&self, n: u32) -> [u8; 32] {
            self.id_at(n, self.forks.len())
        }
        fn payload_at(&self, n: u32, tag: u8, len: usize, fork_count: usize) -> Vec<u8> {
            let seed = self.forks[..fork_count]
                .iter()
                .rev()
                .find(|(from, _)| *from <= n)
                .map_or(0, |(_, seed)| *seed);
            let mut out = Vec::with_capacity(len);
            for i in 0..len {
                out.push(
                    ((n as usize).wrapping_mul(17)
                        ^ i.wrapping_mul(31)
                        ^ usize::from(tag)
                        ^ usize::from(seed)) as u8,
                );
            }
            out
        }
        fn payload(&self, n: u32, tag: u8, len: usize) -> Vec<u8> {
            self.payload_at(n, tag, len, self.forks.len())
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn make_frame(
        head: (u32, [u8; 32]),
        lib: (u32, [u8; 32]),
        this_block: Option<(u32, [u8; 32])>,
        prev_block: Option<(u32, [u8; 32])>,
        block: Option<&[u8]>,
        traces: Option<&[u8]>,
        deltas: Option<&[u8]>,
        finality: Option<&[u8]>,
    ) -> (Bytes, ResultHead) {
        let raw = encode_blocks_result(&BlockFields {
            v1: true,
            head,
            lib,
            this_block,
            prev_block,
            block,
            traces,
            deltas,
            finality,
        });
        let UpstreamMsg::Blocks(h) = classify_upstream(&raw) else {
            panic!("valid block result");
        };
        (Bytes::from(raw), h)
    }

    #[test]
    fn sha256_empty_and_known_vector() {
        assert_eq!(
            sha256_hex(b""),
            "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
        );
        assert_eq!(
            sha256_hex(b"abc"),
            "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
        );
    }

    #[test]
    fn diff_field_absent_vs_empty_and_prefix_diff() {
        // Absent vs present-empty must diverge with len_delta=0, offset=None, sha256 on present side.
        let d = diff_field("traces", None, Some(&[])).expect("absent vs empty diverges");
        assert_eq!(d.spring_len, None);
        assert_eq!(d.rust_len, Some(0));
        assert_eq!(d.len_delta, 0);
        assert_eq!(d.first_diff_offset, None);
        assert_eq!(d.spring_sha256, None);
        assert_eq!(
            d.rust_sha256.as_deref(),
            Some("e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855")
        );

        // Both absent or both empty are identical.
        assert!(diff_field("traces", None, None).is_none());
        assert!(diff_field("traces", Some(&[]), Some(&[])).is_none());

        // Strict prefix reports shorter length as first_diff_offset.
        let a = vec![0x42u8; 130];
        let b = vec![0x42u8; 145];
        let p = diff_field("deltas", Some(&a), Some(&b)).expect("prefix diff");
        assert_eq!(p.first_diff_offset, Some(130));
        assert_eq!(p.len_delta, 15);
        assert_eq!(p.spring_sha256.as_deref(), Some(sha256_hex(&a).as_str()));
        assert_eq!(p.rust_sha256.as_deref(), Some(sha256_hex(&b).as_str()));
    }

    #[test]
    fn single_byte_tamper_in_every_field_produces_exact_divergence() {
        let chain = Chain::new();
        let n = 15u32;
        let head = (20, chain.id(20));
        let lib = (18, chain.id(18));
        let this_b = (n, chain.id(n));
        let prev_b = (n - 1, chain.id(n - 1));
        let blk = chain.payload(n, 1, 96);
        let trc = chain.payload(n, 2, 140);
        let dlt = chain.payload(n, 3, 80);
        let fin = chain.payload(n, 4, 64);

        for (idx, field_name) in SHIP_DIFF_FIELDS.iter().enumerate() {
            let mut cmp = Comparator::new(ComparatorConfig::default());
            let now = Instant::now();
            let (pf, ph) = make_frame(
                head,
                lib,
                Some(this_b),
                Some(prev_b),
                Some(&blk),
                Some(&trc),
                Some(&dlt),
                Some(&fin),
            );

            let mut s_this = this_b;
            let mut s_prev = prev_b;
            let mut s_blk = blk.clone();
            let mut s_trc = trc.clone();
            let mut s_dlt = dlt.clone();
            let mut s_fin = fin.clone();
            let expected_offset: u64 = match idx {
                0 => {
                    s_this.1[7] ^= 0x01;
                    5 + 7 // [present=1][num=4][id=32]
                }
                1 => {
                    s_prev.1[19] ^= 0x80;
                    5 + 19
                }
                2 => {
                    s_blk[73] ^= 0xFF;
                    73
                }
                3 => {
                    s_trc[129] ^= 0x10;
                    129
                }
                4 => {
                    s_dlt[0] ^= 0x01;
                    0
                }
                _ => {
                    s_fin[63] ^= 0x40;
                    63
                }
            };
            let (sf, sh) = make_frame(
                head,
                lib,
                Some(s_this),
                Some(s_prev),
                Some(&s_blk),
                Some(&s_trc),
                Some(&s_dlt),
                Some(&s_fin),
            );
            cmp.offer_primary(pf, ph, now);
            cmp.offer_shadow(sf, sh, now);
            let fin_res = cmp.finalize();
            assert_eq!(fin_res.len(), 1, "field={field_name}");
            let div = fin_res[0].divergence.as_ref().expect("divergence");
            assert_eq!(div.block_num, n);
            assert_eq!(div.fields.len(), 1, "exactly one field for {field_name}");
            assert_eq!(div.fields[0].field, *field_name);
            assert_eq!(div.fields[0].first_diff_offset, Some(expected_offset));
            assert_ne!(div.fields[0].spring_sha256, div.fields[0].rust_sha256);
        }
    }

    /// Lockstep-style randomized property test: 5 seeds × 20,000 steps exercising
    /// independent lag, forks above LIB, drops, reconnects, prefix diffs,
    /// absent-vs-empty payloads, single-byte tampers, and strict memory budget caps.
    #[test]
    fn property_lockstep_5_seeds_x_20k_steps() {
        let mut total_rewinds = 0u64;
        let mut total_evictions = 0u64;
        let mut total_prefix_diffs = 0u64;
        let mut total_absent_vs_empty = 0u64;
        let mut total_identical = 0u64;
        let mut total_tampers = 0u64;

        for seed in 1u64..=5 {
            let mut rng = Rng::new(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15));
            let mut chain = Chain::new();
            let byte_budget = 64 * 1024;
            let mut cmp = Comparator::new(ComparatorConfig {
                max_pending_blocks: 32,
                max_pending_bytes: byte_budget,
                report_divergences: 200,
                fields: CompareFields::all(),
            });

            let mut p_cursor: u32 = 1;
            let mut s_cursor: u32 = 1;
            let mut p_forks: usize = 0;
            let mut s_forks: usize = 0;
            let mut p_lib_seen: u32 = chain.lib;
            let mut s_lib_seen: u32 = chain.lib;
            let mut fork_seq: u8 = 1;
            let now = Instant::now();

            #[derive(Clone, Copy)]
            enum Mutation {
                FlipTrace(usize),
                PrefixDelta,
                OmitBlock,
                EmptyVsAbsentFinality,
            }
            // Track deterministic mutations at specific blocks (persisting across forks/reconnects,
            // matching a real node serving deterministic stored data for block N).
            let mut expected_tamper: BTreeMap<u32, Mutation> = BTreeMap::new();
            let mut shadow_first_seen: std::collections::HashSet<u32> =
                std::collections::HashSet::new();

            for _step in 0..20_000 {
                // Advance chain head & LIB occasionally.
                if rng.chance(25) {
                    chain.head += 1;
                    if chain.head > chain.lib + 8 && rng.chance(60) {
                        chain.lib += 1;
                    }
                }
                // Trigger a fork strictly above LIB.
                if rng.chance(3) && chain.head > chain.lib + 1 {
                    let fork_at =
                        chain.lib + 1 + (rng.below(u64::from(chain.head - chain.lib)) as u32);
                    fork_seq = fork_seq.wrapping_add(1).max(1);
                    chain.forks.push((fork_at, fork_seq));
                }

                // Independently propagate forks & LIB updates to each side (just like real
                // nodes learning about forks at different instants). A side only advances its
                // LIB past a fork point once it has observed that fork and rewound its cursor.
                if p_forks < chain.forks.len() && rng.chance(40) {
                    let (fork_at, _) = chain.forks[p_forks];
                    p_forks += 1;
                    if p_cursor > fork_at {
                        p_cursor = fork_at;
                    }
                }
                if s_forks < chain.forks.len() && rng.chance(40) {
                    let (fork_at, _) = chain.forks[s_forks];
                    s_forks += 1;
                    if s_cursor > fork_at {
                        s_cursor = fork_at;
                    }
                }
                if p_forks == chain.forks.len() {
                    p_lib_seen = chain.lib;
                }
                if s_forks == chain.forks.len() {
                    s_lib_seen = chain.lib;
                }

                // Simulate independent disconnect-reconnect rewind to last_finalized + 1.
                if rng.chance(2) {
                    let resume = cmp.last_finalized().map_or(1, |lf| lf + 1);
                    if rng.chance(50) {
                        p_cursor = resume;
                        p_forks = chain.forks.len();
                        p_lib_seen = chain.lib;
                    } else {
                        s_cursor = resume;
                        s_forks = chain.forks.len();
                        s_lib_seen = chain.lib;
                    }
                }
                // Occasionally skip a block on one side to exercise eviction under lag.
                if rng.chance(1) && s_cursor + 40 < chain.head {
                    s_cursor += 2;
                }

                // Offer next primary block if behind head.
                let mut offered_any = false;
                if p_cursor <= chain.head && rng.chance(65) {
                    let n = p_cursor;
                    p_cursor += 1;
                    let blk = chain.payload_at(n, 1, 64, p_forks);
                    let trc = chain.payload_at(n, 2, 96, p_forks);
                    let dlt = chain.payload_at(n, 3, 48, p_forks);
                    let fin_bytes = chain.payload_at(n, 4, 32, p_forks);
                    let fin: Option<&[u8]> = if matches!(
                        expected_tamper.get(&n),
                        Some(Mutation::EmptyVsAbsentFinality)
                    ) {
                        Some(&[])
                    } else {
                        Some(&fin_bytes)
                    };
                    let (f, h) = make_frame(
                        (chain.head, chain.id_at(chain.head, p_forks)),
                        (p_lib_seen, chain.id_at(p_lib_seen, p_forks)),
                        Some((n, chain.id_at(n, p_forks))),
                        (n > 1).then(|| (n - 1, chain.id_at(n - 1, p_forks))),
                        Some(&blk),
                        Some(&trc),
                        Some(&dlt),
                        fin,
                    );
                    cmp.offer_primary(f, h, now);
                    offered_any = true;
                }

                // Offer next shadow block if behind head (with rare controlled mutation on finalized-bound block).
                if s_cursor <= chain.head && rng.chance(65) {
                    let n = s_cursor;
                    s_cursor += 1;
                    let mut blk = Some(chain.payload_at(n, 1, 64, s_forks));
                    let mut trc = Some(chain.payload_at(n, 2, 96, s_forks));
                    let mut dlt = Some(chain.payload_at(n, 3, 48, s_forks));
                    let mut fin = Some(chain.payload_at(n, 4, 32, s_forks));

                    // Decide once on the VERY FIRST emission of a block (before primary has
                    // finalized it) whether shadow carries a deterministic fault.
                    let first_emission = shadow_first_seen.insert(n);
                    if first_emission
                        && cmp.last_finalized().is_none_or(|lf| n > lf)
                        && !expected_tamper.contains_key(&n)
                        && rng.below(120) == 0
                    {
                        let m = match rng.below(4) {
                            0 => Mutation::FlipTrace((rng.below(96)) as usize),
                            1 => Mutation::PrefixDelta,
                            2 => Mutation::OmitBlock,
                            _ => Mutation::EmptyVsAbsentFinality,
                        };
                        // Only assign EmptyVsAbsentFinality if primary hasn't already sent `n`.
                        if !matches!(m, Mutation::EmptyVsAbsentFinality) || p_cursor <= n {
                            expected_tamper.insert(n, m);
                        }
                    }
                    if let Some(&m) = expected_tamper.get(&n) {
                        match m {
                            Mutation::FlipTrace(off) => {
                                trc.as_mut().unwrap()[off] ^= 0x55;
                            }
                            Mutation::PrefixDelta => {
                                dlt.as_mut().unwrap().extend_from_slice(&[1, 2, 3, 4, 5]);
                            }
                            Mutation::OmitBlock => {
                                blk = None;
                            }
                            Mutation::EmptyVsAbsentFinality => {
                                fin = None;
                            }
                        }
                    }

                    let (f, h) = make_frame(
                        (chain.head, chain.id_at(chain.head, s_forks)),
                        (s_lib_seen, chain.id_at(s_lib_seen, s_forks)),
                        Some((n, chain.id_at(n, s_forks))),
                        (n > 1).then(|| (n - 1, chain.id_at(n - 1, s_forks))),
                        blk.as_deref(),
                        trc.as_deref(),
                        dlt.as_deref(),
                        fin.as_deref(),
                    );
                    cmp.offer_shadow(f, h, now);
                    offered_any = true;
                }

                // Invariant (iv): memory budget is NEVER exceeded after any offer.
                assert!(
                    cmp.pending_bytes() <= byte_budget,
                    "seed={seed}: pending_bytes {} exceeded budget {byte_budget}",
                    cmp.pending_bytes()
                );

                if offered_any {
                    let wm = cmp.stats().lib_primary.min(cmp.stats().lib_shadow);
                    let finalized = cmp.finalize();
                    for fb in finalized {
                        // Invariant (i): no finalized block above min(lib_p, lib_s).
                        assert!(
                            fb.block_num <= wm,
                            "seed={seed}: finalized block {} > watermark {wm}",
                            fb.block_num
                        );
                        match expected_tamper.remove(&fb.block_num) {
                            None => {
                                // Invariant (ii): identical finalized streams give zero divergences.
                                assert!(
                                    fb.divergence.is_none(),
                                    "seed={seed}: unexpected divergence at block {}: {:?}",
                                    fb.block_num,
                                    fb.divergence
                                );
                                total_identical += 1;
                            }
                            Some(m) => {
                                let (exp_field, exp_off) = match m {
                                    Mutation::FlipTrace(off) => ("traces", Some(off as u64)),
                                    Mutation::PrefixDelta => ("deltas", Some(48)),
                                    Mutation::OmitBlock => ("block", None),
                                    Mutation::EmptyVsAbsentFinality => ("finality_data", None),
                                };
                                // Invariant (iii): injected tamper produces exact single-field divergence.
                                let div = fb
                                    .divergence
                                    .expect("expected divergence for tampered block");
                                assert_eq!(div.fields.len(), 1);
                                assert_eq!(div.fields[0].field, exp_field);
                                assert_eq!(div.fields[0].first_diff_offset, exp_off);
                                match m {
                                    Mutation::PrefixDelta => total_prefix_diffs += 1,
                                    Mutation::OmitBlock | Mutation::EmptyVsAbsentFinality => {
                                        if matches!(m, Mutation::EmptyVsAbsentFinality) {
                                            assert_eq!(div.fields[0].spring_len, Some(0));
                                            assert_eq!(div.fields[0].rust_len, None);
                                            assert_eq!(div.fields[0].len_delta, 0);
                                        }
                                        total_absent_vs_empty += 1;
                                    }
                                    Mutation::FlipTrace(_) => total_tampers += 1,
                                }
                            }
                        }
                    }
                    assert!(cmp.pending_bytes() <= byte_budget);
                }
            }

            let st = cmp.stats();
            total_rewinds += st.rewinds_primary + st.rewinds_shadow;
            total_evictions += st.evicted_primary + st.evicted_shadow;
        }

        // Acceptance gate: every code path exercised at least once across 5 seeds × 20k steps.
        assert!(total_identical > 0, "must finalize identical blocks");
        assert!(total_rewinds > 0, "must exercise fork rewinds");
        assert!(total_evictions > 0, "must exercise pending eviction");
        assert!(total_tampers > 0, "must exercise single-byte tamper");
        assert!(total_prefix_diffs > 0, "must exercise prefix diff");
        assert!(total_absent_vs_empty > 0, "must exercise absent-vs-present");
    }
}
