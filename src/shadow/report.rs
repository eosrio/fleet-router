//! Report types for the SHiP shadow comparator, schema-compatible with
//! `antelope-node ship diff` (`antelope-ship-diff/v1`).

use std::collections::BTreeMap;
use std::fmt;

use serde::{Deserialize, Serialize};

/// JSON report schema identifier shared with `antelope-node ship diff`.
pub const SHIP_DIFF_REPORT_SCHEMA: &str = "antelope-ship-diff/v1";

/// Compared field names, in exact SHiP wire order.
pub const SHIP_DIFF_FIELDS: [&str; 6] = [
    "this_block",
    "prev_block",
    "block",
    "traces",
    "deltas",
    "finality_data",
];

/// Which of the two compared endpoints a value refers to.
///
/// Uses the `antelope-ship-diff/v1` wire names (`"spring"` = primary, `"rust"` = shadow)
/// so reports emitted by `fleet-router` and `antelope-node ship diff` are interchangeable.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ShipDiffSide {
    /// Reference primary endpoint.
    Spring,
    /// Candidate shadow endpoint.
    Rust,
}

impl fmt::Display for ShipDiffSide {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Spring => "spring",
            Self::Rust => "rust",
        })
    }
}

/// Half-open block range `[begin, end)`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct BlockRange {
    /// Inclusive first block number.
    pub begin: u32,
    /// Exclusive one-past-last block number.
    pub end: u32,
}

impl BlockRange {
    /// Intersection of two half-open ranges (empty when `begin >= end`).
    pub fn intersect(&self, other: &Self) -> Self {
        let begin = self.begin.max(other.begin);
        let end = self.end.min(other.end);
        if begin >= end {
            Self { begin: 0, end: 0 }
        } else {
            Self { begin, end }
        }
    }
}

/// Byte-level difference in one compared field of one block.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FieldDiff {
    /// Field name (one of [`SHIP_DIFF_FIELDS`]).
    pub field: String,
    /// Primary byte length (`None` when the optional field / block was absent).
    pub spring_len: Option<u64>,
    /// Shadow byte length (`None` when the optional field / block was absent).
    pub rust_len: Option<u64>,
    /// `rust_len - spring_len` (absent counts as `0`).
    pub len_delta: i64,
    /// First differing byte offset (`None` when exactly one side is absent).
    pub first_diff_offset: Option<u64>,
    /// Lowercase hex SHA-256 of the primary bytes.
    pub spring_sha256: Option<String>,
    /// Lowercase hex SHA-256 of the shadow bytes.
    pub rust_sha256: Option<String>,
}

/// One block whose aligned SHiP results differ.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BlockDivergence {
    /// Aligned block number.
    pub block_num: u32,
    /// Primary `this_block.block_id` as 64-character lowercase hex.
    pub spring_block_id: Option<String>,
    /// Shadow `this_block.block_id` as 64-character lowercase hex.
    pub rust_block_id: Option<String>,
    /// Set when one endpoint never delivered this block at all.
    pub missing_on: Option<ShipDiffSide>,
    /// Every differing field, in wire order.
    pub fields: Vec<FieldDiff>,
}

/// Per-endpoint connection, status, latency, and throughput telemetry.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Default)]
pub struct EndpointTelemetry {
    /// Endpoint URL as configured.
    pub url: String,
    /// Resolved socket address (or host:port if not yet resolved).
    pub resolved_addr: String,
    /// TCP connect + RFC 6455 upgrade + ABI frame time (ms).
    pub connect_ms: f64,
    /// `get_status_request` round-trip time (ms).
    pub status_rtt_ms: f64,
    /// Lowercase hex SHA-256 of the initial SHiP ABI JSON text frame.
    pub abi_sha256: String,
    /// Head block number reported by `get_status_result` / stream.
    pub head_block_num: u32,
    /// Head block ID as 64-character lowercase hex.
    pub head_block_id: String,
    /// LIB block number reported by `get_status_result` / stream.
    pub last_irreversible_block_num: u32,
    /// Available range for the requested streams.
    pub available: BlockRange,
    /// `get_blocks_result` messages consumed by the comparator.
    pub messages: u64,
    /// Sum of compared payload bytes (`block` + `traces` + `deltas` + `finality_data`).
    pub payload_bytes: u64,
    /// Fork rewinds observed (`this_block.block_num` rewound or changed id).
    pub rewinds: u64,
    /// Time from `get_blocks_request` to the first result (ms).
    pub first_block_ms: Option<f64>,
    /// Mean gap between consecutive results (ms).
    pub mean_inter_arrival_ms: Option<f64>,
    /// Maximum gap between consecutive results (ms).
    pub max_inter_arrival_ms: Option<f64>,
    /// Time from `get_blocks_request` to the last consumed result (s).
    pub stream_secs: f64,
    /// Consumed results per second.
    pub blocks_per_sec: f64,
    /// Consumed payload MiB per second.
    pub mib_per_sec: f64,
}

/// Optional additive metadata populated by `fleet-router`'s live shadow comparator.
///
/// Omitted when `None` so fixtures emitted by `antelope-node ship diff` round-trip
/// without adding extra keys.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ShadowReportMeta {
    pub listener: String,
    pub mode: String,
    pub primary_name: String,
    pub shadow_name: String,
    pub up: bool,
    pub dropped_queue_full: u64,
    pub dropped_byte_budget: u64,
    pub evicted_primary: u64,
    pub evicted_shadow: u64,
    pub skipped_no_this_block: u64,
    pub skipped_decode_error: u64,
    pub skipped_already_finalized: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub last_error: Option<String>,
}

/// Complete comparator report matching `antelope-node ship diff` (`antelope-ship-diff/v1`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ShipDiffReport {
    /// Report schema identifier (`"antelope-ship-diff/v1"`).
    pub schema: String,
    /// Shared chain ID as 64-character lowercase hex.
    pub chain_id: String,
    /// `true` when both initial SHiP ABI JSON frames are byte-identical.
    pub abi_identical: bool,
    /// `"v1"` (Savanna, finality-aware) or `"v0"`.
    pub protocol: String,
    /// Overlapping available range for the requested streams at status time.
    pub overlap: BlockRange,
    /// Comparison range `[first_compared, last_compared + 1)`.
    pub range: BlockRange,
    /// `irreversible_only` request flag.
    pub irreversible_only: bool,
    /// `fetch_block` request flag.
    pub fetch_block: bool,
    /// `fetch_traces` request flag.
    pub fetch_traces: bool,
    /// `fetch_deltas` request flag.
    pub fetch_deltas: bool,
    /// `fetch_finality_data` request flag (always `false` with `v0`).
    pub fetch_finality_data: bool,
    /// Aligned blocks compared (including unmatched ones).
    pub blocks_compared: u64,
    /// Aligned blocks with zero differing fields.
    pub blocks_identical: u64,
    /// Blocks with at least one differing field.
    pub divergent_blocks: u64,
    /// Blocks delivered by exactly one endpoint.
    pub unmatched_blocks: u64,
    /// Detailed divergences (capped at `report_divergences`).
    pub divergences: Vec<BlockDivergence>,
    /// `true` when `divergences` was capped.
    pub divergences_truncated: bool,
    /// Divergent-block count per field name.
    pub field_divergence_counts: BTreeMap<String, u64>,
    /// Total bytes compared across both endpoints.
    pub bytes_compared: u64,
    /// Always `false` for continuous live shadow comparison.
    pub aborted_fail_fast: bool,
    /// Mean `shadow_arrival - primary_arrival` per aligned block in ms.
    pub arrival_skew_ms_mean: Option<f64>,
    /// Maximum absolute arrival skew per aligned block in ms.
    pub arrival_skew_ms_max_abs: Option<f64>,
    /// Primary endpoint telemetry.
    pub spring: EndpointTelemetry,
    /// Shadow endpoint telemetry.
    pub rust: EndpointTelemetry,
    /// Wall-clock duration of the comparison window in ms.
    pub elapsed_ms: f64,
    /// Optional additive `fleet-router` live shadow metadata.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub shadow: Option<ShadowReportMeta>,
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A real `antelope-node ship diff` report (`antelope-ship-diff/v1`) must
    /// deserialize cleanly and re-serialize with zero missing, renamed, or extra keys.
    #[test]
    fn golden_ship_diff_report_fixture_round_trips_losslessly() {
        let raw = include_str!("../../tests/fixtures/ship_diff_report.json");
        let original: serde_json::Value = serde_json::from_str(raw).expect("parse golden JSON");
        let parsed: ShipDiffReport =
            serde_json::from_str(raw).expect("deserialize into ShipDiffReport");
        assert_eq!(parsed.schema, SHIP_DIFF_REPORT_SCHEMA);
        assert_eq!(parsed.divergent_blocks, 1);
        assert_eq!(parsed.divergences.len(), 1);
        assert_eq!(parsed.divergences[0].block_num, 1234);
        assert_eq!(parsed.divergences[0].fields[0].first_diff_offset, Some(812));
        assert!(parsed.shadow.is_none());

        let reserialized = serde_json::to_value(&parsed).expect("reserialize ShipDiffReport");
        assert_eq!(
            reserialized, original,
            "ShipDiffReport must match antelope-ship-diff/v1 schema verbatim"
        );
    }
}
