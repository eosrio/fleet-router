//! End-to-end integration tests for the non-blocking SHiP shadow comparator.

mod common;

use std::time::{Duration, Instant};

use common::{
    base_config, http_get, metric_value, read_blocks, read_msg, server, wait_metric, ws_connect,
    RouterProcess,
};
use futures::SinkExt;
use mock_ship::client::{blocks, BlocksReq};
use mock_ship::{MockShipConfig, MockShipHandle, MockShipServer, TamperField};
use serde_json::{json, Value};
use tokio::net::TcpListener;
use tokio::time::sleep;
use tokio_tungstenite::tungstenite::Message;

fn live_with_finality(begin: u32, head: u32) -> MockShipConfig {
    let mut cfg = MockShipConfig::live(begin, head);
    cfg.block_data_size = 64;
    cfg.finality_data_begin_block = begin;
    cfg.finality_data_end_block = 0;
    cfg.chain_id = [0xAB; 32];
    cfg
}

async fn start_mock(cfg: MockShipConfig) -> (String, MockShipHandle) {
    let srv = MockShipServer::new(cfg).await;
    let ep = srv.addr().to_string();
    (ep, srv.start())
}

async fn wait_metric_ge(port: u16, series: &str, target: f64, within: Duration) {
    let deadline = Instant::now() + within;
    let mut last = None;
    loop {
        if let Some(val) = metric_value(port, series).await {
            last = Some(val);
            if val >= target {
                return;
            }
        }
        if Instant::now() > deadline {
            panic!("metric `{series}` did not reach >= {target} within {within:?} (last={last:?})");
        }
        sleep(Duration::from_millis(50)).await;
    }
}

#[tokio::test]
async fn probe_identical_streams_compare_with_zero_divergences() {
    let (primary_ep, _primary) = start_mock(live_with_finality(1, 60)).await;
    let (shadow_ep, _shadow) = start_mock(live_with_finality(1, 60)).await;

    let mut cfg = base_config(&[server("spring-1", &primary_ep)]);
    cfg["shadow"] = json!({
        "enabled": true,
        "mode": "probe",
        "primary": "spring-1",
        "name": "antelope-node",
        "endpoint": format!("ws://{shadow_ep}"),
        "start_block": 1,
        "irreversible_only": true,
        "reconnect_ms": 200
    });

    let router = RouterProcess::start(cfg).await;
    let mport = router.metrics();

    wait_metric(mport, "fleet_router_shadow_up 1", Duration::from_secs(5)).await;
    wait_metric_ge(
        mport,
        "fleet_router_shadow_blocks_compared_total",
        50.0,
        Duration::from_secs(5),
    )
    .await;

    for field in [
        "this_block",
        "prev_block",
        "block",
        "traces",
        "deltas",
        "finality_data",
    ] {
        let series = format!("fleet_router_shadow_divergences_total{{field=\"{field}\"}}");
        let val = metric_value(mport, &series).await.unwrap_or(-1.0);
        assert_eq!(val, 0.0, "expected 0 divergences for {field}");
    }
}

#[tokio::test]
async fn probe_detects_tamper_in_each_ship_field_and_emits_error_event() {
    let cases = [
        (TamperField::ThisBlock, "this_block"),
        (TamperField::PrevBlock, "prev_block"),
        (TamperField::Block, "block"),
        (TamperField::Traces, "traces"),
        (TamperField::Deltas, "deltas"),
        (TamperField::Finality, "finality_data"),
    ];

    for (tamper_field, field_name) in cases {
        let (primary_ep, _primary) = start_mock(live_with_finality(1, 40)).await;
        let mut s_cfg = live_with_finality(1, 40);
        s_cfg.tamper_at_block = Some((15, tamper_field, 3));
        let (shadow_ep, _shadow) = start_mock(s_cfg).await;

        let mut cfg = base_config(&[server("spring-1", &primary_ep)]);
        cfg["dashboard"] = json!({ "enabled": true });
        cfg["shadow"] = json!({
            "enabled": true,
            "mode": "probe",
            "primary": "spring-1",
            "name": "antelope-node",
            "endpoint": format!("ws://{shadow_ep}"),
            "start_block": 1,
            "irreversible_only": true,
            "reconnect_ms": 200
        });

        let router = RouterProcess::start(cfg).await;
        let mport = router.metrics();

        let series = format!("fleet_router_shadow_divergences_total{{field=\"{field_name}\"}}");
        wait_metric_ge(mport, &series, 1.0, Duration::from_secs(5)).await;
        assert_eq!(
            metric_value(mport, &series).await,
            Some(1.0),
            "expected exactly 1 divergence for {field_name}"
        );
        assert_eq!(
            metric_value(mport, "fleet_router_shadow_last_divergence_block").await,
            Some(15.0)
        );

        let (status, body) = http_get(mport, "/api/v1/events")
            .await
            .expect("GET /api/v1/events");
        assert_eq!(status, 200);
        let events: Value = serde_json::from_str(&body).expect("parse events");
        let list = events["events"].as_array().expect("events array");
        let found = list.iter().any(|ev| {
            ev["level"] == "error"
                && ev["kind"] == "shadow_divergence"
                && ev["message"]
                    .as_str()
                    .is_some_and(|m| m.contains("block 15:") && m.contains(field_name))
        });
        assert!(
            found,
            "expected Error shadow_divergence event for {field_name}; events={list:?}"
        );
    }
}

#[tokio::test]
async fn probe_shadow_down_never_breaks_ready() {
    let (primary_ep, _primary) = start_mock(live_with_finality(1, 50)).await;
    // Bind and immediately drop a port so connections are reliably refused.
    let dead_port = {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        listener.local_addr().unwrap().port()
    };

    let mut cfg = base_config(&[server("spring-1", &primary_ep)]);
    cfg["shadow"] = json!({
        "enabled": true,
        "mode": "probe",
        "primary": "spring-1",
        "name": "antelope-node",
        "endpoint": format!("ws://127.0.0.1:{dead_port}"),
        "start_block": 1,
        "reconnect_ms": 200
    });

    let router = RouterProcess::start(cfg).await;
    let mport = router.metrics();

    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        if let Some((200, _)) = http_get(mport, "/ready").await {
            break;
        }
        assert!(
            Instant::now() <= deadline,
            "/ready did not become 200 while shadow was down"
        );
        sleep(Duration::from_millis(50)).await;
    }
    wait_metric(mport, "fleet_router_shadow_up 0", Duration::from_secs(5)).await;

    let (code, body) = http_get(mport, "/ready").await.expect("GET /ready");
    assert_eq!(
        code, 200,
        "/ready must stay 200 when shadow is down: {body}"
    );
    assert_eq!(
        metric_value(mport, "fleet_router_shadow_up").await,
        Some(0.0)
    );
}

#[tokio::test]
async fn probe_shadow_is_never_routed_client_traffic() {
    let (primary_ep, _primary) = start_mock(live_with_finality(1, 50)).await;
    let (shadow_ep, shadow) = start_mock(live_with_finality(1, 50)).await;

    let mut cfg = base_config(&[server("spring-1", &primary_ep)]);
    cfg["shadow"] = json!({
        "enabled": true,
        "mode": "probe",
        "primary": "spring-1",
        "name": "antelope-node",
        "endpoint": format!("ws://{shadow_ep}"),
        "start_block": 1,
        "reconnect_ms": 200
    });

    let router = RouterProcess::start(cfg).await;
    let mport = router.metrics();
    wait_metric(mport, "fleet_router_shadow_up 1", Duration::from_secs(5)).await;

    // Connect a real SHiP client to the proxy and stream 15 blocks.
    let (mut writer, mut reader) = ws_connect(&router.ws_url()).await;
    let abi = read_msg(&mut reader, Duration::from_secs(5)).await;
    assert!(matches!(abi, Message::Text(_)));
    let req = blocks(&BlocksReq {
        v1: false,
        start: 1,
        end: 16,
        max_in_flight: 16,
        have_positions: Vec::new(),
        irreversible_only: false,
        fetch_block: true,
        fetch_traces: true,
        fetch_deltas: true,
        fetch_finality_data: false,
    });
    writer.send(Message::Binary(req.into())).await.unwrap();
    let (received, close) = read_blocks(&mut reader, 15, Duration::from_secs(5)).await;
    assert!(close.is_none(), "unexpected close: {close:?}");
    assert_eq!(received.len(), 15);
    assert_eq!(received[0].this.map(|p| p.0), Some(1));
    assert_eq!(received[14].this.map(|p| p.0), Some(15));
    drop(writer);
    drop(reader);

    // Shadow must have accepted ONLY the comparator's single link, never the client session.
    assert_eq!(
        shadow.sessions_accepted(),
        1,
        "shadow must never receive routed client sessions"
    );
}

#[tokio::test]
async fn probe_reversible_fork_converges_with_zero_false_divergences() {
    let (primary_ep, primary) = start_mock(live_with_finality(1, 30)).await;
    let (shadow_ep, shadow) = start_mock(live_with_finality(1, 30)).await;

    let mut cfg = base_config(&[server("spring-1", &primary_ep)]);
    cfg["shadow"] = json!({
        "enabled": true,
        "mode": "probe",
        "primary": "spring-1",
        "name": "antelope-node",
        "endpoint": format!("ws://{shadow_ep}"),
        "start_block": 1,
        "irreversible_only": false,
        "reconnect_ms": 200
    });

    let router = RouterProcess::start(cfg).await;
    let mport = router.metrics();

    // Wait for initial LIB=20 blocks to be finalized and compared cleanly.
    wait_metric_ge(
        mport,
        "fleet_router_shadow_blocks_compared_total",
        20.0,
        Duration::from_secs(5),
    )
    .await;

    // Trigger a fork strictly above LIB (block 25) on shadow first, then primary,
    // and advance both clocks past block 25 into finality (head=45, lib=35).
    shadow.fork(25, 0x77);
    sleep(Duration::from_millis(120)).await;
    primary.fork(25, 0x77);
    primary.set_head(45, 35);
    shadow.set_head(45, 35);

    wait_metric_ge(
        mport,
        "fleet_router_shadow_blocks_compared_total",
        35.0,
        Duration::from_secs(5),
    )
    .await;

    for field in [
        "this_block",
        "prev_block",
        "block",
        "traces",
        "deltas",
        "finality_data",
    ] {
        let series = format!("fleet_router_shadow_divergences_total{{field=\"{field}\"}}");
        assert_eq!(
            metric_value(mport, &series).await,
            Some(0.0),
            "fork above LIB must not cause false divergence on {field}"
        );
    }
    let rewinds = metric_value(mport, "fleet_router_shadow_rewinds_total{side=\"shadow\"}")
        .await
        .unwrap_or(0.0);
    assert!(rewinds >= 1.0, "expected shadow rewind to be counted");
}

#[tokio::test]
async fn control_api_shadow_summary_report_and_auth_gated_reset() {
    const TOKEN: &str = "shadow-control-test-token-1234";

    let (primary_ep, _primary) = start_mock(live_with_finality(1, 40)).await;
    let mut s_cfg = live_with_finality(1, 40);
    s_cfg.tamper_at_block = Some((15, TamperField::Traces, 7));
    let (shadow_ep, _shadow) = start_mock(s_cfg).await;

    let mut cfg = base_config(&[server("spring-1", &primary_ep)]);
    cfg["dashboard"] = json!({
        "enabled": true,
        "control_token": TOKEN
    });
    cfg["shadow"] = json!({
        "enabled": true,
        "mode": "probe",
        "primary": "spring-1",
        "name": "antelope-node",
        "endpoint": format!("ws://{shadow_ep}"),
        "start_block": 1,
        "irreversible_only": true,
        "reconnect_ms": 200
    });

    let router = RouterProcess::start(cfg).await;
    let mport = router.metrics();
    wait_metric_ge(
        mport,
        "fleet_router_shadow_divergences_total{field=\"traces\"}",
        1.0,
        Duration::from_secs(5),
    )
    .await;

    let client = reqwest::Client::new();
    let base = format!("http://127.0.0.1:{mport}");

    // 1. GET /api/v1/shadow returns per-listener summary.
    let summary: Value = client
        .get(format!("{base}/api/v1/shadow"))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    let shadows = summary["shadows"].as_array().expect("shadows array");
    assert_eq!(shadows.len(), 1);
    assert_eq!(shadows[0]["listener"], "default");
    assert_eq!(shadows[0]["divergent_blocks"], 1);
    assert_eq!(shadows[0]["last_divergence_block"], 15);
    assert_eq!(
        shadows[0]["recent_divergences"].as_array().unwrap().len(),
        1
    );

    // 2. GET /api/v1/status carries listener.shadow for the dashboard Shadow card.
    let status: Value = client
        .get(format!("{base}/api/v1/status"))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(status["listeners"][0]["shadow"]["divergent_blocks"], 1);

    // 3. GET /api/v1/shadow/default/report matches the golden antelope-ship-diff/v1 key schema verbatim.
    let report: Value = client
        .get(format!("{base}/api/v1/shadow/default/report"))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    let golden: Value =
        serde_json::from_str(include_str!("fixtures/ship_diff_report.json")).unwrap();

    assert_eq!(report["schema"], "antelope-ship-diff/v1");
    assert_eq!(report["divergent_blocks"], 1);
    assert_eq!(report["field_divergence_counts"]["traces"], 1);
    let div = &report["divergences"][0];
    assert_eq!(div["block_num"], 15);
    assert_eq!(div["missing_on"], Value::Null);
    let fd = &div["fields"][0];
    assert_eq!(fd["field"], "traces");
    assert_eq!(fd["first_diff_offset"], 7);
    assert_eq!(fd["len_delta"], 0);
    assert_ne!(fd["spring_sha256"], fd["rust_sha256"]);

    // Verify 100% key-set parity against golden fixture (ignoring additive `shadow` metadata).
    let golden_keys: std::collections::BTreeSet<&String> =
        golden.as_object().unwrap().keys().collect();
    let report_keys: std::collections::BTreeSet<&String> = report
        .as_object()
        .unwrap()
        .keys()
        .filter(|k| k.as_str() != "shadow")
        .collect();
    assert_eq!(
        report_keys, golden_keys,
        "report top-level keys must match antelope-ship-diff/v1 golden fixture verbatim"
    );
    for side in ["spring", "rust"] {
        let gk: std::collections::BTreeSet<&String> =
            golden[side].as_object().unwrap().keys().collect();
        let rk: std::collections::BTreeSet<&String> =
            report[side].as_object().unwrap().keys().collect();
        assert_eq!(
            rk, gk,
            "{side} EndpointTelemetry keys must match golden fixture"
        );
    }

    // 4. POST /reset and /resample enforce Bearer token authentication.
    let unauth = client
        .post(format!("{base}/api/v1/shadow/default/reset"))
        .send()
        .await
        .unwrap();
    assert_eq!(unauth.status(), reqwest::StatusCode::UNAUTHORIZED);

    let bad_tok = client
        .post(format!("{base}/api/v1/shadow/default/reset"))
        .bearer_auth("wrong-token-00000000")
        .send()
        .await
        .unwrap();
    assert_eq!(bad_tok.status(), reqwest::StatusCode::UNAUTHORIZED);

    let resample_probe = client
        .post(format!("{base}/api/v1/shadow/default/resample"))
        .bearer_auth(TOKEN)
        .send()
        .await
        .unwrap();
    assert_eq!(resample_probe.status(), reqwest::StatusCode::BAD_REQUEST);

    // 5. Authorized POST /reset clears counters and divergence ring.
    let ok_reset = client
        .post(format!("{base}/api/v1/shadow/default/reset"))
        .bearer_auth(TOKEN)
        .send()
        .await
        .unwrap();
    assert_eq!(ok_reset.status(), reqwest::StatusCode::OK);

    let after: Value = client
        .get(format!("{base}/api/v1/shadow/default/report"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(after["divergent_blocks"], 0);
    assert!(after["divergences"].as_array().unwrap().is_empty());
}
