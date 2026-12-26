//! End-to-end transport & Phase-1 conformance tests for `oasp-sdk` over both
//! WebSocket (`ws://`) and Unix Domain Socket (`unix://`) transports.

use futures::{SinkExt, StreamExt};
use oasp_sdk::{
    CtxForkParams, CtxHintParams, CtxHintState, CtxPinParams, GroupCreateParams, GroupPolicy,
    HelloParams, KvTier, OASP_PROTOCOL_VERSION, OaspClient, OaspEndpoint, OaspErrorCode, PinSpec,
    ReasoningEffort, Schedule, TaskReprioritizeParams, TaskSubmitParams, WarmMode, WorkloadClass,
};
use serde_json::{Value, json};
use std::collections::HashMap;
use std::sync::Arc;
use tokio::sync::Mutex;
use tokio_tungstenite::tungstenite::Message as WsMessage;

/// Minimal in-process OASP/1.0-draft mock engine handling both WS and UDS frames
/// so we can test every client RPC, error code, multiplexed stream, and broadcast.
#[derive(Default)]
struct MockServerState {
    next_id: u64,
    idempotency: HashMap<String, Value>,
    contexts: HashMap<String, Value>,
    groups_sealed: HashMap<String, bool>,
}

impl MockServerState {
    fn alloc(&mut self, prefix: &str) -> String {
        self.next_id += 1;
        format!("{prefix}_{}", self.next_id)
    }

    fn handle_frame(&mut self, raw: &str) -> Vec<String> {
        let frame: Value = serde_json::from_str(raw).expect("valid JSON");
        let id = frame.get("id").cloned();
        let method = frame["method"].as_str().unwrap_or("");
        let params = frame.get("params").cloned().unwrap_or_else(|| json!({}));

        let ok = |res: Value| -> String {
            json!({"jsonrpc":"2.0","id":id.clone().unwrap_or(Value::Null),"result":res}).to_string()
        };
        let err = |code: i32, msg: &str, data: Option<Value>| -> String {
            let mut e = json!({"code":code,"message":msg});
            if let Some(d) = data {
                e["data"] = d;
            }
            json!({"jsonrpc":"2.0","id":id.clone().unwrap_or(Value::Null),"error":e}).to_string()
        };

        match method {
            "oasp/hello" => vec![ok(json!({
                "protocol": OASP_PROTOCOL_VERSION,
                "engine_epoch_id": "ep_mock_1",
                "principal_id": "tenant:test",
                "server": {"name": "mock-oasp", "version": "0.1.0"},
                "accepted_profiles": ["oasp.core.v1", "oasp.sched.v1", "oasp.group.v1"],
                "limits": {
                    "replay_capacity_events": 128,
                    "replay_ttl_ms": 300000,
                    "idempotency_ttl_ms": 900000,
                    "max_class": "interactive",
                    "max_priority": 255
                },
                "models": [{
                    "id": "mock-deepseek-v41",
                    "modality": "llm",
                    "context_window": 262144,
                    "kv_tiers": ["l1", "l1.5", "l2"],
                    "preemption_modes": ["pause_in_slot"]
                }]
            }))],
            "engine/state.get" => vec![ok(json!({
                "ts_ms": 1700000000000u64,
                "engine_epoch_id": "ep_mock_1",
                "replicas": [{
                    "id": "mock-0",
                    "models": ["mock-deepseek-v41"],
                    "active_slots": 1,
                    "max_slots": 8,
                    "prefill_queue_tokens": 0,
                    "overload": false
                }]
            }))],
            "ctx.fork" => {
                if let Some(k) = params.get("idempotency_key").and_then(Value::as_str)
                    && let Some(prev) = self.idempotency.get(&format!("ctx:{k}"))
                {
                    let mut out = prev.clone();
                    out["deduplicated"] = json!(true);
                    return vec![ok(out)];
                }
                let cid = self.alloc("ctx");
                let res = json!({
                    "ctx_id": cid,
                    "parent_ctx_id": params.get("parent_ctx_id").cloned().unwrap_or(Value::Null),
                    "owner_principal_id": "tenant:test",
                    "model": params.get("model").and_then(Value::as_str).unwrap_or("mock-deepseek-v41"),
                    "token_count": 512,
                    "cached_tokens": 0,
                    "tier": "l1",
                    "replica_id": "mock-0",
                    "pinned_until_ms": 1700000060000u64,
                    "deduplicated": false
                });
                self.contexts.insert(cid.clone(), res.clone());
                if let Some(k) = params.get("idempotency_key").and_then(Value::as_str) {
                    self.idempotency.insert(format!("ctx:{k}"), res.clone());
                }
                vec![ok(res)]
            }
            "ctx.inspect" => {
                let cid = params["ctx_id"].as_str().unwrap_or("");
                if cid == "ctx_forbidden" {
                    return vec![err(-32003, "permission denied", None)];
                }
                match self.contexts.get(cid) {
                    Some(c) => vec![ok(json!({
                        "ctx_id": cid,
                        "owner_principal_id": "tenant:test",
                        "model": c["model"],
                        "token_count": c["token_count"],
                        "tier": c["tier"],
                        "replica_id": "mock-0",
                        "children_count": 0,
                        "created_at_ms": 1700000000000u64
                    }))],
                    None => vec![err(-32010, "ctx not found", None)],
                }
            }
            "ctx.pin" => vec![ok(json!({
                "ok": true,
                "ctx_id": params["ctx_id"],
                "tier": "l1",
                "pinned_until_ms": 1700000120000u64
            }))],
            "ctx.unpin" => vec![ok(json!({"ok": true, "ctx_id": params["ctx_id"]}))],
            "ctx.hint" => {
                let cid = params["ctx_id"].as_str().unwrap_or("");
                let tier = match params["state"].as_str().unwrap_or("") {
                    "tool_wait" => "l1.5",
                    "cold" => "l2",
                    _ => "l1",
                };
                let mut frames = vec![
                    json!({
                        "jsonrpc": "2.0",
                        "method": "kv/residency",
                        "params": {
                            "ctx_id": cid,
                            "replica_id": "mock-0",
                            "prev_tier": "l1",
                            "tier": tier,
                            "token_count": 512,
                            "ts_ms": 1700000000100u64
                        }
                    })
                    .to_string(),
                ];
                if id.is_some() {
                    frames.push(ok(json!({"ok": true, "ctx_id": cid, "current_tier": tier})));
                }
                frames
            }
            "ctx.drop" => {
                let cid = params["ctx_id"].as_str().unwrap_or("").to_string();
                self.contexts.remove(&cid);
                vec![ok(json!({
                    "deleted": true,
                    "dropped_ids": [cid],
                    "freed_tokens_est": 512
                }))]
            }
            "group.create" => {
                let gid = self.alloc("grp");
                self.groups_sealed.insert(gid.clone(), false);
                vec![ok(json!({
                    "group_id": gid,
                    "policy": params["policy"],
                    "expected_members": params.get("expected_members").cloned().unwrap_or(Value::Null),
                    "sealed": false,
                    "state": "open",
                    "shared_ctx_id": params.get("shared_ctx_id").cloned().unwrap_or(Value::Null),
                    "straggler_boost": true,
                    "deduplicated": false
                }))]
            }
            "group.seal" => {
                let gid = params["group_id"].as_str().unwrap_or("").to_string();
                self.groups_sealed.insert(gid.clone(), true);
                vec![
                    ok(
                        json!({"group_id": gid, "sealed": true, "total_members": 1, "state": "satisfied"}),
                    ),
                    json!({
                        "jsonrpc": "2.0",
                        "method": "group/event",
                        "params": {
                            "type": "group.satisfied",
                            "group_id": gid,
                            "policy": "all",
                            "winner_task_ids": ["tsk_1"],
                            "cancelled_task_ids": [],
                            "ts_ms": 1700000000200u64
                        }
                    })
                    .to_string(),
                ]
            }
            "group.status" => vec![ok(json!({
                "group_id": params["group_id"],
                "policy": "all",
                "state": "satisfied",
                "sealed": true,
                "satisfied": true,
                "total": 1,
                "active": 0,
                "completed": 1,
                "failed": 0,
                "cancelled": 0,
                "winner_task_ids": ["tsk_1"]
            }))],
            "group.cancel" => vec![ok(json!({
                "group_id": params["group_id"],
                "state": "cancelled",
                "cancelled_task_ids": []
            }))],
            "task.submit" => {
                if let Some(gid) = params.get("group_id").and_then(Value::as_str)
                    && self.groups_sealed.get(gid).copied().unwrap_or(false)
                {
                    return vec![err(-32014, "group is closed", None)];
                }
                if params
                    .pointer("/schedule/ttft_deadline_ms")
                    .and_then(Value::as_u64)
                    == Some(1)
                {
                    return vec![err(-32020, "deadline_unachievable", None)];
                }
                let tid = self.alloc("tsk");
                let out_ctx = self.alloc("ctx");
                let prompt = params["delta"].to_string();
                vec![
                    ok(json!({
                        "task_id": tid,
                        "replica_id": "mock-0",
                        "state": "queued",
                        "deduplicated": false,
                        "effective_schedule": {
                            "class": "agent",
                            "priority": 140,
                            "preemptible": false,
                            "clamped": false
                        }
                    })),
                    json!({"jsonrpc":"2.0","method":"task/event","params":{"type":"task.queued","task_id":tid,"seq":1,"ts_ms":1}}).to_string(),
                    json!({"jsonrpc":"2.0","method":"task/event","params":{"type":"task.delta","task_id":tid,"kind":"reasoning","delta":"thinking","seq":2,"ts_ms":2}}).to_string(),
                    json!({"jsonrpc":"2.0","method":"task/event","params":{"type":"task.delta","task_id":tid,"kind":"text","delta":"OASP_OK","seq":3,"ts_ms":3}}).to_string(),
                    json!({"jsonrpc":"2.0","method":"task/event","params":{
                        "type":"task.completed","task_id":tid,"seq":4,"ts_ms":4,
                        "status":"completed","output_ctx_id":out_ctx,
                        "output":[{"type":"message","role":"assistant","content":[{"type":"output_text","text":format!("OASP_OK:{prompt}")}]}],
                        "usage":{"input_tokens":50,"output_tokens":10,"total_tokens":60,"input_tokens_details":{"cached_tokens":40,"cache_write_tokens":0},"output_tokens_details":{"reasoning_tokens":3},"kv_tier":"l1"},
                        "timing":{"ttft_ms":15,"total_ms":45,"decode_ms":30,"tok_per_s":200.0}
                    }}).to_string(),
                ]
            }
            "task.attach" => {
                let after_seq = params["after_seq"].as_u64().unwrap_or(0);
                if after_seq == 0 {
                    return vec![err(
                        -32013,
                        "replay cursor expired",
                        Some(json!({"earliest_seq": 3, "latest_seq": 4})),
                    )];
                }
                let tid = params["task_id"].as_str().unwrap_or("tsk_1");
                vec![
                    ok(json!({"task_id": tid, "state": "completed", "earliest_seq": 3, "latest_seq": 4, "replayed": 1})),
                    json!({"jsonrpc":"2.0","method":"task/event","params":{"type":"task.completed","task_id":tid,"seq":4,"ts_ms":4,"status":"completed","output":[]}}).to_string(),
                ]
            }
            "task.reprioritize" => vec![ok(json!({
                "task_id": params["task_id"],
                "priority": 200,
                "class": "interactive",
                "clamped": false,
                "updated": true
            }))],
            "task.cancel" => vec![ok(json!({"task_id": params["task_id"], "cancelled": true}))],
            other => vec![err(-32601, &format!("method not found: {other}"), None)],
        }
    }
}

#[test]
fn endpoint_url_normalization_handles_http_ws_and_unix() {
    let ws1 = OaspEndpoint::parse("http://127.0.0.1:8000", Some("k".into())).unwrap();
    assert_eq!(ws1.http_origin().as_deref(), Some("http://127.0.0.1:8000"));
    match &ws1 {
        OaspEndpoint::WebSocket { url, api_key, .. } => {
            assert_eq!(url, "ws://127.0.0.1:8000/v1/oasp/ws");
            assert_eq!(api_key.as_deref(), Some("k"));
        }
        #[cfg(unix)]
        _ => panic!("expected WebSocket"),
    }

    let ws2 = OaspEndpoint::parse("https://api.example.com/v1", None).unwrap();
    match &ws2 {
        OaspEndpoint::WebSocket { url, .. } => {
            assert_eq!(url, "wss://api.example.com/v1/oasp/ws");
        }
        #[cfg(unix)]
        _ => panic!("expected WebSocket"),
    }

    #[cfg(unix)]
    {
        let uds = OaspEndpoint::parse("unix:///tmp/oasp.sock", None).unwrap();
        assert!(matches!(uds, OaspEndpoint::UnixSocket { .. }));
        assert_eq!(uds.http_origin(), None);
    }
}

#[tokio::test]
async fn websocket_transport_full_phase1_conformance_and_multiplexing() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let state = Arc::new(Mutex::new(MockServerState::default()));
    let srv_state = Arc::clone(&state);

    let server = tokio::spawn(async move {
        let (tcp, _) = listener.accept().await.unwrap();
        let mut ws = tokio_tungstenite::accept_async(tcp).await.unwrap();
        while let Some(Ok(msg)) = ws.next().await {
            if let WsMessage::Text(txt) = msg {
                let responses = srv_state.lock().await.handle_frame(txt.as_str());
                for r in responses {
                    ws.send(WsMessage::Text(r.into())).await.unwrap();
                }
            }
        }
    });

    let ep = OaspEndpoint::parse(&format!("ws://{addr}/v1/oasp/ws"), Some("secret".into()))
        .unwrap()
        .with_principal("tenant:test", Some(255));
    let client = OaspClient::connect(ep, HelloParams::default())
        .await
        .unwrap();
    assert_eq!(client.hello().protocol, OASP_PROTOCOL_VERSION);
    assert_eq!(client.engine_epoch_id(), "ep_mock_1");

    // Telemetry
    let eng = client.engine_state().await.unwrap();
    assert_eq!(eng.replicas[0].max_slots, 8);

    // ctx.fork idempotency + inspect + pin + hint (with kv/residency broadcast) + unpin
    let mut kv_rx = client.subscribe_kv_residency();
    let f1 = client
        .ctx_fork(CtxForkParams {
            idempotency_key: Some("k1".into()),
            model: Some("mock-deepseek-v41".into()),
            warm: Some(WarmMode::Eager),
            pin: Some(PinSpec {
                tier: Some(KvTier::L1),
                ttl_ms: 60_000,
            }),
            ..Default::default()
        })
        .await
        .unwrap();
    assert!(!f1.deduplicated);
    let f2 = client
        .ctx_fork(CtxForkParams {
            idempotency_key: Some("k1".into()),
            ..Default::default()
        })
        .await
        .unwrap();
    assert!(f2.deduplicated);
    assert_eq!(f1.ctx_id, f2.ctx_id);

    let ins = client.ctx_inspect(&f1.ctx_id).await.unwrap();
    assert_eq!(ins.token_count, 512);

    // ACL -32003
    let acl_err = client.ctx_inspect("ctx_forbidden").await.unwrap_err();
    assert!(acl_err.is_permission_denied());
    assert_eq!(acl_err.rpc_code(), Some(OaspErrorCode::PermissionDenied));

    let pin_res = client
        .ctx_pin(CtxPinParams {
            ctx_id: f1.ctx_id.clone(),
            tier: Some(KvTier::L1),
            ttl_ms: Some(120_000),
        })
        .await
        .unwrap();
    assert!(pin_res.ok);

    let hint_res = client
        .ctx_hint(CtxHintParams {
            ctx_id: f1.ctx_id.clone(),
            state: CtxHintState::ToolWait,
            eta_ms: Some(2500),
            target_tier: Some(KvTier::L15),
        })
        .await
        .unwrap();
    assert_eq!(hint_res.current_tier, Some(KvTier::L15));
    let kv_ev = kv_rx.recv().await.unwrap();
    assert_eq!(kv_ev.ctx_id, f1.ctx_id);
    assert_eq!(kv_ev.tier, KvTier::L15);

    // Group + concurrent multiplexed task.submit + seal + late submit -32014 + deadline -32020
    let mut grp_rx = client.subscribe_group_events();
    let grp = client
        .group_create(GroupCreateParams::new(GroupPolicy::All))
        .await
        .unwrap();

    let (mut h1, mut h2) = tokio::try_join!(
        client.task_submit(TaskSubmitParams {
            ctx_id: Some(f1.ctx_id.clone()),
            group_id: Some(grp.group_id.clone()),
            delta: Some(json!("hello-1")),
            generation: Some(oasp_sdk::GenerationParams {
                reasoning_effort: Some(ReasoningEffort::Low),
                ..Default::default()
            }),
            ..Default::default()
        }),
        client.task_submit(TaskSubmitParams {
            ctx_id: Some(f1.ctx_id.clone()),
            group_id: Some(grp.group_id.clone()),
            delta: Some(json!("hello-2")),
            ..Default::default()
        }),
    )
    .unwrap();

    let t1_done = h1.events.wait_terminal().await.unwrap();
    let t2_done = h2.events.wait_terminal().await.unwrap();
    assert!(t1_done.completed_text().starts_with("OASP_OK:"));
    assert!(t2_done.completed_text().starts_with("OASP_OK:"));
    assert_eq!(
        t1_done
            .usage
            .as_ref()
            .unwrap()
            .input_tokens_details
            .cached_tokens,
        40
    );

    // task.attach expired cursor (-32013) + valid replay handoff
    let exp = client
        .task_attach(h1.task_id(), 0)
        .await
        .err()
        .expect("expired");
    assert!(exp.is_replay_cursor_expired());
    assert_eq!(exp.replay_bounds(), Some((3, 4)));

    let mut attached = client.task_attach(h1.task_id(), 3).await.unwrap();
    assert_eq!(attached.attach.replayed, 1);
    let replayed_done = attached.events.wait_terminal().await.unwrap();
    assert_eq!(replayed_done.seq, 4);

    // task.reprioritize & task.cancel
    let reprio = client
        .task_reprioritize(TaskReprioritizeParams {
            task_id: h1.task_id().to_string(),
            class: Some(WorkloadClass::Interactive),
            priority: Some(200),
        })
        .await
        .unwrap();
    assert!(reprio.updated);
    assert!(
        client
            .task_cancel(h1.task_id(), Some("done"))
            .await
            .unwrap()
            .cancelled
    );

    // Seal group + verify broadcast + late submit -32014
    let sealed = client.group_seal(&grp.group_id).await.unwrap();
    assert!(sealed.sealed);
    let gev = grp_rx.recv().await.unwrap();
    assert_eq!(gev.event_type, "group.satisfied");
    assert!(client.group_status(&grp.group_id).await.unwrap().satisfied);

    let late = client
        .task_submit(TaskSubmitParams {
            group_id: Some(grp.group_id.clone()),
            delta: Some(json!("too-late")),
            ..Default::default()
        })
        .await
        .err()
        .expect("late submit must fail");
    assert!(late.is_group_closed());

    // Deadline fast-fail -32020
    let dl = client
        .task_submit(TaskSubmitParams {
            delta: Some(json!("urgent")),
            schedule: Some(Schedule {
                ttft_deadline_ms: Some(1),
                ..Default::default()
            }),
            ..Default::default()
        })
        .await
        .err()
        .expect("deadline must fail");
    assert!(dl.is_deadline_missed());

    assert!(client.ctx_unpin(&f1.ctx_id).await.unwrap().ok);
    let dropped = client.ctx_drop(&f1.ctx_id, true).await.unwrap();
    assert!(dropped.deleted);
    assert_eq!(dropped.dropped_ids, vec![f1.ctx_id]);

    client.close();
    server.abort();
}

#[cfg(unix)]
#[tokio::test]
async fn unix_domain_socket_ndjson_round_trip() {
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

    let tmp = tempfile::tempdir().unwrap();
    let sock = tmp.path().join("oasp.sock");
    let listener = tokio::net::UnixListener::bind(&sock).unwrap();
    let state = Arc::new(Mutex::new(MockServerState::default()));
    let srv_state = Arc::clone(&state);

    let server = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let (r, mut w) = stream.into_split();
        let mut lines = BufReader::new(r).lines();
        while let Ok(Some(line)) = lines.next_line().await {
            let responses = srv_state.lock().await.handle_frame(line.trim());
            for mut resp in responses {
                resp.push('\n');
                w.write_all(resp.as_bytes()).await.unwrap();
            }
        }
    });

    let ep = OaspEndpoint::parse(&format!("unix://{}", sock.display()), None).unwrap();
    let client = OaspClient::connect(ep, HelloParams::default())
        .await
        .unwrap();
    assert_eq!(client.hello().protocol, OASP_PROTOCOL_VERSION);

    let mut handle = client
        .task_submit(TaskSubmitParams {
            model: Some("mock-deepseek-v41".into()),
            delta: Some(json!("uds-ping")),
            ..Default::default()
        })
        .await
        .unwrap();
    let done = handle.events.wait_terminal().await.unwrap();
    assert!(done.completed_text().contains("OASP_OK"));

    client.close();
    server.abort();
}

#[test]
fn task_failed_context_length_exceeded_numeric_and_symbolic_codes() {
    use oasp_sdk::{KvOccupancy, OaspError, OaspKvStatsResponse, RpcError, TaskEvent};

    // Canonical OASP-SPEC-1.0-DRAFT §13 numeric `-32022` (`context_window_exceeded`)
    let ev_num: TaskEvent = serde_json::from_value(json!({
        "type": "task.failed",
        "task_id": "tsk_1",
        "seq": 2,
        "status": 400,
        "code": -32022,
        "error_code": "context_window_exceeded",
        "reason": "context_window_exceeded",
        "message": "This model's maximum context length is 79744 tokens. However, you requested 84896 tokens."
    }))
    .expect("canonical task.failed must deserialize");
    assert!(ev_num.is_terminal());
    assert_eq!(ev_num.code, Some(-32022));
    assert_eq!(
        ev_num.error_kind(),
        Some(OaspErrorCode::ContextLengthExceeded)
    );
    assert_eq!(
        ev_num.error_code.as_deref(),
        Some("context_window_exceeded")
    );
    assert!(ev_num.is_context_length_exceeded());

    // Legacy `-32015` alias remains accepted for backwards compatibility
    assert_eq!(
        OaspErrorCode::from_code(-32015),
        OaspErrorCode::ContextLengthExceeded
    );
    assert_eq!(
        OaspErrorCode::from_code(-32022),
        OaspErrorCode::ContextLengthExceeded
    );
    assert_eq!(OaspErrorCode::ContextLengthExceeded.as_i32(), -32022);

    // Legacy string `code` (e.g. from older gateways) must NEVER fail deserialization or drop task.failed!
    let ev_str: TaskEvent = serde_json::from_value(json!({
        "type": "task.failed",
        "task_id": "tsk_2",
        "seq": 2,
        "code": "context_length_exceeded",
        "message": "Prompt exceeds limit"
    }))
    .expect("legacy string code must deserialize cleanly");
    assert_eq!(ev_str.code, Some(-32022));
    assert!(ev_str.is_context_length_exceeded());

    // Unknown symbolic string `code` still deserializes cleanly without dropping the event
    let ev_other: TaskEvent = serde_json::from_value(json!({
        "type": "task.failed",
        "task_id": "tsk_3",
        "seq": 2,
        "code": "model_not_found",
        "message": "Unknown model"
    }))
    .expect("unknown string code must deserialize cleanly");
    assert_eq!(ev_other.code, None);
    assert!(!ev_other.is_context_length_exceeded());

    // OaspError helper
    let rpc_err = OaspError::Rpc(RpcError {
        code: OaspErrorCode::ContextLengthExceeded.as_i32(),
        message: "context limit".into(),
        data: None,
    });
    assert!(rpc_err.is_context_length_exceeded());
    let legacy_rpc_err = OaspError::Rpc(RpcError {
        code: -32015,
        message: "context limit".into(),
        data: None,
    });
    assert!(legacy_rpc_err.is_context_length_exceeded());

    // Native KV residency & pin stats parsing
    let occ: KvOccupancy = serde_json::from_value(json!({
        "l1_entries": 4,
        "l1_tokens": 60000,
        "l1_pct": 0.45,
        "l1_pinned_contexts": 2,
        "l1_pinned_blocks": 476,
        "l1_free_blocks": 147,
        "l1_total_blocks": 623
    }))
    .unwrap();
    assert_eq!(occ.l1_pinned_contexts, Some(2));
    assert_eq!(occ.l1_pinned_blocks, Some(476));

    let kv: OaspKvStatsResponse = serde_json::from_value(json!({
        "engine": "ominix-ascend-rust",
        "oasp_native": true,
        "dp_size": 2,
        "stored_contexts": 14,
        "replicas": [{
            "dp_idx": 0,
            "usable_blocks": 623,
            "free_swa_blocks": 385,
            "free_c2_blocks": 504,
            "pinned_contexts": 1,
            "pinned_swa_blocks": 238,
            "apc_chunks": 120,
            "active_seqs": 0,
            "waiting_seqs": 0,
            "prefix_cache_queries": 102400,
            "prefix_cache_hits": 100352
        }]
    }))
    .unwrap();
    assert!(kv.oasp_native);
    assert_eq!(kv.replicas[0].pinned_swa_blocks, 238);
}

#[test]
fn protocol_incomplete_status_error_codes_and_direct_engine_state() {
    use oasp_sdk::{
        EngineState, GroupEvent, HttpModelEntry, IncompleteDetails, ModelInfo, OaspError, RpcError,
        TaskEvent,
    };

    // 1. Canonical task.completed with status="incomplete" + incomplete_details
    let ev_inc: TaskEvent = serde_json::from_value(json!({
        "type": "task.completed",
        "task_id": "tsk_inc_1",
        "seq": 16385,
        "status": "incomplete",
        "incomplete_details": { "reason": "max_output_tokens" },
        "output_ctx_id": null,
        "output": []
    }))
    .expect("incomplete task.completed must deserialize");
    assert!(ev_inc.is_terminal());
    assert!(ev_inc.is_incomplete());
    assert!(ev_inc.is_max_output_tokens());
    assert_eq!(ev_inc.incomplete_reason(), Some("max_output_tokens"));
    assert_eq!(
        ev_inc.incomplete_details,
        Some(IncompleteDetails {
            reason: "max_output_tokens".into()
        })
    );
    assert_eq!(ev_inc.output_ctx_id, None);

    // Compatibility: finish_reason="length" alone also marks incomplete/max_output_tokens
    let ev_len: TaskEvent = serde_json::from_value(json!({
        "type": "task.completed",
        "task_id": "tsk_inc_2",
        "seq": 10,
        "status": "completed",
        "finish_reason": "length",
        "output": []
    }))
    .unwrap();
    assert!(ev_len.is_incomplete());
    assert!(ev_len.is_max_output_tokens());

    // Normal completed event is NOT incomplete
    let ev_ok: TaskEvent = serde_json::from_value(json!({
        "type": "task.completed",
        "task_id": "tsk_ok",
        "seq": 4,
        "status": "completed",
        "output_ctx_id": "ctx_42",
        "output": [
            {"type": "reasoning", "summary": [{"text": "step 1"}]},
            {"type": "message", "role": "assistant", "content": [{"type": "output_text", "text": "done"}]}
        ]
    }))
    .unwrap();
    assert!(!ev_ok.is_incomplete());
    assert!(!ev_ok.is_max_output_tokens());
    assert_eq!(ev_ok.incomplete_reason(), None);
    assert_eq!(ev_ok.completed_reasoning(), "step 1");
    assert_eq!(ev_ok.completed_text(), "done");

    // 2. Canonical OASP-SPEC-1.0-DRAFT §13 error codes (-32021, -32031, -32040)
    assert_eq!(
        OaspErrorCode::from_code(-32021),
        OaspErrorCode::OverloadedShed
    );
    assert_eq!(OaspErrorCode::OverloadedShed.as_i32(), -32021);
    assert_eq!(
        OaspErrorCode::from_code(-32031),
        OaspErrorCode::ConstraintInvalid
    );
    assert_eq!(OaspErrorCode::ConstraintInvalid.as_i32(), -32031);
    assert_eq!(
        OaspErrorCode::from_code(-32040),
        OaspErrorCode::PreemptedUnrecoverable
    );
    assert_eq!(OaspErrorCode::PreemptedUnrecoverable.as_i32(), -32040);

    let err_shed = OaspError::Rpc(RpcError {
        code: -32021,
        message: "engine overloaded".into(),
        data: None,
    });
    assert!(err_shed.is_overloaded_shed());
    let err_cons = OaspError::Rpc(RpcError {
        code: -32031,
        message: "invalid grammar".into(),
        data: None,
    });
    assert!(err_cons.is_constraint_invalid());
    let err_preempt = OaspError::Rpc(RpcError {
        code: -32040,
        message: "checkpoint evicted".into(),
        data: None,
    });
    assert!(err_preempt.is_preempted_unrecoverable());

    let ev_shed: TaskEvent = serde_json::from_value(json!({
        "type": "task.failed",
        "task_id": "tsk_shed",
        "seq": 1,
        "code": "overloaded_shed",
        "phase": "queue",
        "message": "memory guard active"
    }))
    .unwrap();
    assert_eq!(ev_shed.error_kind(), Some(OaspErrorCode::OverloadedShed));
    assert!(ev_shed.is_overloaded_shed());
    assert_eq!(ev_shed.phase.as_deref(), Some("queue"));

    // 3. ModelInfo.max_output_tokens & HttpModelEntry.effective_context_window
    let mi: ModelInfo = serde_json::from_value(json!({
        "id": "glm-5.3",
        "modality": "llm",
        "context_window": 1048576,
        "max_output_tokens": 131072
    }))
    .unwrap();
    assert_eq!(mi.context_window, Some(1_048_576));
    assert_eq!(mi.max_output_tokens, Some(131_072));

    let hm: HttpModelEntry = serde_json::from_value(json!({
        "id": "glm-5.3",
        "context_window": 1048576,
        "max_output_tokens": 131072
    }))
    .unwrap();
    assert_eq!(hm.effective_context_window(), Some(1_048_576));

    // 4. Direct single-replica EngineState normalization
    let direct: EngineState = serde_json::from_value(json!({
        "protocol": "oasp/1.0-draft",
        "engine_epoch_id": "ep_glm53_1",
        "ts_ms": 1797650000000u64,
        "model": "glm-5.3",
        "active_slots": 3,
        "max_slots": 4,
        "waiting_count": 1,
        "stored_contexts": 231,
        "context_window": 1048576
    }))
    .unwrap();
    let reps = direct.effective_replicas();
    assert_eq!(reps.len(), 1);
    assert_eq!(reps[0].active_slots, 3);
    assert_eq!(reps[0].max_slots, 4);
    assert_eq!(reps[0].waiting_count, 1);
    assert_eq!(reps[0].stored_contexts, Some(231));
    assert_eq!(reps[0].models, vec!["glm-5.3"]);

    // 5. GroupEvent quorum_unreachable fields
    let ge: GroupEvent = serde_json::from_value(json!({
        "type": "group.failed",
        "group_id": "grp_1",
        "reason": "quorum_unreachable",
        "completed": 1,
        "required": 2
    }))
    .unwrap();
    assert_eq!(ge.completed, Some(1));
    assert_eq!(ge.required, Some(2));
}

#[tokio::test]
async fn websocket_ping_pong_heartbeat_close_and_early_event_burst() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (pong_tx, pong_rx) = tokio::sync::oneshot::channel::<Vec<u8>>();

    let server = tokio::spawn(async move {
        let (tcp, _) = listener.accept().await.unwrap();
        let mut ws = tokio_tungstenite::accept_async(tcp).await.unwrap();
        let mut state = MockServerState::default();
        let mut pong_tx = Some(pong_tx);

        while let Some(Ok(msg)) = ws.next().await {
            match msg {
                WsMessage::Pong(p) => {
                    if let Some(tx) = pong_tx.take() {
                        let _ = tx.send(p.to_vec());
                    }
                }
                WsMessage::Text(txt) => {
                    let frame: Value = serde_json::from_str(txt.as_str()).unwrap();
                    let method = frame["method"].as_str().unwrap_or("");
                    let id = frame.get("id").cloned().unwrap_or(Value::Null);
                    if method == "task.submit" {
                        // Emit server Ping while client is awaiting response, then push >300 early
                        // events BEFORE the task.submit RPC ack to verify terminal preservation.
                        ws.send(WsMessage::Ping(b"hb-1".to_vec().into()))
                            .await
                            .unwrap();
                        let tid = "tsk_burst_1";
                        for seq in 1..=300u64 {
                            ws.send(WsMessage::Text(
                                json!({
                                    "jsonrpc": "2.0",
                                    "method": "task/event",
                                    "params": {
                                        "type": "task.delta",
                                        "task_id": tid,
                                        "kind": "text",
                                        "delta": "x",
                                        "seq": seq
                                    }
                                })
                                .to_string()
                                .into(),
                            ))
                            .await
                            .unwrap();
                        }
                        ws.send(WsMessage::Text(
                            json!({
                                "jsonrpc": "2.0",
                                "method": "task/event",
                                "params": {
                                    "type": "task.completed",
                                    "task_id": tid,
                                    "seq": 301,
                                    "status": "incomplete",
                                    "incomplete_details": {"reason": "max_output_tokens"},
                                    "output_ctx_id": null,
                                    "output": []
                                }
                            })
                            .to_string()
                            .into(),
                        ))
                        .await
                        .unwrap();
                        // Now send the RPC ack AFTER all 301 events.
                        ws.send(WsMessage::Text(
                            json!({
                                "jsonrpc": "2.0",
                                "id": id,
                                "result": {
                                    "task_id": tid,
                                    "state": "queued",
                                    "deduplicated": false,
                                    "effective_schedule": {
                                        "class": "agent",
                                        "priority": 140,
                                        "preemptible": false,
                                        "clamped": false
                                    }
                                }
                            })
                            .to_string()
                            .into(),
                        ))
                        .await
                        .unwrap();
                    } else if method == "ctx.unpin" {
                        // Send WS Close frame without closing TCP first to verify immediate close.
                        ws.send(WsMessage::Close(None)).await.unwrap();
                        tokio::time::sleep(std::time::Duration::from_secs(5)).await;
                        break;
                    } else {
                        for r in state.handle_frame(txt.as_str()) {
                            ws.send(WsMessage::Text(r.into())).await.unwrap();
                        }
                    }
                }
                _ => {}
            }
        }
    });

    let ep = OaspEndpoint::parse(&format!("ws://{addr}/v1/oasp/ws"), None).unwrap();
    let client = OaspClient::connect(ep, HelloParams::default())
        .await
        .unwrap();

    let mut handle = client
        .task_submit(TaskSubmitParams {
            delta: Some(json!("burst")),
            ..Default::default()
        })
        .await
        .unwrap();

    // Server Ping must have been answered promptly with Pong while waiting!
    let pong = tokio::time::timeout(std::time::Duration::from_secs(2), pong_rx)
        .await
        .expect("server Ping must receive timely Pong")
        .unwrap();
    assert_eq!(pong, b"hb-1");

    // All 301 early events (including terminal incomplete) must survive intact.
    let done = handle.events.wait_terminal().await.unwrap();
    assert_eq!(done.seq, 301);
    assert!(done.is_incomplete());
    assert!(done.is_max_output_tokens());

    // WS Close frame must terminate the client immediately (not wait 5s for TCP FIN).
    let close_res = tokio::time::timeout(
        std::time::Duration::from_secs(2),
        client.ctx_unpin("ctx_trigger_close"),
    )
    .await
    .expect("WS Close must fail pending RPC promptly");
    assert!(close_res.is_err());
    assert!(client.is_closed());

    server.abort();
}

#[tokio::test]
async fn task_attach_pre_registers_early_events_and_abandoned_submit_cancels_orphan() {
    use tokio::net::TcpListener;

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (cancel_tx, cancel_rx) = tokio::sync::oneshot::channel::<String>();
    let (release_submit_tx, release_submit_rx) = tokio::sync::oneshot::channel::<()>();

    let server = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let mut ws = tokio_tungstenite::accept_async(stream).await.unwrap();
        let mut state = MockServerState::default();
        let mut cancel_tx = Some(cancel_tx);
        let mut release_submit_rx = Some(release_submit_rx);

        while let Some(Ok(msg)) = ws.next().await {
            let WsMessage::Text(txt) = msg else { continue };
            let frame: Value = serde_json::from_str(txt.as_str()).unwrap();
            let id = frame.get("id").cloned();
            let method = frame["method"].as_str().unwrap_or("");
            match method {
                "task.attach" => {
                    let tid = frame["params"]["task_id"].as_str().unwrap().to_string();
                    // Emit early replayed events BEFORE the RPC reply!
                    ws.send(WsMessage::Text(
                        json!({
                            "jsonrpc": "2.0",
                            "method": "task/event",
                            "params": {
                                "type": "task.delta",
                                "task_id": tid,
                                "seq": 2,
                                "kind": "text",
                                "delta": "replayed-before-reply"
                            }
                        })
                        .to_string()
                        .into(),
                    ))
                    .await
                    .unwrap();
                    ws.send(WsMessage::Text(
                        json!({
                            "jsonrpc": "2.0",
                            "method": "task/event",
                            "params": {
                                "type": "task.completed",
                                "task_id": tid,
                                "seq": 3,
                                "status": "completed"
                            }
                        })
                        .to_string()
                        .into(),
                    ))
                    .await
                    .unwrap();
                    ws.send(WsMessage::Text(
                        json!({
                            "jsonrpc": "2.0",
                            "id": id,
                            "result": { "task_id": tid, "state": "completed", "replayed": 2 }
                        })
                        .to_string()
                        .into(),
                    ))
                    .await
                    .unwrap();
                }
                "task.submit" => {
                    if let Some(rx) = release_submit_rx.take() {
                        let _ = rx.await;
                    }
                    ws.send(WsMessage::Text(
                        json!({
                            "jsonrpc": "2.0",
                            "id": id,
                            "result": { "task_id": "tsk_orphan_1" }
                        })
                        .to_string()
                        .into(),
                    ))
                    .await
                    .unwrap();
                }
                "task.cancel" => {
                    let tid = frame["params"]["task_id"]
                        .as_str()
                        .unwrap_or("")
                        .to_string();
                    if let Some(tx) = cancel_tx.take() {
                        let _ = tx.send(tid);
                    }
                }
                _ => {
                    for r in state.handle_frame(txt.as_str()) {
                        ws.send(WsMessage::Text(r.into())).await.unwrap();
                    }
                }
            }
        }
    });

    let ep = OaspEndpoint::parse(&format!("ws://{addr}/v1/oasp/ws"), None).unwrap();
    let client = OaspClient::connect(ep, HelloParams::default())
        .await
        .unwrap();

    // 1. Pre-registered task.attach receives replayed events sent before the RPC reply.
    let mut attached = client.task_attach("tsk_early_1", 1).await.unwrap();
    let ev1 = attached.events.next_event().await.unwrap();
    assert_eq!(ev1.delta.as_deref(), Some("replayed-before-reply"));
    let ev2 = attached.events.next_event().await.unwrap();
    assert_eq!(ev2.event_type, "task.completed");

    // 2. Dropping a pending task_submit triggers automatic task.cancel once the reply names it.
    let submit_fut = client.task_submit(TaskSubmitParams {
        delta: Some(json!("slow")),
        generation: Some(oasp_sdk::GenerationParams {
            temperature: Some(0.7),
            top_k: Some(40),
            ..Default::default()
        }),
        ..Default::default()
    });
    let timed_out = tokio::time::timeout(std::time::Duration::from_millis(40), submit_fut).await;
    assert!(timed_out.is_err());
    let _ = release_submit_tx.send(());

    let cancelled_tid = tokio::time::timeout(std::time::Duration::from_secs(2), cancel_rx)
        .await
        .expect("abandoned task.submit must trigger task.cancel")
        .unwrap();
    assert_eq!(cancelled_tid, "tsk_orphan_1");

    // 3. GenerationParams f64 temperature & top_k + RpcError retry_after_ms.
    let gp_json = serde_json::to_value(oasp_sdk::GenerationParams {
        temperature: Some(0.7),
        top_k: Some(40),
        ..Default::default()
    })
    .unwrap();
    assert_eq!(gp_json["temperature"].to_string(), "0.7");
    assert_eq!(gp_json["top_k"], 40);
    let rpc_err = oasp_sdk::RpcError {
        code: -32021,
        message: "overloaded".into(),
        data: Some(json!({ "retry_after_ms": 1500 })),
    };
    assert_eq!(rpc_err.retry_after_ms(), Some(1500));

    server.abort();
}

#[tokio::test]
async fn semantic_boundaries_and_anchor_rpcs_roundtrip() {
    use oasp_sdk::{
        CachePolicy, CtxAnchorDropParams, CtxAnchorPrefetchParams, PROFILE_SEMANTIC_V1,
        SemanticAnchor, SemanticAutoAnchor, SemanticAutoConfig, SemanticBoundary,
        SemanticBoundaryKind, SemanticCheckpoint,
    };

    // 1. Wire backwards-compatibility: legacy untyped semantic_boundaries still parse cleanly.
    let legacy: Vec<SemanticBoundary> = serde_json::from_value(json!([
        {"boundary_id": "b_sys", "prefix_token_estimate": 400},
        {"boundary_id": "b_repo", "prefix_token_estimate": 8192, "kind": "immutable_prefix", "tier": "l2", "keep_state": true, "custom_tag": "octos"}
    ]))
    .unwrap();
    assert_eq!(legacy.len(), 2);
    assert_eq!(legacy[0].boundary_id, "b_sys");
    assert_eq!(legacy[0].prefix_token_estimate, Some(400));
    assert_eq!(legacy[1].kind, Some(SemanticBoundaryKind::ImmutablePrefix));
    assert_eq!(legacy[1].tier, Some(KvTier::L2));
    assert_eq!(legacy[1].keep_state, Some(true));
    assert_eq!(legacy[1].extra.get("custom_tag"), Some(&json!("octos")));

    // 2. Builder ergonomics + ephemeral tier="none" + SemanticAutoConfig.
    let policy = CachePolicy {
        read: Some(true),
        write: Some(true),
        pin_ttl_ms: Some(120_000),
        semantic_boundaries: Some(vec![
            SemanticBoundary::immutable_prefix("repo_v1", 4096).with_message_index(0),
            SemanticBoundary::branch_point("plan_a", 4608).with_token_offset(4608),
            SemanticBoundary::ephemeral("scratch_err", 5120),
        ]),
        semantic_auto: Some(SemanticAutoConfig::default_agentic()),
        ..Default::default()
    };
    let v = serde_json::to_value(&policy).unwrap();
    assert_eq!(v["semantic_boundaries"][0]["kind"], "immutable_prefix");
    assert_eq!(v["semantic_boundaries"][0]["tier"], "l2");
    assert_eq!(v["semantic_boundaries"][1]["tier"], "l1.5");
    assert_eq!(v["semantic_boundaries"][2]["tier"], "none");
    assert_eq!(
        v["semantic_auto"]["auto_anchors"][0],
        serde_json::to_value(SemanticAutoAnchor::ThinkingStart).unwrap()
    );
    let back: CachePolicy = serde_json::from_value(v).unwrap();
    assert_eq!(back, policy);

    // 3. Full WS round-trip of ctx.fork(semantic_boundaries) + ctx.anchors + ctx.anchor.prefetch + ctx.anchor.drop.
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        let (tcp, _) = listener.accept().await.unwrap();
        let mut ws = tokio_tungstenite::accept_async(tcp).await.unwrap();
        let mut mock = MockServerState::default();
        while let Some(Ok(msg)) = ws.next().await {
            let WsMessage::Text(txt) = msg else { continue };
            let frame: Value = serde_json::from_str(txt.as_str()).unwrap();
            let id = frame.get("id").cloned().unwrap_or(Value::Null);
            let method = frame["method"].as_str().unwrap_or("");
            match method {
                "ctx.fork" => {
                    let bounds = frame["params"]["semantic_boundaries"]
                        .as_array()
                        .cloned()
                        .unwrap_or_default();
                    let anchors: Vec<Value> = bounds
                        .iter()
                        .map(|b| {
                            json!({
                                "boundary_id": b["boundary_id"],
                                "ctx_id": "ctx_sem_1",
                                "token_pos": b.get("token_offset").or_else(|| b.get("prefix_token_estimate")).unwrap_or(&json!(0)),
                                "aligned_tokens": 4096,
                                "kind": b.get("kind").cloned().unwrap_or(json!("immutable_prefix")),
                                "tier": b.get("tier").cloned().unwrap_or(json!("l2")),
                                "has_state": b.get("keep_state").and_then(Value::as_bool).unwrap_or(true),
                                "auto_detected": false
                            })
                        })
                        .collect();
                    let reply = json!({
                        "jsonrpc": "2.0",
                        "id": id,
                        "result": {
                            "ctx_id": "ctx_sem_1",
                            "model": "mock-generic",
                            "token_count": 4608,
                            "cached_tokens": 4096,
                            "tier": "l1",
                            "replica_id": "mock-0",
                            "deduplicated": false,
                            "anchors": anchors,
                            "semantic_checkpoint": {
                                "restored_boundary_id": "repo_v1",
                                "restored_prefix_tokens": 4096,
                                "re_prefill_tokens": 512,
                                "anchors": anchors
                            }
                        }
                    });
                    ws.send(WsMessage::Text(reply.to_string().into()))
                        .await
                        .unwrap();
                }
                "ctx.anchors" => {
                    let reply = json!({
                        "jsonrpc": "2.0",
                        "id": id,
                        "result": {
                            "anchors": [{
                                "boundary_id": "repo_v1",
                                "ctx_id": "ctx_sem_1",
                                "token_pos": 4096,
                                "aligned_tokens": 4096,
                                "kind": "immutable_prefix",
                                "tier": "l2",
                                "has_state": true,
                                "auto_detected": false
                            }]
                        }
                    });
                    ws.send(WsMessage::Text(reply.to_string().into()))
                        .await
                        .unwrap();
                }
                "ctx.anchor.prefetch" => {
                    let reply = json!({
                        "jsonrpc": "2.0",
                        "id": id,
                        "result": {
                            "ok": true,
                            "boundary_id": frame["params"]["boundary_id"],
                            "ctx_id": "ctx_sem_1",
                            "hydrated_chunks": 16,
                            "hydrated_tokens": 4096,
                            "tier": "l1",
                            "elapsed_ms": 12
                        }
                    });
                    ws.send(WsMessage::Text(reply.to_string().into()))
                        .await
                        .unwrap();
                }
                "ctx.anchor.drop" => {
                    let reply = json!({
                        "jsonrpc": "2.0",
                        "id": id,
                        "result": {
                            "ok": true,
                            "deleted": true,
                            "boundary_id": frame["params"]["boundary_id"]
                        }
                    });
                    ws.send(WsMessage::Text(reply.to_string().into()))
                        .await
                        .unwrap();
                }
                _ => {
                    for r in mock.handle_frame(txt.as_str()) {
                        ws.send(WsMessage::Text(r.into())).await.unwrap();
                    }
                }
            }
        }
    });

    let hello = HelloParams::default();
    assert!(hello.profiles.iter().any(|p| p == PROFILE_SEMANTIC_V1));
    let ep = OaspEndpoint::parse(&format!("ws://{addr}/v1/oasp/ws"), None).unwrap();
    let client = OaspClient::connect(ep, hello).await.unwrap();

    let forked = client
        .ctx_fork(CtxForkParams {
            model: Some("mock-generic".into()),
            semantic_boundaries: Some(vec![
                SemanticBoundary::immutable_prefix("repo_v1", 4096),
                SemanticBoundary::branch_point("plan_a", 4608),
            ]),
            semantic_auto: Some(SemanticAutoConfig::default_agentic()),
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(forked.anchors.len(), 2);
    let cp: SemanticCheckpoint = forked.semantic_checkpoint.unwrap();
    assert_eq!(cp.restored_boundary_id.as_deref(), Some("repo_v1"));
    assert_eq!(cp.restored_prefix_tokens, 4096);
    assert_eq!(cp.re_prefill_tokens, 512);

    let list = client.ctx_anchors(Some("ctx_sem_1")).await.unwrap();
    assert_eq!(list.anchors.len(), 1);
    let a: &SemanticAnchor = &list.anchors[0];
    assert_eq!(a.boundary_id, "repo_v1");
    assert!(a.has_state);

    let pf = client
        .ctx_anchor_prefetch(CtxAnchorPrefetchParams {
            boundary_id: Some("repo_v1".into()),
            target_tier: Some(KvTier::L1),
            pin_ttl_ms: Some(60_000),
            ..Default::default()
        })
        .await
        .unwrap();
    assert!(pf.ok);
    assert_eq!(pf.hydrated_tokens, 4096);

    let dropped = client
        .ctx_anchor_drop(CtxAnchorDropParams {
            boundary_id: "repo_v1".into(),
            unpin: true,
        })
        .await
        .unwrap();
    assert!(dropped.ok && dropped.deleted);
    server.abort();
}
