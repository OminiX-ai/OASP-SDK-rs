# oasp-sdk-rs

Standalone async Rust client SDK for the **Open Agentic Session Protocol (`OASP/1.0-draft`)**, compatible with [`OminiX-ai/OminiX-API`](https://github.com/OminiX-ai/OminiX-API).

## Features

- **Dual Transports**
  - **WebSocket (`ws://` / `wss://`):** LAN/cluster JSON-RPC 2.0 over `/v1/oasp/ws` with `Authorization: Bearer <key>` and optional `x-ominix-principal` / `x-ominix-max-priority` headers. HTTP(S) base URLs (e.g. `http://127.0.0.1:8000` or `http://127.0.0.1:8000/v1`) automatically normalize to `/v1/oasp/ws`.
  - **Unix Domain Socket (`unix://~/.ominix/oasp.sock`):** Same-host NDJSON JSON-RPC 2.0 with zero HTTP overhead.
- **HTTP Discovery & Telemetry (`OaspHttpClient`):** Typed clients for `GET /health`, `GET /v1/models`, `GET /v1/oasp/state`, and `GET /v1/oasp/kv/stats` (native HBM KV pin & per-DP APC residency).
- **Full `oasp/1.0-draft` Method Coverage:**
  - **Session & Telemetry:** `oasp/hello`, `engine/state.get`, periodic `engine/state` push stream, `kv/residency` push stream
  - **Context Tree:** `ctx.fork`, `ctx.inspect`, `ctx.pin`, `ctx.unpin`, `ctx.hint` (both RPC and zero-RTT fire-and-forget notification), `ctx.drop` (single or `cascade: true`)
  - **Tasks & Scheduling:** `task.submit`, `task.reprioritize`, `task.cancel`, `task.attach`, atomic subscribe-on-ack `task/event` streams (`task.queued`, `task.prefilling`, `task.delta`, `task.preempted`, `task.completed`, `task.failed`, `task.cancelled`, `task.deadline_missed`)
  - **Groups:** `group.create` (`all` / `quorum(k)` / `race`), `group.seal`, `group.status`, `group.cancel`, `group/event` push stream
- **Multiplexed Full-Duplex Client:** Concurrent tasks, parallel group fan-outs, and control RPCs share one persistent `TCP_NODELAY` connection with active Ping/Pong heartbeats, prompt Close handling, and zero lost-event race.
- **Typed Error Codes & Truncation Semantics:** Full OASP-SPEC-1.0-DRAFT §13 error codes (`-32700..-32603`, `-32000`, `-32003`, `-32010..-32014`, `-32020`, `-32021` `overloaded_shed`, `-32022` `context_window_exceeded` + `-32015` compat alias, `-32030`, `-32031` `constraint_invalid`, `-32040` `preempted_unrecoverable`), typed `TaskEvent::is_incomplete()` / `is_max_output_tokens()` (`incomplete_details`), `ModelInfo.max_output_tokens`, and lenient numeric/symbolic `task.failed` code decoding.
- **Zero `unsafe` code** (`unsafe_code = "deny"`).

## Installation

```toml
[dependencies]
oasp-sdk = { git = "https://github.com/OminiX-ai/oasp-sdk-rs.git", tag = "v0.1.1" }
```

## Quick Start

```rust
use oasp_sdk::{
    CachePolicy, GenerationParams, HelloParams, OaspClient, OaspEndpoint, TaskSubmitParams,
};
use serde_json::json;

#[tokio::main]
async fn main() -> oasp_sdk::Result<()> {
    let endpoint = OaspEndpoint::parse("http://127.0.0.1:8000", Some("your-api-key".into()))?;
    let client = OaspClient::connect(endpoint, HelloParams::default()).await?;

    let mut task = client
        .task_submit(TaskSubmitParams {
            model: Some("DeepSeek-V4.1-Flash-1017-oQ4e-ngram-mtp".into()),
            delta: Some(json!("Reply with exactly: OASP_OK")),
            generation: Some(GenerationParams {
                max_output_tokens: Some(64),
                ..Default::default()
            }),
            cache: Some(CachePolicy {
                write: Some(true),
                ..Default::default()
            }),
            ..Default::default()
        })
        .await?;

    while let Some(ev) = task.events.next_event().await {
        if ev.event_type == "task.delta" && ev.kind.as_deref() == Some("text") {
            if let Some(d) = ev.delta {
                print!("{d}");
            }
        } else if ev.is_terminal() {
            println!("\noutput_ctx_id = {:?}", ev.output_ctx_id);
            break;
        }
    }
    Ok(())
}
```

### Shared-Prefix Fork + Parallel Group Fan-Out

```rust
use oasp_sdk::{CtxForkParams, GroupCreateParams, GroupPolicy, TaskSubmitParams};
use serde_json::json;

// Fork a warm KV context and fan out two branches under a group barrier.
let root = client.ctx_fork(CtxForkParams {
    model: Some(model.clone()),
    instructions: Some("Shared system prompt...".into()),
    items: Some(vec![json!({"role": "user", "content": "Shared context payload"})]),
    ..Default::default()
}).await?;

let group = client.group_create(GroupCreateParams {
    policy: GroupPolicy::All,
    expected_members: Some(2),
    shared_ctx_id: Some(root.ctx_id.clone()),
    ..Default::default()
}).await?;

let (t1, t2) = tokio::try_join!(
    client.task_submit(TaskSubmitParams {
        model: Some(model.clone()),
        group_id: Some(group.group_id.clone()),
        delta: Some(json!("Branch 1 prompt")),
        ..Default::default()
    }),
    client.task_submit(TaskSubmitParams {
        model: Some(model.clone()),
        group_id: Some(group.group_id.clone()),
        delta: Some(json!("Branch 2 prompt")),
        ..Default::default()
    }),
)?;
```

## Testing

```bash
# Offline WS + UDS Phase-1 conformance tests
cargo test

# Live endpoint verification against an OminiX-API OASP server
OASP_URL=http://127.0.0.1:8000 OASP_API_KEY="$(cat ~/.omlx/api-key)" \
  cargo run --example quickstart

OASP_LIVE_URL=http://127.0.0.1:8000 OASP_LIVE_KEY_FILE=~/.omlx/api-key \
  cargo test --test live_endpoint -- --ignored --nocapture
```

## License

Dual-licensed under [MIT](LICENSE-MIT) or [Apache-2.0](LICENSE-APACHE), at your option.
