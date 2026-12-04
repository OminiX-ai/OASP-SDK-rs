//! Minimal OASP/1.0-draft streaming client example.
//!
//! Usage:
//!   OASP_URL=http://127.0.0.1:8000 OASP_API_KEY=... OASP_MODEL=... \
//!     cargo run --example quickstart

use oasp_sdk::{
    CachePolicy, GenerationParams, HelloParams, OaspClient, OaspEndpoint, TaskSubmitParams,
    TelemetryConfig,
};
use serde_json::json;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let url = std::env::var("OASP_URL").unwrap_or_else(|_| "http://127.0.0.1:8000".into());
    let api_key = std::env::var("OASP_API_KEY").ok();
    let endpoint = OaspEndpoint::parse(&url, api_key)?;

    let hello = HelloParams {
        telemetry: Some(TelemetryConfig {
            engine_state_interval_ms: Some(0),
            kv_residency_push: None,
        }),
        ..HelloParams::default()
    };

    let client = OaspClient::connect(endpoint, hello).await?;
    println!(
        "Connected: epoch={} principal={} profiles={:?}",
        client.engine_epoch_id(),
        client.hello().principal_id,
        client.hello().accepted_profiles
    );

    let model = std::env::var("OASP_MODEL")
        .ok()
        .or_else(|| client.hello().models.first().map(|m| m.id.clone()))
        .unwrap_or_else(|| "default".into());

    let mut task = client
        .task_submit(TaskSubmitParams {
            model: Some(model),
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
        match ev.event_type.as_str() {
            "task.delta" if ev.kind.as_deref() == Some("text") => {
                if let Some(d) = ev.delta {
                    print!("{d}");
                }
            }
            "task.completed" => {
                println!(
                    "\nDone: output_ctx_id={:?} timing={:?}",
                    ev.output_ctx_id, ev.timing
                );
                break;
            }
            "task.failed" | "task.cancelled" | "task.deadline_missed" => {
                eprintln!("\nEnded with {}: {:?}", ev.event_type, ev.message);
                break;
            }
            _ => {}
        }
    }

    Ok(())
}
