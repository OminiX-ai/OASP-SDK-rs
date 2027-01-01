//! Typed wire structures for OASP/1.0-draft (ADR 0003 / `oasp-1.0-draft.schema.json`).

use crate::error::OaspErrorCode;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::HashMap;

pub const OASP_PROTOCOL_VERSION: &str = "oasp/1.0-draft";
pub const PROFILE_CORE_V1: &str = "oasp.core.v1";
pub const PROFILE_SCHED_V1: &str = "oasp.sched.v1";
pub const PROFILE_GROUP_V1: &str = "oasp.group.v1";
pub const PROFILE_MULTIMODAL_V1: &str = "oasp.multimodal.v1";
pub const PROFILE_SEMANTIC_V1: &str = "oasp.semantic.v1";

pub const DEFAULT_PROFILES: &[&str] = &[
    PROFILE_CORE_V1,
    PROFILE_SCHED_V1,
    PROFILE_GROUP_V1,
    PROFILE_MULTIMODAL_V1,
    PROFILE_SEMANTIC_V1,
];

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WorkloadClass {
    Interactive,
    Control,
    #[default]
    Agent,
    Batch,
    Background,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Modality {
    #[default]
    Llm,
    Vlm,
    Asr,
    Tts,
    Embed,
    Image,
    Video,
    Audio,
    Rerank,
    #[serde(other)]
    Other,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum KvTier {
    #[serde(rename = "l1")]
    L1,
    #[serde(rename = "l1.5")]
    L15,
    #[serde(rename = "l2")]
    L2,
    #[serde(rename = "l2_striped_ssd")]
    L2StripedSsd,
    #[serde(rename = "cold")]
    Cold,
    #[serde(rename = "evicted")]
    Evicted,
    #[serde(rename = "none")]
    None,
    #[serde(untagged)]
    Other(String),
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DeadlinePolicy {
    #[default]
    BestEffort,
    DropIfMissed,
    AbortIfMissed,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PreemptionMode {
    None,
    #[default]
    PauseInSlot,
    CheckpointL15,
    #[serde(other)]
    Other,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum StarvationPolicy {
    #[default]
    WrrFloor,
    StrictPriority,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ReasoningEffort {
    None,
    Low,
    Medium,
    High,
    Max,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WarmMode {
    #[default]
    Eager,
    Lazy,
    None,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CtxHintState {
    Active,
    ToolWait,
    Prefetch,
    Cold,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CacheOnComplete {
    #[default]
    Keep,
    Drop,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Acl {
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub share_with: Vec<String>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Schedule {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub class: Option<WorkloadClass>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub priority: Option<u8>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ttft_deadline_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub deadline_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub completion_deadline_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub deadline_policy: Option<DeadlinePolicy>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub preemptible: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub preemption_mode: Option<PreemptionMode>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct EffectiveSchedule {
    #[serde(default)]
    pub class: WorkloadClass,
    #[serde(default)]
    pub priority: u8,
    #[serde(default)]
    pub preemptible: bool,
    #[serde(default)]
    pub clamped: bool,
}

/// Semantic role of an agent-declared or engine-detected prefix boundary.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SemanticBoundaryKind {
    /// Long-lived shared prefix (system prompt, tool schemas, repo/doc base) — ideal for L2/SSD persistence.
    ImmutablePrefix,
    /// Multi-agent fan-out or retry/rollback checkpoint — ideal for L1.5 RAM retention + state snapshot.
    BranchPoint,
    /// Tool-call / tool-result turn boundary (survives client tool JSON reformatting).
    ToolTurn,
    /// Pre-thinking / post-thinking cut point (survives reasoning-block stripping on subsequent turns).
    ReasoningCut,
    /// Standard chat message / turn boundary.
    TurnEnd,
    /// Transient content (scratchpad, raw error trace, about-to-be-compacted turn) — skip L1.5/L2 spillover.
    Ephemeral,
    #[serde(untagged)]
    Other(String),
}

/// Engine-side automatic semantic boundary detector trigger (model-agnostic, FreeToken-style).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SemanticAutoAnchor {
    ThinkingStart,
    ThinkingEnd,
    ToolCall,
    TurnEnd,
    #[serde(untagged)]
    Other(String),
}

/// Generic configuration for engine-side automatic semantic anchor detection.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct SemanticAutoConfig {
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub auto_anchors: Vec<SemanticAutoAnchor>,
    /// Keep state/SWA alive immediately before `<think>` so stripping reasoning blocks stays 0-recompute.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retain_before_thinking: Option<bool>,
    /// Extra tokens retained before prompt end (guards template divergences like `<think>\n`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retain_gap_tokens: Option<u64>,
    /// Optional periodic lossless state checkpoint stride in tokens (e.g. 4096 or 8192).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub checkpoint_stride_tokens: Option<u64>,
}

impl SemanticAutoConfig {
    /// Recommended agentic preset: auto-anchor thinking/tool/turn boundaries and protect thinking cuts.
    pub fn default_agentic() -> Self {
        Self {
            auto_anchors: vec![
                SemanticAutoAnchor::ThinkingStart,
                SemanticAutoAnchor::ThinkingEnd,
                SemanticAutoAnchor::ToolCall,
                SemanticAutoAnchor::TurnEnd,
            ],
            retain_before_thinking: Some(true),
            retain_gap_tokens: Some(256),
            checkpoint_stride_tokens: None,
        }
    }
}

/// Agent-declared semantic boundary attached to `ctx.fork`, `task.submit` (`cache.semantic_boundaries`),
/// or message-level `oasp_boundary` annotations. Model-agnostic across SWA, MLA, DSA, and Mamba/GDN engines.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct SemanticBoundary {
    pub boundary_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub prefix_token_estimate: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub token_offset: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub message_index: Option<usize>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub kind: Option<SemanticBoundaryKind>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tier: Option<KvTier>,
    /// Preserve model-specific recurrent / sliding-window state (e.g. DSV4.1 SWA window, Mistral-5 Mamba2/GDP state)
    /// at this boundary so forks/rollbacks resume with zero recompute.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub keep_state: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pin_ttl_ms: Option<u64>,
    #[serde(flatten, default, skip_serializing_if = "HashMap::is_empty")]
    pub extra: HashMap<String, Value>,
}

impl SemanticBoundary {
    pub fn new(boundary_id: impl Into<String>) -> Self {
        Self {
            boundary_id: boundary_id.into(),
            ..Default::default()
        }
    }

    pub fn immutable_prefix(boundary_id: impl Into<String>, prefix_token_estimate: u64) -> Self {
        Self {
            boundary_id: boundary_id.into(),
            prefix_token_estimate: Some(prefix_token_estimate),
            kind: Some(SemanticBoundaryKind::ImmutablePrefix),
            tier: Some(KvTier::L2),
            keep_state: Some(true),
            ..Default::default()
        }
    }

    pub fn branch_point(boundary_id: impl Into<String>, prefix_token_estimate: u64) -> Self {
        Self {
            boundary_id: boundary_id.into(),
            prefix_token_estimate: Some(prefix_token_estimate),
            kind: Some(SemanticBoundaryKind::BranchPoint),
            tier: Some(KvTier::L15),
            keep_state: Some(true),
            ..Default::default()
        }
    }

    pub fn tool_turn(boundary_id: impl Into<String>, prefix_token_estimate: u64) -> Self {
        Self {
            boundary_id: boundary_id.into(),
            prefix_token_estimate: Some(prefix_token_estimate),
            kind: Some(SemanticBoundaryKind::ToolTurn),
            tier: Some(KvTier::L1),
            keep_state: Some(true),
            ..Default::default()
        }
    }

    pub fn reasoning_cut(boundary_id: impl Into<String>, prefix_token_estimate: u64) -> Self {
        Self {
            boundary_id: boundary_id.into(),
            prefix_token_estimate: Some(prefix_token_estimate),
            kind: Some(SemanticBoundaryKind::ReasoningCut),
            tier: Some(KvTier::L15),
            keep_state: Some(true),
            ..Default::default()
        }
    }

    pub fn ephemeral(boundary_id: impl Into<String>, prefix_token_estimate: u64) -> Self {
        Self {
            boundary_id: boundary_id.into(),
            prefix_token_estimate: Some(prefix_token_estimate),
            kind: Some(SemanticBoundaryKind::Ephemeral),
            tier: Some(KvTier::None),
            keep_state: Some(false),
            ..Default::default()
        }
    }

    pub fn with_tier(mut self, tier: KvTier) -> Self {
        self.tier = Some(tier);
        self
    }

    pub fn with_keep_state(mut self, keep_state: bool) -> Self {
        self.keep_state = Some(keep_state);
        self
    }

    pub fn with_token_offset(mut self, token_offset: u64) -> Self {
        self.token_offset = Some(token_offset);
        self
    }

    pub fn with_message_index(mut self, message_index: usize) -> Self {
        self.message_index = Some(message_index);
        self
    }

    pub fn with_pin_ttl_ms(mut self, pin_ttl_ms: u64) -> Self {
        self.pin_ttl_ms = Some(pin_ttl_ms);
        self
    }
}

/// Engine-materialized semantic anchor returned in `ctx.fork`, `ctx.inspect`, `ctx.anchors`,
/// and `task.completed` (`usage.semantic_checkpoint.anchors`).
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct SemanticAnchor {
    pub boundary_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ctx_id: Option<String>,
    #[serde(default)]
    pub token_pos: u64,
    #[serde(default)]
    pub aligned_tokens: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub kind: Option<SemanticBoundaryKind>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tier: Option<KvTier>,
    #[serde(default)]
    pub has_state: bool,
    #[serde(default)]
    pub auto_detected: bool,
    #[serde(flatten, default, skip_serializing_if = "HashMap::is_empty")]
    pub extra: HashMap<String, Value>,
}

/// Semantic checkpoint restoration and anchor summary (`ADR 0002 Extension A` + `oasp.semantic.v1`).
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct SemanticCheckpoint {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub restored_boundary_id: Option<String>,
    #[serde(default)]
    pub restored_prefix_tokens: u64,
    #[serde(default)]
    pub re_prefill_tokens: u64,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub anchors: Vec<SemanticAnchor>,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct CachePolicy {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub read: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub write: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pin_ttl_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub on_complete: Option<CacheOnComplete>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub semantic_boundaries: Option<Vec<SemanticBoundary>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub semantic_auto: Option<SemanticAutoConfig>,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct GenerationParams {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_output_tokens: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub temperature: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub top_p: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub top_k: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub seed: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stop: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reasoning_effort: Option<ReasoningEffort>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tools: Option<Vec<Value>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tool_choice: Option<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub output_constraint: Option<Value>,
}

// ---- Handshake & Telemetry ----

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClientInfo {
    pub name: String,
    pub version: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ServerInfo {
    pub name: String,
    pub version: String,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct TelemetryConfig {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub engine_state_interval_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub kv_residency_push: Option<bool>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct HelloParams {
    pub protocol: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub client: Option<ClientInfo>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub profiles: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub binary_transports: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub telemetry: Option<TelemetryConfig>,
}

impl Default for HelloParams {
    fn default() -> Self {
        Self {
            protocol: OASP_PROTOCOL_VERSION.to_string(),
            client: Some(ClientInfo {
                name: "oasp-sdk".to_string(),
                version: env!("CARGO_PKG_VERSION").to_string(),
            }),
            profiles: DEFAULT_PROFILES.iter().map(|s| (*s).to_string()).collect(),
            binary_transports: Vec::new(),
            telemetry: Some(TelemetryConfig {
                engine_state_interval_ms: Some(0),
                kv_residency_push: None,
            }),
        }
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ServerLimits {
    #[serde(default)]
    pub replay_capacity_events: u64,
    #[serde(default)]
    pub replay_ttl_ms: u64,
    #[serde(default)]
    pub idempotency_ttl_ms: u64,
    #[serde(default)]
    pub max_class: WorkloadClass,
    #[serde(default)]
    pub max_priority: u8,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ModelInfo {
    pub id: String,
    #[serde(default)]
    pub modality: Modality,
    #[serde(default)]
    pub context_window: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_output_tokens: Option<u64>,
    #[serde(default)]
    pub kv_tiers: Vec<KvTier>,
    #[serde(default)]
    pub preemption_modes: Vec<PreemptionMode>,
    #[serde(default)]
    pub supports_constraints: Vec<String>,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct KvOccupancy {
    #[serde(default)]
    pub l1_entries: u64,
    #[serde(default)]
    pub l1_tokens: u64,
    #[serde(default)]
    pub l1_pct: f64,
    #[serde(default)]
    pub l15_entries: u64,
    #[serde(default)]
    pub l2_entries: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub l1_pinned_contexts: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub l1_pinned_blocks: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub l1_free_blocks: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub l1_total_blocks: Option<u64>,
}

/// Per-DP-replica physical KV cache & OASP pin statistics (`/v1/oasp/kv/stats`).
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct DpKvStats {
    pub dp_idx: usize,
    #[serde(default)]
    pub usable_blocks: usize,
    #[serde(default)]
    pub free_swa_blocks: usize,
    #[serde(default)]
    pub free_c2_blocks: usize,
    #[serde(default)]
    pub pinned_contexts: usize,
    #[serde(default)]
    pub pinned_swa_blocks: usize,
    #[serde(default)]
    pub apc_chunks: usize,
    #[serde(default)]
    pub active_seqs: usize,
    #[serde(default)]
    pub waiting_seqs: usize,
    #[serde(default)]
    pub prefix_cache_queries: u64,
    #[serde(default)]
    pub prefix_cache_hits: u64,
}

/// Engine-level native OASP KV residency & pin telemetry response (`/v1/oasp/kv/stats`).
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct OaspKvStatsResponse {
    #[serde(default)]
    pub engine: String,
    #[serde(default)]
    pub oasp_native: bool,
    #[serde(default)]
    pub dp_size: usize,
    #[serde(default)]
    pub stored_contexts: usize,
    #[serde(default)]
    pub replicas: Vec<DpKvStats>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct EngineCounters {
    #[serde(default)]
    pub preemptions_total: u64,
    #[serde(default)]
    pub deadlines_dropped_total: u64,
    #[serde(default)]
    pub cancellations_total: u64,
    #[serde(default)]
    pub starvation_promotions_total: u64,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ReplicaState {
    pub id: String,
    #[serde(default)]
    pub models: Vec<String>,
    #[serde(default)]
    pub active_slots: u64,
    #[serde(default = "default_max_slots")]
    pub max_slots: u64,
    #[serde(default)]
    pub waiting_count: u64,
    #[serde(default)]
    pub prefill_queue_tokens: u64,
    #[serde(default)]
    pub starvation_policy: Option<StarvationPolicy>,
    #[serde(default)]
    pub preemption_mode: Option<PreemptionMode>,
    #[serde(default)]
    pub estimated_ttft_ms: HashMap<String, u64>,
    #[serde(default)]
    pub kv_occupancy: Option<KvOccupancy>,
    #[serde(default)]
    pub counters: Option<EngineCounters>,
    #[serde(default)]
    pub stored_contexts: Option<u64>,
    #[serde(default)]
    pub stored_responses: Option<u64>,
    #[serde(default)]
    pub overload: bool,
}

fn default_max_slots() -> u64 {
    1
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct EngineState {
    #[serde(default)]
    pub ts_ms: u64,
    #[serde(default)]
    pub engine_epoch_id: Option<String>,
    #[serde(default)]
    pub replicas: Vec<ReplicaState>,
    /// Optional flat single-replica telemetry fields returned directly by standalone
    /// OASP engines (e.g. `glm53-serve`, `dsv41-serve`) when `replicas` is omitted.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub protocol: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub active_slots: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_slots: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub waiting_count: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stored_contexts: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub context_window: Option<u64>,
}

impl EngineState {
    /// Return normalized per-replica state: returns `self.replicas` when populated,
    /// or synthesizes a single `ReplicaState` from top-level flat fields for direct engines.
    pub fn effective_replicas(&self) -> Vec<ReplicaState> {
        if !self.replicas.is_empty() {
            return self.replicas.clone();
        }
        if self.model.is_none()
            && self.active_slots.is_none()
            && self.max_slots.is_none()
            && self.waiting_count.is_none()
            && self.stored_contexts.is_none()
        {
            return Vec::new();
        }
        vec![ReplicaState {
            id: self
                .engine_epoch_id
                .clone()
                .unwrap_or_else(|| "local-0".to_string()),
            models: self.model.clone().into_iter().collect(),
            active_slots: self.active_slots.unwrap_or(0),
            max_slots: self.max_slots.unwrap_or(1),
            waiting_count: self.waiting_count.unwrap_or(0),
            prefill_queue_tokens: 0,
            starvation_policy: None,
            preemption_mode: None,
            estimated_ttft_ms: HashMap::new(),
            kv_occupancy: None,
            counters: None,
            stored_contexts: self.stored_contexts,
            stored_responses: None,
            overload: false,
        }]
    }
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct HelloResult {
    #[serde(default)]
    pub protocol: String,
    #[serde(default)]
    pub engine_epoch_id: String,
    #[serde(default)]
    pub principal_id: String,
    #[serde(default)]
    pub server: Option<ServerInfo>,
    #[serde(default)]
    pub accepted_profiles: Vec<String>,
    #[serde(default)]
    pub limits: ServerLimits,
    #[serde(default)]
    pub models: Vec<ModelInfo>,
    #[serde(default)]
    pub engine_state: Option<EngineState>,
}

// ---- Context Tree (`ctx.*`) ----

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PinSpec {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tier: Option<KvTier>,
    pub ttl_ms: u64,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct CtxForkParams {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub idempotency_key: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent_ctx_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub items: Option<Vec<Value>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub instructions: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tools: Option<Vec<Value>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reasoning_effort: Option<ReasoningEffort>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub warm: Option<WarmMode>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pin: Option<PinSpec>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub semantic_boundaries: Option<Vec<SemanticBoundary>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub semantic_auto: Option<SemanticAutoConfig>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub anchor_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub acl: Option<Acl>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub metadata: Option<Value>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct CtxForkResult {
    pub ctx_id: String,
    #[serde(default)]
    pub parent_ctx_id: Option<String>,
    #[serde(default)]
    pub owner_principal_id: Option<String>,
    #[serde(default)]
    pub model: String,
    #[serde(default)]
    pub token_count: u64,
    #[serde(default)]
    pub cached_tokens: u64,
    #[serde(default)]
    pub tier: Option<KvTier>,
    #[serde(default)]
    pub replica_id: Option<String>,
    #[serde(default)]
    pub pinned_until_ms: Option<u64>,
    #[serde(default)]
    pub deduplicated: bool,
    #[serde(default)]
    pub semantic_checkpoint: Option<SemanticCheckpoint>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub anchors: Vec<SemanticAnchor>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct CtxInspectResult {
    pub ctx_id: String,
    #[serde(default)]
    pub parent_ctx_id: Option<String>,
    #[serde(default)]
    pub owner_principal_id: Option<String>,
    #[serde(default)]
    pub model: String,
    #[serde(default)]
    pub token_count: u64,
    #[serde(default)]
    pub tier: Option<KvTier>,
    #[serde(default)]
    pub replica_id: Option<String>,
    #[serde(default)]
    pub pinned_until_ms: Option<u64>,
    #[serde(default)]
    pub children_count: usize,
    #[serde(default)]
    pub created_at_ms: u64,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub anchors: Vec<SemanticAnchor>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct CtxAnchorPrefetchParams {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub boundary_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ctx_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target_tier: Option<KvTier>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pin_ttl_ms: Option<u64>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct CtxAnchorPrefetchResult {
    #[serde(default)]
    pub ok: bool,
    #[serde(default)]
    pub boundary_id: Option<String>,
    #[serde(default)]
    pub ctx_id: Option<String>,
    #[serde(default)]
    pub hydrated_chunks: usize,
    #[serde(default)]
    pub hydrated_tokens: usize,
    #[serde(default)]
    pub tier: Option<KvTier>,
    #[serde(default)]
    pub elapsed_ms: u64,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct CtxAnchorListResult {
    #[serde(default)]
    pub anchors: Vec<SemanticAnchor>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct CtxAnchorDropParams {
    pub boundary_id: String,
    #[serde(default)]
    pub unpin: bool,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct CtxAnchorDropResult {
    #[serde(default)]
    pub ok: bool,
    #[serde(default)]
    pub deleted: bool,
    #[serde(default)]
    pub boundary_id: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct CtxPinParams {
    pub ctx_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tier: Option<KvTier>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ttl_ms: Option<u64>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct CtxPinResult {
    #[serde(default)]
    pub ok: bool,
    #[serde(default)]
    pub ctx_id: String,
    #[serde(default)]
    pub tier: Option<KvTier>,
    #[serde(default)]
    pub pinned_until_ms: Option<u64>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct CtxUnpinResult {
    #[serde(default)]
    pub ok: bool,
    #[serde(default)]
    pub ctx_id: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct CtxHintParams {
    pub ctx_id: String,
    pub state: CtxHintState,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub eta_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target_tier: Option<KvTier>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct CtxHintResult {
    #[serde(default)]
    pub ok: bool,
    #[serde(default)]
    pub ctx_id: String,
    #[serde(default)]
    pub current_tier: Option<KvTier>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct CtxDropParams {
    pub ctx_id: String,
    #[serde(default)]
    pub cascade: bool,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct CtxDropResult {
    #[serde(default)]
    pub deleted: bool,
    #[serde(default)]
    pub dropped_ids: Vec<String>,
    #[serde(default)]
    pub freed_tokens_est: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct KvResidencyEvent {
    pub ctx_id: String,
    #[serde(default)]
    pub replica_id: Option<String>,
    #[serde(default)]
    pub prev_tier: Option<KvTier>,
    pub tier: KvTier,
    #[serde(default)]
    pub token_count: u64,
    #[serde(default)]
    pub ts_ms: u64,
}

// ---- Tasks & Events (`task.*`) ----

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct TaskSubmitParams {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub idempotency_key: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub modality: Option<Modality>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ctx_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub instructions: Option<String>,
    /// Input delta: either a string or an array of Responses input items (messages / function_call_output).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub delta: Option<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub group_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub schedule: Option<Schedule>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cache: Option<CachePolicy>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub generation: Option<GenerationParams>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub acl: Option<Acl>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct TaskSubmitResult {
    pub task_id: String,
    #[serde(default)]
    pub replica_id: Option<String>,
    #[serde(default)]
    pub state: String,
    #[serde(default)]
    pub deduplicated: bool,
    #[serde(default)]
    pub effective_schedule: EffectiveSchedule,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub estimated_ttft_ms: Option<u64>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct TaskReprioritizeParams {
    pub task_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub class: Option<WorkloadClass>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub priority: Option<u8>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct TaskReprioritizeResult {
    pub task_id: String,
    pub priority: u8,
    pub class: WorkloadClass,
    pub clamped: bool,
    pub updated: bool,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct TaskCancelResult {
    #[serde(default)]
    pub task_id: String,
    #[serde(default)]
    pub cancelled: bool,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct TaskAttachResult {
    #[serde(default)]
    pub task_id: String,
    #[serde(default)]
    pub state: String,
    #[serde(default)]
    pub earliest_seq: u64,
    #[serde(default)]
    pub latest_seq: u64,
    #[serde(default)]
    pub replayed: usize,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct InputTokensDetails {
    #[serde(default)]
    pub cached_tokens: u64,
    #[serde(default)]
    pub cache_write_tokens: u64,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct OutputTokensDetails {
    #[serde(default)]
    pub reasoning_tokens: u64,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct TaskUsage {
    #[serde(default)]
    pub input_tokens: u64,
    #[serde(default)]
    pub output_tokens: u64,
    #[serde(default)]
    pub total_tokens: u64,
    #[serde(default)]
    pub input_tokens_details: InputTokensDetails,
    #[serde(default)]
    pub output_tokens_details: OutputTokensDetails,
    #[serde(default)]
    pub kv_tier: Option<KvTier>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub semantic_checkpoint: Option<SemanticCheckpoint>,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct TaskTiming {
    #[serde(default)]
    pub ttft_ms: u64,
    #[serde(default)]
    pub total_ms: u64,
    #[serde(default)]
    pub decode_ms: u64,
    #[serde(default)]
    pub tok_per_s: f64,
    #[serde(flatten, default, skip_serializing_if = "HashMap::is_empty")]
    pub extra: HashMap<String, Value>,
}

/// Structured reason attached to `task.completed` events whose `status` is `"incomplete"`
/// (e.g. `{"reason": "max_output_tokens"}` when generation stopped at the output token cap).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct IncompleteDetails {
    pub reason: String,
}

/// Lenient deserializer for `TaskEvent.code`: accepts standard OASP `i32` error codes
/// (e.g. `-32022`) AND gracefully maps symbolic string codes (e.g. `"context_window_exceeded"` /
/// `"context_length_exceeded"`) so a terminal `task.failed` notification is never dropped.
fn deserialize_opt_task_code<'de, D>(deserializer: D) -> Result<Option<i32>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let val = Option::<Value>::deserialize(deserializer)?;
    Ok(match val {
        None | Some(Value::Null) => None,
        Some(Value::Number(n)) => n.as_i64().and_then(|v| i32::try_from(v).ok()),
        Some(Value::String(s)) => {
            if let Ok(n) = s.parse::<i32>() {
                Some(n)
            } else {
                match s.to_ascii_lowercase().as_str() {
                    "context_window_exceeded" | "context_length_exceeded" => {
                        Some(OaspErrorCode::ContextLengthExceeded.as_i32())
                    }
                    "permission_denied" => Some(OaspErrorCode::PermissionDenied.as_i32()),
                    "context_not_found" | "ctx_not_found" => {
                        Some(OaspErrorCode::ContextNotFound.as_i32())
                    }
                    "task_not_found" => Some(OaspErrorCode::TaskNotFound.as_i32()),
                    "group_not_found" => Some(OaspErrorCode::GroupNotFound.as_i32()),
                    "replay_cursor_expired" => Some(OaspErrorCode::ReplayCursorExpired.as_i32()),
                    "group_closed" => Some(OaspErrorCode::GroupClosed.as_i32()),
                    "deadline_missed" | "deadline_unachievable" => {
                        Some(OaspErrorCode::DeadlineMissed.as_i32())
                    }
                    "overloaded_shed" => Some(OaspErrorCode::OverloadedShed.as_i32()),
                    "unsupported_modality" | "modality_unsupported" => {
                        Some(OaspErrorCode::UnsupportedModality.as_i32())
                    }
                    "constraint_invalid" => Some(OaspErrorCode::ConstraintInvalid.as_i32()),
                    "preempted_unrecoverable" => {
                        Some(OaspErrorCode::PreemptedUnrecoverable.as_i32())
                    }
                    _ => None,
                }
            }
        }
        _ => None,
    })
}

/// Typed `task/event` notification payload delivered on a `TaskStream`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct TaskEvent {
    #[serde(rename = "type")]
    pub event_type: String,
    #[serde(default)]
    pub task_id: String,
    #[serde(default)]
    pub group_id: Option<String>,
    #[serde(default)]
    pub seq: u64,
    #[serde(default)]
    pub ts_ms: u64,
    /// For `task.delta`: `"text" | "reasoning" | "tool_call_start" | "tool_call_args" | "tool_call"`.
    #[serde(default)]
    pub kind: Option<String>,
    #[serde(default)]
    pub delta: Option<String>,
    #[serde(default)]
    pub reasoning_content: Option<String>,
    #[serde(default)]
    pub item: Option<Value>,
    #[serde(default)]
    pub item_id: Option<String>,
    #[serde(default)]
    pub call_id: Option<String>,
    #[serde(default)]
    pub name: Option<String>,
    #[serde(default)]
    pub arguments: Option<String>,
    /// For `task.completed`: `"completed" | "incomplete"`.
    #[serde(default)]
    pub status: Option<Value>,
    /// For `task.completed` with `status == "incomplete"`: structured truncation reason
    /// (e.g. `{"reason": "max_output_tokens"}`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub incomplete_details: Option<IncompleteDetails>,
    /// Optional OpenAI-compat stop tag (e.g. `"length" | "stop" | "tool_calls"`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub finish_reason: Option<String>,
    #[serde(default)]
    pub output_ctx_id: Option<String>,
    #[serde(default)]
    pub output: Option<Vec<Value>>,
    #[serde(default)]
    pub usage: Option<TaskUsage>,
    #[serde(default)]
    pub timing: Option<TaskTiming>,
    /// For `task.failed` / `task.deadline_missed` / `task.cancelled`.
    #[serde(default)]
    pub message: Option<String>,
    #[serde(default)]
    pub reason: Option<String>,
    /// For `task.deadline_missed`: lifecycle phase (`"queue" | "prefill" | "decode"`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub phase: Option<String>,
    #[serde(default, deserialize_with = "deserialize_opt_task_code")]
    pub code: Option<i32>,
    /// Symbolic error code (e.g. `"context_window_exceeded"`, `"overloaded_shed"`).
    #[serde(default)]
    pub error_code: Option<String>,
    /// For `task.prefilling` / `task.preempted`.
    #[serde(default)]
    pub tokens_done: Option<u64>,
    #[serde(default)]
    pub tokens_total: Option<u64>,
    #[serde(default)]
    pub priority: Option<u8>,
}

impl TaskEvent {
    pub fn is_terminal(&self) -> bool {
        matches!(
            self.event_type.as_str(),
            "task.completed" | "task.failed" | "task.cancelled" | "task.deadline_missed"
        )
    }

    /// Returns `true` when a `task.completed` event ended in an incomplete/truncated state
    /// (`status == "incomplete"`, `incomplete_details` present, or `finish_reason == "length"`).
    pub fn is_incomplete(&self) -> bool {
        self.event_type == "task.completed"
            && (self
                .status
                .as_ref()
                .and_then(Value::as_str)
                .is_some_and(|s| s.eq_ignore_ascii_case("incomplete"))
                || self.incomplete_details.is_some()
                || self
                    .finish_reason
                    .as_deref()
                    .is_some_and(|r| r.eq_ignore_ascii_case("length")))
    }

    /// Canonical incomplete reason for truncated `task.completed` events
    /// (e.g. `"max_output_tokens"`).
    pub fn incomplete_reason(&self) -> Option<&str> {
        if !self.is_incomplete() {
            return None;
        }
        if let Some(ref d) = self.incomplete_details
            && !d.reason.is_empty()
        {
            return Some(d.reason.as_str());
        }
        if self
            .finish_reason
            .as_deref()
            .is_some_and(|r| r.eq_ignore_ascii_case("length"))
        {
            return Some("max_output_tokens");
        }
        Some("max_output_tokens")
    }

    /// Returns `true` when generation hit the output token limit (`max_output_tokens` / `length`)
    /// so agent clients enter max-tokens continuation rather than treating an empty body as `EndTurn`.
    pub fn is_max_output_tokens(&self) -> bool {
        self.incomplete_reason().is_some_and(|r| {
            r.eq_ignore_ascii_case("max_output_tokens")
                || r.eq_ignore_ascii_case("max_tokens")
                || r.eq_ignore_ascii_case("length")
        })
    }

    /// Typed OASP error code for `task.failed` / `task.deadline_missed` events, when present.
    pub fn error_kind(&self) -> Option<OaspErrorCode> {
        self.code.map(OaspErrorCode::from_code)
    }

    /// Returns `true` when this terminal event indicates overload shedding (`-32021`).
    pub fn is_overloaded_shed(&self) -> bool {
        self.error_kind() == Some(OaspErrorCode::OverloadedShed)
            || self
                .error_code
                .as_deref()
                .is_some_and(|c| c.eq_ignore_ascii_case("overloaded_shed"))
            || self
                .reason
                .as_deref()
                .is_some_and(|r| r.eq_ignore_ascii_case("overloaded_shed"))
    }

    /// Returns `true` when this terminal event indicates the prompt exceeded the model/engine
    /// context window (`OaspErrorCode::ContextLengthExceeded` / `"context_window_exceeded"`),
    /// signaling that an agent client should compact its context rather than rotate providers.
    pub fn is_context_length_exceeded(&self) -> bool {
        if self.error_kind() == Some(OaspErrorCode::ContextLengthExceeded) {
            return true;
        }
        if self.error_code.as_deref().is_some_and(|c| {
            c.eq_ignore_ascii_case("context_window_exceeded")
                || c.eq_ignore_ascii_case("context_length_exceeded")
        }) || self.reason.as_deref().is_some_and(|r| {
            r.eq_ignore_ascii_case("context_window_exceeded")
                || r.eq_ignore_ascii_case("context_length_exceeded")
        }) {
            return true;
        }
        self.message.as_deref().is_some_and(|m| {
            let low = m.to_ascii_lowercase();
            low.contains("context_window_exceeded")
                || low.contains("context_length_exceeded")
                || low.contains("maximum context length")
        })
    }

    /// Extract concatenated assistant text from a `task.completed` event's `output` array.
    pub fn completed_text(&self) -> String {
        let mut out = String::new();
        let Some(items) = self.output.as_ref() else {
            return out;
        };
        for item in items {
            if item.get("type").and_then(Value::as_str) == Some("message")
                && let Some(parts) = item.get("content").and_then(Value::as_array)
            {
                for part in parts {
                    if let Some(t) = part.get("text").and_then(Value::as_str) {
                        out.push_str(t);
                    }
                }
            }
        }
        out
    }

    /// Extract concatenated reasoning text from a `task.completed` event's `output` array.
    pub fn completed_reasoning(&self) -> String {
        let mut out = String::new();
        let Some(items) = self.output.as_ref() else {
            return out;
        };
        for item in items {
            if item.get("type").and_then(Value::as_str) == Some("reasoning") {
                if let Some(parts) = item
                    .get("content")
                    .or_else(|| item.get("summary"))
                    .and_then(Value::as_array)
                {
                    for part in parts {
                        if let Some(t) = part.get("text").and_then(Value::as_str) {
                            out.push_str(t);
                        }
                    }
                } else if let Some(t) = item.get("text").and_then(Value::as_str) {
                    out.push_str(t);
                }
            }
        }
        out
    }
}

// ---- Groups (`group.*`) ----

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum GroupPolicy {
    All,
    Race,
    Quorum(usize),
}

impl Serialize for GroupPolicy {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match self {
            Self::All => serializer.serialize_str("all"),
            Self::Race => serializer.serialize_str("race"),
            Self::Quorum(k) => {
                use serde::ser::SerializeMap;
                let mut m = serializer.serialize_map(Some(1))?;
                m.serialize_entry("quorum", k)?;
                m.end()
            }
        }
    }
}

impl<'de> Deserialize<'de> for GroupPolicy {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let v = Value::deserialize(deserializer)?;
        match v {
            Value::String(s) if s == "all" => Ok(Self::All),
            Value::String(s) if s == "race" => Ok(Self::Race),
            Value::Object(map) => {
                let k = map
                    .get("quorum")
                    .and_then(Value::as_u64)
                    .ok_or_else(|| serde::de::Error::custom("expected {quorum: k}"))?;
                Ok(Self::Quorum(k as usize))
            }
            other => Err(serde::de::Error::custom(format!(
                "invalid group policy: {other}"
            ))),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct GroupCreateParams {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub idempotency_key: Option<String>,
    pub policy: GroupPolicy,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expected_members: Option<usize>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub shared_ctx_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub straggler_boost: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_concurrency: Option<usize>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub deadline_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub default_schedule: Option<Schedule>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cancel_on_fail: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub acl: Option<Acl>,
}

impl GroupCreateParams {
    pub fn new(policy: GroupPolicy) -> Self {
        Self {
            idempotency_key: None,
            policy,
            expected_members: None,
            shared_ctx_id: None,
            straggler_boost: None,
            max_concurrency: None,
            deadline_ms: None,
            default_schedule: None,
            cancel_on_fail: None,
            acl: None,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct GroupCreateResult {
    pub group_id: String,
    pub policy: GroupPolicy,
    #[serde(default)]
    pub expected_members: Option<usize>,
    pub sealed: bool,
    pub state: String,
    #[serde(default)]
    pub shared_ctx_id: Option<String>,
    #[serde(default)]
    pub straggler_boost: bool,
    #[serde(default)]
    pub max_concurrency: Option<usize>,
    #[serde(default)]
    pub deduplicated: bool,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct GroupSealResult {
    pub group_id: String,
    pub sealed: bool,
    pub total_members: usize,
    pub state: String,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct GroupStatusResult {
    pub group_id: String,
    pub policy: GroupPolicy,
    pub state: String,
    #[serde(default)]
    pub expected_members: Option<usize>,
    pub sealed: bool,
    pub satisfied: bool,
    pub total: usize,
    pub active: usize,
    pub completed: usize,
    pub failed: usize,
    pub cancelled: usize,
    #[serde(default)]
    pub winner_task_ids: Vec<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct GroupCancelResult {
    pub group_id: String,
    pub state: String,
    #[serde(default)]
    pub cancelled_task_ids: Vec<String>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct GroupEvent {
    #[serde(rename = "type")]
    pub event_type: String,
    pub group_id: String,
    #[serde(default)]
    pub policy: Option<GroupPolicy>,
    #[serde(default)]
    pub reason: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub completed: Option<usize>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub required: Option<usize>,
    #[serde(default)]
    pub winner_task_ids: Vec<String>,
    #[serde(default)]
    pub cancelled_task_ids: Vec<String>,
    #[serde(default)]
    pub ts_ms: u64,
}

#[cfg(test)]
mod modality_tests {
    use super::*;

    #[test]
    fn deserializes_video_image_audio_rerank_and_unknown_modalities() {
        let cases = [
            (r#"{"id":"wan","modality":"video"}"#, Modality::Video),
            (r#"{"id":"flux","modality":"image"}"#, Modality::Image),
            (r#"{"id":"qwen-audio","modality":"audio"}"#, Modality::Audio),
            (
                r#"{"id":"bge-rerank","modality":"rerank"}"#,
                Modality::Rerank,
            ),
            (r#"{"id":"future","modality":"music_gen"}"#, Modality::Other),
        ];
        for (raw, expected) in cases {
            let info: ModelInfo = serde_json::from_str(raw).expect("parse ModelInfo");
            assert_eq!(info.modality, expected);
        }
    }

    #[test]
    fn deserializes_unknown_preemption_mode_without_error() {
        let info: ModelInfo = serde_json::from_str(
            r#"{"id":"m","modality":"llm","preemption_modes":["pause_in_slot","checkpoint_l2"]}"#,
        )
        .expect("parse ModelInfo");
        assert_eq!(
            info.preemption_modes,
            vec![PreemptionMode::PauseInSlot, PreemptionMode::Other]
        );
    }
}
