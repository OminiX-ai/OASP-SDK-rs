//! OASP/1.0-draft endpoint resolution, WebSocket/UDS framing, and HTTP telemetry helpers.

use crate::error::{OaspError, Result};
#[cfg(feature = "http")]
use crate::protocol::{EngineState, OaspKvStatsResponse};
use futures::{Sink, SinkExt, Stream, StreamExt};
use serde::{Deserialize, Serialize};
#[cfg(feature = "http")]
use serde_json::Value;
use std::path::PathBuf;
use std::pin::Pin;
use std::task::{Context as TaskContext, Poll};
use std::time::Duration;
use tokio::sync::mpsc;
use tokio_tungstenite::tungstenite::Message as WsMessage;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::http::header::{AUTHORIZATION, HeaderName, HeaderValue};

/// Base WebSocket write timeout for small control/RPC frames.
const WS_WRITE_TIMEOUT_BASE: Duration = Duration::from_secs(10);
/// Upper bound on per-frame WebSocket write timeout so dead sockets still tear down.
const WS_WRITE_TIMEOUT_MAX: Duration = Duration::from_secs(300);
/// Conservative upload throughput floor (16 KiB/s) used to scale write timeouts for
/// large payloads (e.g. multimodal images over WAN or relayed Tailscale links).
const WS_WRITE_MIN_THROUGHPUT_BYTES_PER_SEC: u64 = 16 * 1024;

/// Additional upload time allowance for payloads larger than a single throughput quantum.
///
/// Returns `Duration::ZERO` for small frames (`< 16 KiB`) so normal RPC timeouts are
/// unaffected, and scales linearly at 1 s per 16 KiB up to
/// `WS_WRITE_TIMEOUT_MAX - WS_WRITE_TIMEOUT_BASE`.
pub(crate) fn ws_payload_extra_timeout(payload_bytes: usize) -> Duration {
    let extra_secs = (payload_bytes as u64) / WS_WRITE_MIN_THROUGHPUT_BYTES_PER_SEC;
    let max_extra = WS_WRITE_TIMEOUT_MAX
        .as_secs()
        .saturating_sub(WS_WRITE_TIMEOUT_BASE.as_secs());
    Duration::from_secs(extra_secs.min(max_extra))
}

/// Compute the WebSocket write timeout scaled by `payload_bytes`, clamped to
/// `[WS_WRITE_TIMEOUT_BASE, WS_WRITE_TIMEOUT_MAX]`.
pub(crate) fn ws_write_timeout(payload_bytes: usize) -> Duration {
    WS_WRITE_TIMEOUT_BASE
        .saturating_add(ws_payload_extra_timeout(payload_bytes))
        .min(WS_WRITE_TIMEOUT_MAX)
}

fn ws_message_payload_len(msg: &WsMessage) -> usize {
    match msg {
        WsMessage::Text(txt) => txt.len(),
        WsMessage::Binary(bin) => bin.len(),
        WsMessage::Ping(p) | WsMessage::Pong(p) => p.len(),
        WsMessage::Close(Some(frame)) => frame.reason.len(),
        WsMessage::Close(None) => 0,
        WsMessage::Frame(f) => f.len(),
    }
}

fn redact_url(raw: &str) -> String {
    match url::Url::parse(raw) {
        Ok(mut parsed) => {
            if !parsed.username().is_empty() || parsed.password().is_some() {
                let _ = parsed.set_username("");
                let _ = parsed.set_password(None);
            }
            if parsed.query().is_some() {
                parsed.set_query(None);
            }
            parsed.into()
        }
        Err(_) => "<invalid-url>".to_string(),
    }
}

/// Connection target for an OASP server.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum OaspEndpoint {
    /// LAN/cluster WebSocket endpoint (`ws://host:port/v1/oasp/ws` or `wss://...`).
    WebSocket {
        url: String,
        api_key: Option<String>,
        principal: Option<String>,
        max_priority: Option<u8>,
    },
    /// Same-host Unix Domain Socket (`unix:///path/to/oasp.sock`, NDJSON JSON-RPC 2.0).
    #[cfg(unix)]
    UnixSocket { path: PathBuf },
}

impl OaspEndpoint {
    /// Parse a WebSocket, HTTP(S), or `unix://` endpoint string.
    ///
    /// HTTP(S) base URLs such as `http://127.0.0.1:8000` or
    /// `http://127.0.0.1:8000/v1` are automatically normalized to
    /// `ws://127.0.0.1:8000/v1/oasp/ws`.
    pub fn parse(raw: &str, api_key: Option<String>) -> Result<Self> {
        let trimmed = raw.trim();
        if trimmed.is_empty() {
            return Err(OaspError::Protocol("OASP endpoint URL is empty".into()));
        }
        #[cfg(unix)]
        if let Some(rest) = trimmed.strip_prefix("unix://") {
            let expanded = expand_tilde(rest);
            return Ok(Self::UnixSocket { path: expanded });
        }
        #[cfg(unix)]
        if trimmed.starts_with('/') || trimmed.starts_with("~/") {
            return Ok(Self::UnixSocket {
                path: expand_tilde(trimmed),
            });
        }

        let ws_url = normalize_ws_url(trimmed)?;
        Ok(Self::WebSocket {
            url: ws_url,
            api_key: api_key.filter(|k| !k.trim().is_empty()),
            principal: None,
            max_priority: None,
        })
    }

    pub fn with_principal(
        mut self,
        principal: impl Into<String>,
        max_priority: Option<u8>,
    ) -> Self {
        if let Self::WebSocket {
            principal: ref mut p,
            max_priority: ref mut mp,
            ..
        } = self
        {
            *p = Some(principal.into());
            *mp = max_priority;
        }
        self
    }

    /// Derive the corresponding HTTP base URL (`http(s)://host:port`) for REST
    /// discovery/telemetry (`/health`, `/v1/models`, `/v1/oasp/state`), if this
    /// endpoint is WebSocket-based.
    pub fn http_origin(&self) -> Option<String> {
        match self {
            Self::WebSocket { url, .. } => {
                let mut parsed = url::Url::parse(url).ok()?;
                let scheme = match parsed.scheme() {
                    "wss" | "https" => "https",
                    "ws" | "http" => "http",
                    _ => return None,
                };
                let _ = parsed.set_scheme(scheme);
                parsed.set_path("");
                parsed.set_query(None);
                parsed.set_fragment(None);
                Some(parsed.as_str().trim_end_matches('/').to_string())
            }
            #[cfg(unix)]
            Self::UnixSocket { .. } => None,
        }
    }

    pub fn api_key(&self) -> Option<&str> {
        match self {
            Self::WebSocket { api_key, .. } => api_key.as_deref(),
            #[cfg(unix)]
            Self::UnixSocket { .. } => None,
        }
    }
}

#[cfg(unix)]
fn expand_tilde(path: &str) -> PathBuf {
    if let Some(rest) = path.strip_prefix("~/")
        && let Some(home) = std::env::var_os("HOME")
    {
        return PathBuf::from(home).join(rest);
    }
    PathBuf::from(path)
}

fn normalize_ws_url(raw: &str) -> Result<String> {
    let mut parsed = url::Url::parse(raw)
        .map_err(|e| OaspError::Protocol(format!("invalid URL '{}': {e}", redact_url(raw))))?;
    let ws_scheme = match parsed.scheme() {
        "http" => "ws",
        "https" => "wss",
        "ws" => "ws",
        "wss" => "wss",
        other => {
            return Err(OaspError::Protocol(format!(
                "unsupported OASP URL scheme '{other}'"
            )));
        }
    };
    parsed.set_scheme(ws_scheme).map_err(|_| {
        OaspError::Protocol(format!(
            "failed to convert scheme for '{}'",
            redact_url(raw)
        ))
    })?;
    let path = parsed.path().trim_end_matches('/');
    if path.is_empty() || path == "/v1" {
        parsed.set_path("/v1/oasp/ws");
    } else if !path.ends_with("/oasp/ws") {
        // Leave explicit custom WS paths untouched only if they end with /ws;
        // otherwise append /oasp/ws or /v1/oasp/ws cleanly.
        if !path.ends_with("/ws") {
            if path.ends_with("/v1") {
                parsed.set_path(&format!("{path}/oasp/ws"));
            } else {
                parsed.set_path(&format!("{path}/v1/oasp/ws"));
            }
        }
    }
    Ok(parsed.into())
}

pub(crate) type FrameSink = Pin<Box<dyn Sink<String, Error = OaspError> + Send>>;
pub(crate) type FrameStream = Pin<Box<dyn Stream<Item = Result<String>> + Send>>;

struct WsFrameSink {
    tx: mpsc::UnboundedSender<WsMessage>,
    closing: bool,
}

impl Sink<String> for WsFrameSink {
    type Error = OaspError;

    fn poll_ready(
        self: Pin<&mut Self>,
        _cx: &mut TaskContext<'_>,
    ) -> Poll<std::result::Result<(), Self::Error>> {
        if self.tx.is_closed() {
            Poll::Ready(Err(OaspError::Closed))
        } else {
            Poll::Ready(Ok(()))
        }
    }

    fn start_send(self: Pin<&mut Self>, item: String) -> std::result::Result<(), Self::Error> {
        self.tx
            .send(WsMessage::Text(item.into()))
            .map_err(|_| OaspError::Closed)
    }

    fn poll_flush(
        self: Pin<&mut Self>,
        _cx: &mut TaskContext<'_>,
    ) -> Poll<std::result::Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    fn poll_close(
        mut self: Pin<&mut Self>,
        _cx: &mut TaskContext<'_>,
    ) -> Poll<std::result::Result<(), Self::Error>> {
        if !self.closing {
            self.closing = true;
            let _ = self.tx.send(WsMessage::Close(None));
        }
        Poll::Ready(Ok(()))
    }
}

pub(crate) async fn connect_frames(endpoint: &OaspEndpoint) -> Result<(FrameSink, FrameStream)> {
    match endpoint {
        OaspEndpoint::WebSocket {
            url,
            api_key,
            principal,
            max_priority,
        } => {
            let mut req = url.as_str().into_client_request().map_err(|e| {
                OaspError::Protocol(format!("invalid WS request '{}': {e}", redact_url(url)))
            })?;
            if let Some(key) = api_key {
                let val = HeaderValue::from_str(&format!("Bearer {key}")).map_err(|e| {
                    OaspError::Protocol(format!("invalid Authorization header: {e}"))
                })?;
                req.headers_mut().insert(AUTHORIZATION, val);
            }
            if let Some(p) = principal {
                let name = HeaderName::from_static("x-ominix-principal");
                let val = HeaderValue::from_str(p)
                    .map_err(|e| OaspError::Protocol(format!("invalid principal header: {e}")))?;
                req.headers_mut().insert(name, val);
            }
            if let Some(mp) = max_priority {
                let name = HeaderName::from_static("x-ominix-max-priority");
                let val = HeaderValue::from_str(&mp.to_string()).map_err(|e| {
                    OaspError::Protocol(format!("invalid max-priority header: {e}"))
                })?;
                req.headers_mut().insert(name, val);
            }

            // ADR 0003 §2: persistent WebSocket with `TCP_NODELAY` (`disable_nagle = true`).
            let (ws_stream, _resp) = tokio_tungstenite::connect_async_with_config(req, None, true)
                .await
                .map_err(|e| match e {
                    tokio_tungstenite::tungstenite::Error::Http(resp) => {
                        let status = resp.status().as_u16();
                        let body = resp
                            .body()
                            .as_deref()
                            .map(|b| String::from_utf8_lossy(b).into_owned())
                            .unwrap_or_default();
                        OaspError::HttpStatus { status, body }
                    }
                    other => OaspError::Transport(other.to_string()),
                })?;

            let (mut ws_sink, ws_rx) = ws_stream.split();
            let (ws_tx, mut ws_out_rx) = mpsc::unbounded_channel::<WsMessage>();
            tokio::spawn(async move {
                while let Some(msg) = ws_out_rx.recv().await {
                    let is_close = matches!(msg, WsMessage::Close(_));
                    let payload_bytes = ws_message_payload_len(&msg);
                    let write_timeout = ws_write_timeout(payload_bytes);
                    match tokio::time::timeout(write_timeout, ws_sink.send(msg)).await {
                        Ok(Ok(())) => {
                            if is_close {
                                break;
                            }
                        }
                        Ok(Err(e)) => {
                            tracing::debug!(error = %e, payload_bytes, "OASP WebSocket write failed");
                            break;
                        }
                        Err(_) => {
                            tracing::warn!(
                                payload_bytes,
                                timeout_secs = write_timeout.as_secs(),
                                "OASP WebSocket write timed out"
                            );
                            break;
                        }
                    }
                }
                let _ = tokio::time::timeout(WS_WRITE_TIMEOUT_BASE, ws_sink.close()).await;
            });

            let pong_tx = ws_tx.clone();
            let sink: FrameSink = Box::pin(WsFrameSink {
                tx: ws_tx,
                closing: false,
            });

            // Terminate cleanly on `WsMessage::Close` and answer server `Ping` heartbeats
            // immediately through the outbound writer task even while no client RPCs are sent.
            let stream: FrameStream = Box::pin(futures::stream::unfold(
                (ws_rx, pong_tx, false),
                |(mut rx, pong_tx, ended)| async move {
                    if ended {
                        return None;
                    }
                    loop {
                        match rx.next().await {
                            Some(Ok(WsMessage::Text(txt))) => {
                                return Some((Ok(txt.to_string()), (rx, pong_tx, false)));
                            }
                            Some(Ok(WsMessage::Binary(bin))) => {
                                return Some((
                                    Ok(String::from_utf8_lossy(&bin).into_owned()),
                                    (rx, pong_tx, false),
                                ));
                            }
                            Some(Ok(WsMessage::Ping(payload))) => {
                                let _ = pong_tx.send(WsMessage::Pong(payload));
                                continue;
                            }
                            Some(Ok(WsMessage::Pong(_) | WsMessage::Frame(_))) => continue,
                            Some(Ok(WsMessage::Close(_))) | None => return None,
                            Some(Err(e)) => {
                                return Some((
                                    Err(OaspError::Transport(e.to_string())),
                                    (rx, pong_tx, true),
                                ));
                            }
                        }
                    }
                },
            ));
            Ok((sink, stream))
        }
        #[cfg(unix)]
        OaspEndpoint::UnixSocket { path } => {
            use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

            let stream = tokio::net::UnixStream::connect(path).await.map_err(|e| {
                OaspError::Transport(format!(
                    "failed to connect OASP Unix socket {}: {e}",
                    path.display()
                ))
            })?;
            let (read_half, write_half) = stream.into_split();

            let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<String>();
            tokio::spawn(async move {
                let mut w = write_half;
                while let Some(mut line) = rx.recv().await {
                    line.push('\n');
                    if w.write_all(line.as_bytes()).await.is_err() {
                        break;
                    }
                }
            });

            let sink: FrameSink =
                Box::pin(futures::sink::unfold(tx, |tx, text: String| async move {
                    tx.send(text).map_err(|_| OaspError::Closed)?;
                    Ok::<_, OaspError>(tx)
                }));

            let lines = BufReader::new(read_half).lines();
            let stream: FrameStream =
                Box::pin(futures::stream::unfold(lines, |mut lines| async move {
                    loop {
                        match lines.next_line().await {
                            Ok(Some(line)) => {
                                let trimmed = line.trim();
                                if trimmed.is_empty() {
                                    continue;
                                }
                                return Some((Ok(trimmed.to_string()), lines));
                            }
                            Ok(None) => return None,
                            Err(e) => {
                                return Some((Err(OaspError::Transport(e.to_string())), lines));
                            }
                        }
                    }
                }));
            Ok((sink, stream))
        }
    }
}

// ---- Optional HTTP Discovery & Telemetry Client ----

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct HealthResponse {
    #[serde(default)]
    pub service: String,
    #[serde(default)]
    pub status: String,
    #[serde(default)]
    pub version: String,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct HttpModelEntry {
    pub id: String,
    #[serde(default)]
    pub context_window: Option<u64>,
    #[serde(default)]
    pub max_model_len: Option<u64>,
    #[serde(default)]
    pub context_length: Option<u64>,
    #[serde(default)]
    pub max_output_tokens: Option<u64>,
    #[serde(default)]
    pub loaded: Option<bool>,
    #[serde(default)]
    pub endpoints: Vec<String>,
}

impl HttpModelEntry {
    /// Return the discovered model context window (`context_window` → `max_model_len` → `context_length`).
    pub fn effective_context_window(&self) -> Option<u64> {
        self.context_window
            .or(self.max_model_len)
            .or(self.context_length)
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct HttpModelsResponse {
    #[serde(default)]
    pub data: Vec<HttpModelEntry>,
}

/// Lightweight HTTP helper for OASP REST endpoints (`/health`, `/v1/models`, `/v1/oasp/state`).
#[cfg(feature = "http")]
#[derive(Clone)]
pub struct OaspHttpClient {
    origin: String,
    api_key: Option<String>,
    http: reqwest::Client,
}

#[cfg(feature = "http")]
impl OaspHttpClient {
    pub fn new(origin: impl Into<String>, api_key: Option<String>) -> Result<Self> {
        let http = reqwest::Client::builder()
            .timeout(Duration::from_secs(30))
            .build()
            .map_err(|e| OaspError::Transport(e.to_string()))?;
        Ok(Self {
            origin: origin.into().trim_end_matches('/').to_string(),
            api_key: api_key.filter(|k| !k.trim().is_empty()),
            http,
        })
    }

    pub fn from_endpoint(endpoint: &OaspEndpoint) -> Result<Option<Self>> {
        let Some(origin) = endpoint.http_origin() else {
            return Ok(None);
        };
        Ok(Some(Self::new(
            origin,
            endpoint.api_key().map(str::to_string),
        )?))
    }

    async fn get_json<T: for<'de> Deserialize<'de>>(&self, path: &str, auth: bool) -> Result<T> {
        let url = format!("{}{}", self.origin, path);
        let mut req = self.http.get(&url);
        if auth && let Some(ref key) = self.api_key {
            req = req.bearer_auth(key);
        }
        let resp = req
            .send()
            .await
            .map_err(|e| OaspError::Transport(e.to_string()))?;
        let status = resp.status();
        let body = resp
            .text()
            .await
            .map_err(|e| OaspError::Transport(e.to_string()))?;
        if !status.is_success() {
            return Err(OaspError::HttpStatus {
                status: status.as_u16(),
                body,
            });
        }
        Ok(serde_json::from_str(&body)?)
    }

    pub async fn health(&self) -> Result<HealthResponse> {
        self.get_json("/health", false).await
    }

    pub async fn models(&self) -> Result<HttpModelsResponse> {
        self.get_json("/v1/models", true).await
    }

    pub async fn state_raw(&self) -> Result<Value> {
        self.get_json("/v1/oasp/state", true).await
    }

    pub async fn engine_state(&self) -> Result<EngineState> {
        self.get_json("/v1/oasp/state", true).await
    }

    pub async fn kv_stats(&self) -> Result<OaspKvStatsResponse> {
        self.get_json("/v1/oasp/kv/stats", true).await
    }

    async fn post_json<B: serde::Serialize, T: serde::de::DeserializeOwned>(
        &self,
        path: &str,
        body: &B,
    ) -> Result<T> {
        let url = format!("{}{}", self.origin, path);
        let mut req = self.http.post(&url).json(body);
        if let Some(ref key) = self.api_key {
            req = req.bearer_auth(key);
        }
        let resp = req
            .send()
            .await
            .map_err(|e| OaspError::Transport(e.to_string()))?;
        let status = resp.status();
        let text = resp
            .text()
            .await
            .map_err(|e| OaspError::Transport(e.to_string()))?;
        if !status.is_success() {
            return Err(OaspError::HttpStatus {
                status: status.as_u16(),
                body: text,
            });
        }
        Ok(serde_json::from_str(&text)?)
    }

    /// List semantic anchors exposed by an OASP-native HTTP engine (`GET /v1/oasp/anchors`).
    pub async fn anchors(
        &self,
        ctx_id: Option<&str>,
    ) -> Result<crate::protocol::CtxAnchorListResult> {
        let path = match ctx_id {
            Some(cid) => format!("/v1/oasp/anchors?ctx_id={cid}"),
            None => "/v1/oasp/anchors".to_string(),
        };
        self.get_json(&path, true).await
    }

    /// Prefetch a semantic anchor from L3/L2 into L1 HBM (`POST /v1/oasp/anchor/prefetch`).
    pub async fn anchor_prefetch(
        &self,
        params: &crate::protocol::CtxAnchorPrefetchParams,
    ) -> Result<crate::protocol::CtxAnchorPrefetchResult> {
        self.post_json("/v1/oasp/anchor/prefetch", params).await
    }

    /// Drop a semantic anchor (`POST /v1/oasp/anchor/drop`).
    pub async fn anchor_drop(
        &self,
        params: &crate::protocol::CtxAnchorDropParams,
    ) -> Result<crate::protocol::CtxAnchorDropResult> {
        self.post_json("/v1/oasp/anchor/drop", params).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ws_payload_extra_timeout_is_zero_for_small_frames() {
        assert_eq!(ws_payload_extra_timeout(0), Duration::ZERO);
        assert_eq!(ws_payload_extra_timeout(16 * 1024 - 1), Duration::ZERO);
        assert_eq!(ws_payload_extra_timeout(16 * 1024), Duration::from_secs(1));
    }

    #[test]
    fn ws_write_timeout_scales_with_payload_and_clamps() {
        assert_eq!(ws_write_timeout(0), WS_WRITE_TIMEOUT_BASE);
        assert_eq!(ws_write_timeout(8 * 1024), Duration::from_secs(10));
        // 200 KiB -> 10s base + 12s extra = 22s
        assert_eq!(ws_write_timeout(200 * 1024), Duration::from_secs(22));
        // 600 KiB -> 10s base + 37s extra = 47s
        assert_eq!(ws_write_timeout(600 * 1024), Duration::from_secs(47));
        // 1 MiB -> 10s base + 64s extra = 74s
        assert_eq!(ws_write_timeout(1024 * 1024), Duration::from_secs(74));
        // Multi-MiB payloads clamp at WS_WRITE_TIMEOUT_MAX (300s)
        assert_eq!(ws_write_timeout(10 * 1024 * 1024), WS_WRITE_TIMEOUT_MAX);
        assert_eq!(ws_write_timeout(usize::MAX), WS_WRITE_TIMEOUT_MAX);
    }

    #[test]
    fn ws_message_payload_len_measures_each_variant() {
        assert_eq!(ws_message_payload_len(&WsMessage::Text("hello".into())), 5);
        assert_eq!(
            ws_message_payload_len(&WsMessage::Binary(vec![0u8; 42].into())),
            42
        );
        assert_eq!(
            ws_message_payload_len(&WsMessage::Ping(vec![1u8; 4].into())),
            4
        );
        assert_eq!(ws_message_payload_len(&WsMessage::Close(None)), 0);
    }
}
