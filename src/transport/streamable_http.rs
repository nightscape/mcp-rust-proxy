use super::{Connection, Transport, TransportType};
use crate::error::{Result, TransportError};
use async_trait::async_trait;
use bytes::Bytes;
use eventsource_stream::Eventsource;
use futures::StreamExt;
use std::collections::HashMap;
use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::Mutex;

pub struct StreamableHttpTransport {
    url: String,
    headers: HashMap<String, String>,
    timeout: Duration,
}

impl StreamableHttpTransport {
    pub fn new(url: String, headers: HashMap<String, String>, timeout_ms: u64) -> Self {
        Self {
            url,
            headers,
            timeout: Duration::from_millis(timeout_ms),
        }
    }
}

#[async_trait]
impl Transport for StreamableHttpTransport {
    async fn connect(&self) -> Result<Arc<dyn Connection>> {
        let mut default_headers = reqwest::header::HeaderMap::new();
        for (key, value) in &self.headers {
            let name = reqwest::header::HeaderName::from_bytes(key.as_bytes())
                .map_err(|e| TransportError::ConnectionFailed(format!("invalid header name: {e}")))?;
            let val = reqwest::header::HeaderValue::from_str(value)
                .map_err(|e| TransportError::ConnectionFailed(format!("invalid header value: {e}")))?;
            default_headers.insert(name, val);
        }

        let client = reqwest::Client::builder()
            .timeout(self.timeout)
            .default_headers(default_headers)
            .build()
            .map_err(|e| TransportError::ConnectionFailed(format!("failed to build HTTP client: {e}")))?;

        Ok(Arc::new(StreamableHttpConnection {
            url: self.url.clone(),
            client,
            session_id: Arc::new(Mutex::new(None)),
            pending_responses: Arc::new(Mutex::new(VecDeque::new())),
            closed: Arc::new(AtomicBool::new(false)),
        }))
    }

    fn transport_type(&self) -> TransportType {
        TransportType::StreamableHttp
    }
}

pub struct StreamableHttpConnection {
    url: String,
    client: reqwest::Client,
    session_id: Arc<Mutex<Option<String>>>,
    pending_responses: Arc<Mutex<VecDeque<Bytes>>>,
    closed: Arc<AtomicBool>,
}

impl StreamableHttpConnection {
    fn build_post(&self, session_id: &Option<String>) -> reqwest::RequestBuilder {
        let mut req = self
            .client
            .post(&self.url)
            .header("Content-Type", "application/json")
            .header("Accept", "application/json, text/event-stream");

        if let Some(ref sid) = session_id {
            req = req.header("Mcp-Session-Id", sid);
        }
        req
    }

    async fn update_session_id(&self, headers: &reqwest::header::HeaderMap) {
        if let Some(sid) = headers.get("mcp-session-id").and_then(|v| v.to_str().ok()) {
            let mut lock = self.session_id.lock().await;
            *lock = Some(sid.to_string());
        }
    }

    async fn consume_sse_response(&self, response: reqwest::Response) -> Result<()> {
        let mut stream = response.bytes_stream().eventsource();
        let mut pending = self.pending_responses.lock().await;

        while let Some(event_result) = stream.next().await {
            match event_result {
                Ok(event) => {
                    if event.event == "message" || event.event.is_empty() {
                        let data = event.data.trim();
                        if !data.is_empty() {
                            pending.push_back(Bytes::from(data.to_string()));
                        }
                    }
                }
                Err(e) => {
                    tracing::warn!("SSE stream error: {e}");
                    break;
                }
            }
        }
        Ok(())
    }
}

#[async_trait]
impl Connection for StreamableHttpConnection {
    async fn send(&self, data: Bytes) -> Result<()> {
        if self.is_closed() {
            return Err(TransportError::Closed.into());
        }

        let session_id = self.session_id.lock().await.clone();
        let response = self
            .build_post(&session_id)
            .body(data)
            .send()
            .await
            .map_err(|e| TransportError::SendFailed(format!("HTTP POST failed: {e}")))?;

        let status = response.status();

        // Session expired or unknown
        if status == reqwest::StatusCode::NOT_FOUND {
            self.closed.store(true, Ordering::SeqCst);
            return Err(TransportError::ConnectionFailed("session not found (404)".into()).into());
        }

        if !status.is_success() && status != reqwest::StatusCode::ACCEPTED {
            return Err(TransportError::SendFailed(format!("server returned {status}")).into());
        }

        self.update_session_id(response.headers()).await;

        // 202 Accepted means notification was received, no response body
        if status == reqwest::StatusCode::ACCEPTED {
            return Ok(());
        }

        let content_type = response
            .headers()
            .get("content-type")
            .and_then(|v| v.to_str().ok())
            .unwrap_or("")
            .to_string();

        if content_type.contains("text/event-stream") {
            self.consume_sse_response(response).await?;
        } else {
            // application/json or other — treat entire body as a single response
            let body = response
                .bytes()
                .await
                .map_err(|e| TransportError::ReceiveFailed(format!("failed to read body: {e}")))?;

            if !body.is_empty() {
                let trimmed = body.trim_ascii();
                if !trimmed.is_empty() {
                    self.pending_responses.lock().await.push_back(Bytes::copy_from_slice(trimmed));
                }
            }
        }

        Ok(())
    }

    async fn recv(&self) -> Result<Bytes> {
        if self.is_closed() {
            return Err(TransportError::Closed.into());
        }

        // Return buffered response if available
        {
            let mut pending = self.pending_responses.lock().await;
            if let Some(data) = pending.pop_front() {
                return Ok(data);
            }
        }

        // No buffered responses — open a GET SSE stream for server-initiated messages
        let session_id = self.session_id.lock().await.clone();
        let Some(ref sid) = session_id else {
            return Err(TransportError::ReceiveFailed(
                "no session ID for SSE GET stream".into(),
            ).into());
        };

        let response = self
            .client
            .get(&self.url)
            .header("Accept", "text/event-stream")
            .header("Mcp-Session-Id", sid)
            .send()
            .await
            .map_err(|e| TransportError::ReceiveFailed(format!("SSE GET failed: {e}")))?;

        if !response.status().is_success() {
            return Err(TransportError::ReceiveFailed(
                format!("SSE GET returned {}", response.status()),
            ).into());
        }

        self.consume_sse_response(response).await?;

        let mut pending = self.pending_responses.lock().await;
        pending.pop_front().ok_or_else(|| {
            TransportError::ReceiveFailed("SSE stream ended with no messages".into()).into()
        })
    }

    async fn close(&self) -> Result<()> {
        self.closed.store(true, Ordering::SeqCst);

        // Send DELETE to terminate session (best-effort)
        let session_id = self.session_id.lock().await.clone();
        if let Some(sid) = session_id {
            let _ = self
                .client
                .delete(&self.url)
                .header("Mcp-Session-Id", &sid)
                .send()
                .await;
            tracing::debug!("Sent session DELETE for {sid}");
        }

        Ok(())
    }

    fn is_closed(&self) -> bool {
        self.closed.load(Ordering::SeqCst)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_transport_type() {
        let transport = StreamableHttpTransport::new(
            "http://localhost:8080/mcp".to_string(),
            HashMap::new(),
            30000,
        );
        assert_eq!(transport.transport_type(), TransportType::StreamableHttp);
    }
}
