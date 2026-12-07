use std::collections::HashMap;
use std::time::{Duration, Instant};

use async_trait::async_trait;
use bytes::Bytes;
use futures_util::StreamExt;
use http::Method;
use http::header::{CONTENT_TYPE, HeaderMap, HeaderValue};
use reqwest::Url;

use crate::chaos::{ChaosEngine, ChaosFault};
use crate::metrics::RequestMetric;
use crate::overrides::{RequestOverrides, apply_form_content_type};

use super::{ProtocolEngine, WorkerSession};

static CORRUPTED_BODY: &[u8] = b"{\"payload\": \"\\xff\\xfe\\xbd\\xef\"}";
static CHAOS_HEADER: &str = "x-chaos-fault";
static BAD_HEADER_VALUE: &str = "invalid-header-value";

pub struct HttpEngine {
    client: reqwest::Client,
    method: Method,
    body: Option<Bytes>,
    headers: HeaderMap,
    chaos: ChaosEngine,
}

impl Default for HttpEngine {
    fn default() -> Self {
        Self::new()
    }
}

impl HttpEngine {
    pub fn new() -> Self {
        Self {
            client: reqwest::Client::new(),
            method: Method::GET,
            body: None,
            headers: HeaderMap::new(),
            chaos: ChaosEngine::default(),
        }
    }

    pub fn with_client(mut self, client: reqwest::Client) -> Self {
        self.client = client;
        self
    }

    pub fn with_method(mut self, method: Method) -> Self {
        self.method = method;
        self
    }

    pub fn with_body(mut self, body: Option<Bytes>) -> Self {
        self.body = body;
        self
    }

    /// Record the client's default headers so override requests can preserve
    /// configured content types while still replacing same-name values.
    pub fn with_headers(mut self, headers: HeaderMap) -> Self {
        self.headers = headers;
        self
    }

    pub fn with_chaos(mut self, chaos: ChaosEngine) -> Self {
        self.chaos = chaos;
        self
    }

    pub async fn prewarm(&self, url: &str) {
        let mut req = self.client.request(self.method.clone(), url);
        if let Some(ref b) = self.body {
            req = req.body(b.clone());
        }
        let _ = req.send().await;
    }
}

/// Worker-local cache of parsed target URLs.
///
/// HTTP runs can target multiple endpoints (the distributed executor
/// round-robins them), so the cache is keyed by the target string. Each worker
/// owns its session, so no locking is needed.
#[derive(Default)]
struct HttpSession {
    urls: HashMap<String, Url>,
}

impl HttpSession {
    fn resolve(&mut self, target: &str) -> Result<Url, String> {
        if let Some(url) = self.urls.get(target) {
            return Ok(url.clone());
        }
        let url = Url::parse(target).map_err(|e| e.to_string())?;
        self.urls.insert(target.to_string(), url.clone());
        Ok(url)
    }
}

#[async_trait]
impl WorkerSession for HttpSession {
    async fn shutdown(&mut self) {}

    fn as_any_mut(&mut self) -> &mut dyn std::any::Any {
        self
    }
}

/// Read the response body to EOF, counting the bytes actually received.
///
/// Draining is what returns the connection to the reqwest pool: dropping a
/// response with its body unread makes hyper discard the socket, silently
/// defeating keep-alive. On a mid-body error the bytes counted so far are
/// returned alongside the error so the metric still accounts for them.
async fn drain_body(response: reqwest::Response) -> (u64, Option<reqwest::Error>) {
    let mut stream = response.bytes_stream();
    let mut total_bytes = 0u64;
    while let Some(chunk) = stream.next().await {
        match chunk {
            Ok(chunk) => total_bytes += chunk.len() as u64,
            Err(e) => return (total_bytes, Some(e)),
        }
    }
    (total_bytes, None)
}

#[async_trait]
impl ProtocolEngine for HttpEngine {
    /// Stateless fallback: callers without a worker session pay one parse per
    /// iteration. The orchestrator (and distributed VUs) use
    /// [`HttpEngine::execute_iteration_with_context`], which caches parsed URLs
    /// per worker.
    async fn execute_iteration(&self, target_url: &str) -> RequestMetric {
        let req_start = Instant::now();
        let parsed_url = match Url::parse(target_url) {
            Ok(url) => url,
            Err(e) => {
                tracing::error!(error = %e, "failed to parse URL");
                return RequestMetric::error(req_start.elapsed().as_micros(), None);
            }
        };
        self.execute_with_url(req_start, parsed_url).await
    }

    async fn create_worker_context(&self) -> Option<Box<dyn WorkerSession>> {
        Some(Box::new(HttpSession::default()))
    }

    async fn execute_iteration_with_context(
        &self,
        target_url: &str,
        ctx: &mut dyn WorkerSession,
    ) -> RequestMetric {
        let req_start = Instant::now();
        let Some(session) = ctx.as_any_mut().downcast_mut::<HttpSession>() else {
            return self.execute_iteration(target_url).await;
        };
        match session.resolve(target_url) {
            Ok(url) => self.execute_with_url(req_start, url).await,
            Err(e) => {
                tracing::error!(error = %e, "failed to parse URL");
                RequestMetric::error(req_start.elapsed().as_micros(), None)
            }
        }
    }

    async fn execute_iteration_with_overrides(
        &self,
        target_url: &str,
        ctx: &mut dyn WorkerSession,
        overrides: &RequestOverrides,
    ) -> RequestMetric {
        let req_start = Instant::now();
        let target = overrides.url.as_deref().unwrap_or(target_url);
        let Some(session) = ctx.as_any_mut().downcast_mut::<HttpSession>() else {
            return self
                .execute_iteration_overridden(target_url, overrides)
                .await;
        };
        match session.resolve(target) {
            Ok(url) => self.execute_with_overrides(req_start, url, overrides).await,
            Err(e) => {
                tracing::error!(error = %e, "failed to parse URL");
                RequestMetric::error(req_start.elapsed().as_micros(), None)
            }
        }
    }

    async fn execute_iteration_overridden(
        &self,
        target_url: &str,
        overrides: &RequestOverrides,
    ) -> RequestMetric {
        let req_start = Instant::now();
        let target = overrides.url.as_deref().unwrap_or(target_url);
        let parsed_url = match Url::parse(target) {
            Ok(url) => url,
            Err(e) => {
                tracing::error!(error = %e, "failed to parse URL");
                return RequestMetric::error(req_start.elapsed().as_micros(), None);
            }
        };
        self.execute_with_overrides(req_start, parsed_url, overrides)
            .await
    }
}

impl HttpEngine {
    /// Execute one iteration against an already-parsed URL.
    ///
    /// reqwest requires an owned `Url` per request, so the cached value is
    /// cloned once here; the expensive parse is not repeated.
    async fn execute_with_url(&self, req_start: Instant, url: Url) -> RequestMetric {
        self.execute_with_request(
            req_start,
            url,
            &self.method,
            self.body.as_ref(),
            false,
            &HeaderMap::new(),
        )
        .await
    }

    async fn execute_with_overrides(
        &self,
        req_start: Instant,
        url: Url,
        overrides: &RequestOverrides,
    ) -> RequestMetric {
        let method = overrides.method.as_ref().unwrap_or(&self.method);
        let (body, is_form) = match (&overrides.form, &overrides.body) {
            (Some(form), _) => (Some(form), true),
            (None, Some(body)) => (Some(body), false),
            (None, None) => (self.body.as_ref(), false),
        };

        self.execute_with_request(req_start, url, method, body, is_form, &overrides.headers)
            .await
    }

    #[allow(clippy::too_many_arguments)]
    async fn execute_with_request(
        &self,
        req_start: Instant,
        url: Url,
        method: &Method,
        body: Option<&Bytes>,
        is_form: bool,
        overrides: &HeaderMap,
    ) -> RequestMetric {
        let base_request = |url: Url| {
            let mut headers = overrides.clone();
            if is_form {
                apply_form_content_type(&mut headers);
            } else if body.is_some()
                && !self.headers.contains_key(CONTENT_TYPE)
                && !headers.contains_key(CONTENT_TYPE)
            {
                headers.insert(CONTENT_TYPE, HeaderValue::from_static("application/json"));
            }

            let mut req = self.client.request(method.clone(), url);
            if let Some(body) = body {
                req = req.body(body.clone());
            }
            if !headers.is_empty() {
                req = req.headers(headers);
            }
            req
        };

        let chaos_fault = self.chaos.select_fault();
        let request = match chaos_fault {
            Some(ChaosFault::LatencySpike { duration_ms }) => {
                tracing::trace!(duration_ms, "chaos: latency spike injected");
                tokio::time::sleep(Duration::from_millis(duration_ms)).await;
                base_request(url)
            }
            Some(ChaosFault::CorruptedPayload) => {
                tracing::trace!("chaos: corrupted payload injected");
                base_request(url)
                    .header(CHAOS_HEADER, "corrupted-payload")
                    .body(CORRUPTED_BODY)
            }
            Some(ChaosFault::MetadataCorruption) => {
                tracing::trace!("chaos: metadata corruption injected");
                base_request(url).header(CHAOS_HEADER, BAD_HEADER_VALUE)
            }
            Some(ChaosFault::ConnectionDrop) => {
                tracing::trace!("chaos: connection drop injected");
                base_request(url).timeout(Duration::from_nanos(1))
            }
            None => base_request(url),
        };

        let metric = match request.send().await {
            Ok(response) => {
                let status_code = response.status().as_u16();
                let (bytes_received, body_error) = drain_body(response).await;
                if let Some(ref e) = body_error {
                    tracing::debug!(error = %e, bytes_received, "response body read failed");
                    // A truncated body is a failed request: report status 0
                    // with the bytes actually transferred before the failure.
                    RequestMetric::builder(req_start.elapsed().as_micros(), chaos_fault)
                        .status(0)
                        .bytes(bytes_received)
                        .build()
                } else {
                    RequestMetric::builder(req_start.elapsed().as_micros(), chaos_fault)
                        .status(status_code)
                        .bytes(bytes_received)
                        .build()
                }
            }
            Err(e) => {
                tracing::debug!(error = %e, "request failed");
                RequestMetric::error(req_start.elapsed().as_micros(), chaos_fault)
            }
        };

        if tracing::enabled!(tracing::Level::TRACE) {
            tracing::trace!(
                status = metric.status_code,
                latency_us = metric.latency_micros,
                "request completed"
            );
        }

        // reqwest handles DNS and connection pooling internally;
        // dns_resolution_us and is_socket_reused are not extractable
        // without hyper-level access. Fully draining the body (drain_body)
        // is what lets hyper return the socket to the keep-alive pool.
        metric
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    use super::*;

    /// Raw local HTTP server. Accepts connections, counts them, and serves a
    /// per-mode response. Reads each request fully (so the close is a clean
    /// FIN, not an RST).
    ///
    /// - `"chunked"`: `Transfer-Encoding: chunked`, body `hello`, then close
    ///   (no Content-Length at all).
    /// - `"short_body"`: `Content-Length: 100` with only `abc` sent, then
    ///   close -- hyper reports a premature-close error after 3 bytes.
    /// - `"keep_alive"`: `Content-Length: 10` + `Connection: keep-alive`,
    ///   body `hello` sent immediately and `world` after a 100ms delay, then
    ///   loops reading further requests on the same socket (until the client
    ///   closes). The split body makes reuse meaningful: a client that drops
    ///   the response unread sees an incomplete message and must reconnect,
    ///   while a client that drains the body gets the pooled socket back.
    async fn spawn_raw_http_server(mode: &'static str) -> (String, Arc<AtomicUsize>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let accepts = Arc::new(AtomicUsize::new(0));
        let counter = Arc::clone(&accepts);

        tokio::spawn(async move {
            loop {
                let Ok((mut socket, _)) = listener.accept().await else {
                    break;
                };
                counter.fetch_add(1, Ordering::Relaxed);

                tokio::spawn(async move {
                    loop {
                        // Drain one request's headers so the later close is
                        // a clean FIN (GET carries no body).
                        let mut buf = [0u8; 4096];
                        let mut seen = 0usize;
                        while !buf[..seen].windows(4).any(|w| w == b"\r\n\r\n") {
                            if seen == buf.len() {
                                break;
                            }
                            match socket.read(&mut buf[seen..]).await {
                                Ok(0) | Err(_) => return,
                                Ok(n) => seen += n,
                            }
                        }

                        let response = match mode {
                            "chunked" => "HTTP/1.1 200 OK\r\n\
                                Transfer-Encoding: chunked\r\n\r\n\
                                5\r\nhello\r\n0\r\n\r\n"
                                .to_string(),
                            "short_body" => {
                                "HTTP/1.1 200 OK\r\nContent-Length: 100\r\n\r\nabc".to_string()
                            }
                            _ => "HTTP/1.1 200 OK\r\nContent-Length: 10\r\n\
                                Connection: keep-alive\r\n\r\nhello"
                                .to_string(),
                        };
                        if socket.write_all(response.as_bytes()).await.is_err() {
                            return;
                        }
                        let _ = socket.flush().await;

                        if mode != "keep_alive" {
                            // One response per connection, then a clean FIN.
                            return;
                        }

                        // Finish the split body, then serve the next request
                        // on this socket.
                        tokio::time::sleep(Duration::from_millis(100)).await;
                        if socket.write_all(b"world").await.is_err() {
                            return;
                        }
                        let _ = socket.flush().await;
                    }
                });
            }
        });

        (format!("http://{addr}"), accepts)
    }

    #[tokio::test]
    async fn chunked_response_bytes_are_counted_without_content_length() {
        let (url, _accepts) = spawn_raw_http_server("chunked").await;
        let engine = HttpEngine::new();

        let metric = engine.execute_iteration(&url).await;

        assert_eq!(metric.status_code, 200);
        assert_eq!(
            metric.bytes_received, 5,
            "bytes must come from the streamed body, not a header guess"
        );
    }

    #[tokio::test]
    async fn keep_alive_reuses_the_connection_across_iterations() {
        let (url, accepts) = spawn_raw_http_server("keep_alive").await;
        let engine = HttpEngine::new();

        let first = engine.execute_iteration(&url).await;
        let second = engine.execute_iteration(&url).await;

        assert_eq!(first.status_code, 200);
        assert_eq!(first.bytes_received, 10);
        assert_eq!(second.status_code, 200);
        assert_eq!(second.bytes_received, 10);
        assert_eq!(
            accepts.load(Ordering::Relaxed),
            1,
            "the second iteration must reuse the pooled socket"
        );
    }

    #[tokio::test]
    async fn premature_body_close_is_status_zero_with_partial_bytes() {
        let (url, _accepts) = spawn_raw_http_server("short_body").await;
        let engine = HttpEngine::new();

        let metric = engine.execute_iteration(&url).await;

        assert_eq!(metric.status_code, 0);
        assert_eq!(
            metric.bytes_received, 3,
            "bytes received before the premature close must be kept"
        );
    }

    #[tokio::test]
    async fn worker_session_caches_parsed_urls_and_handles_multiple_targets() {
        let (url_a, accepts_a) = spawn_raw_http_server("keep_alive").await;
        let (url_b, accepts_b) = spawn_raw_http_server("keep_alive").await;
        let engine = HttpEngine::new();
        let mut ctx = engine.create_worker_context().await.unwrap();

        // Interleave both targets through one worker session: each URL is
        // parsed on first sight and reused thereafter.
        for url in [&url_a, &url_b, &url_a, &url_b] {
            let metric = engine
                .execute_iteration_with_context(url, ctx.as_mut())
                .await;
            assert_eq!(metric.status_code, 200, "request to {url} failed");
            assert_eq!(metric.bytes_received, 10);
        }

        assert_eq!(
            accepts_a.load(Ordering::Relaxed),
            1,
            "server A must reuse a single pooled socket"
        );
        assert_eq!(
            accepts_b.load(Ordering::Relaxed),
            1,
            "server B must reuse a single pooled socket"
        );
    }
}
