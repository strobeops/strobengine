//! Per-iteration execution context and HTTP request overrides.
//!
//! These types form the boundary between the Python `on_iteration` callback and
//! the Rust worker loop. Context objects are passed to Python, while
//! [`RequestOverrides`] is the validated, Rust-native form consumed by the HTTP
//! engine. Callback invocation happens on Tokio's blocking pool so the async
//! runtime never parks a worker thread waiting for the GIL.

use bytes::Bytes;
use http::Method;
use http::header::{CONTENT_TYPE, HeaderMap, HeaderName, HeaderValue};
use pyo3::prelude::*;

/// Execution context passed to a Python `RequestOptions.on_iteration` callback.
#[pyclass(frozen)]
#[derive(Clone, Debug)]
pub struct IterationContext {
    /// Stable worker slot identifier.
    #[pyo3(get)]
    pub vu_id: u64,
    /// Zero-based iteration counter for this slot.
    #[pyo3(get)]
    pub iter: u64,
    /// Optional run/scenario label.
    #[pyo3(get)]
    pub scenario: Option<String>,
}

#[pymethods]
impl IterationContext {
    #[new]
    #[pyo3(signature = (vu_id, iter, scenario=None))]
    fn new(vu_id: u64, iter: u64, scenario: Option<String>) -> Self {
        Self {
            vu_id,
            iter,
            scenario,
        }
    }
}

/// HTTP request overrides returned by `on_iteration`.
///
/// Every field is optional. `None` leaves the corresponding part of the
/// statically configured request unchanged.
#[pyclass(frozen)]
#[derive(Clone, Debug, Default)]
pub struct HttpOverrides {
    #[pyo3(get)]
    pub url: Option<String>,
    #[pyo3(get)]
    pub method: Option<String>,
    #[pyo3(get)]
    pub headers: Option<Vec<(String, String)>>,
    #[pyo3(get)]
    pub body: Option<String>,
    #[pyo3(get)]
    pub form: Option<Vec<(String, String)>>,
}

#[pymethods]
impl HttpOverrides {
    #[new]
    #[pyo3(signature = (url=None, method=None, headers=None, body=None, form=None))]
    fn new(
        url: Option<String>,
        method: Option<String>,
        headers: Option<Vec<(String, String)>>,
        body: Option<String>,
        form: Option<Vec<(String, String)>>,
    ) -> Self {
        Self {
            url,
            method,
            headers,
            body,
            form,
        }
    }
}

/// Validated overrides ready to be applied by the HTTP engine.
#[derive(Clone, Debug, Default)]
pub struct RequestOverrides {
    pub url: Option<String>,
    pub method: Option<Method>,
    pub headers: HeaderMap,
    pub body: Option<Bytes>,
    /// URL-encoded form body. Takes precedence over `body` when present.
    pub form: Option<Bytes>,
}

impl HttpOverrides {
    /// Validate Python-provided overrides and convert them into the native form.
    ///
    /// Errors are returned as strings so callback failures can be reported with
    /// a stable, user-facing abort reason.
    pub fn normalize(&self) -> Result<RequestOverrides, String> {
        let url = match self.url.as_deref() {
            Some(raw) => {
                let parsed = reqwest::Url::parse(raw)
                    .map_err(|e| format!("invalid override URL '{raw}': {e}"))?;
                if parsed.scheme() != "http" && parsed.scheme() != "https" {
                    return Err(format!(
                        "override URL must use http:// or https://, got '{}'",
                        parsed.scheme()
                    ));
                }
                Some(raw.to_string())
            }
            None => None,
        };

        let method = match self.method.as_deref() {
            Some(raw) => Some(
                raw.to_uppercase()
                    .parse::<Method>()
                    .map_err(|_| format!("invalid override HTTP method '{raw}'"))?,
            ),
            None => None,
        };

        let mut headers = HeaderMap::new();
        if let Some(pairs) = &self.headers {
            for (key, value) in pairs {
                let name = HeaderName::from_bytes(key.as_bytes())
                    .map_err(|e| format!("invalid override header name '{key}': {e}"))?;
                let value = HeaderValue::from_str(value)
                    .map_err(|e| format!("invalid override header value for '{key}': {e}"))?;
                // Request-specific headers replace same-name client defaults.
                headers.insert(name, value);
            }
        }

        let body = self
            .body
            .as_deref()
            .map(|body| Bytes::copy_from_slice(body.as_bytes()));
        let form = self.form.as_deref().map(encode_form);

        Ok(RequestOverrides {
            url,
            method,
            headers,
            body,
            form,
        })
    }
}

fn encode_form(pairs: &[(String, String)]) -> Bytes {
    let encoded: String = pairs
        .iter()
        .map(|(key, value)| {
            format!(
                "{}={}",
                urlencoding::encode(key),
                urlencoding::encode(value)
            )
        })
        .collect::<Vec<_>>()
        .join("&");
    Bytes::from(encoded)
}

/// Python callback wrapper invoked once per iteration.
pub struct IterationCallback {
    func: Py<PyAny>,
}

impl IterationCallback {
    pub fn new(func: Py<PyAny>) -> Self {
        Self { func }
    }

    /// Invoke the callback and normalize its result.
    ///
    /// Returns `Ok(None)` when the callback returns `None`, otherwise the
    /// validated overrides. Any Python exception, wrong return type, or
    /// invalid override becomes an `Err` reason that aborts the run.
    pub fn call(&self, context: IterationContext) -> Result<Option<RequestOverrides>, String> {
        Python::attach(|py| {
            let context =
                Py::new(py, context).map_err(|e| format!("context creation failed: {e}"))?;
            let result = self
                .func
                .bind(py)
                .call1((context,))
                .map_err(|err| format_python_error(py, &err))?;

            if result.is_none() {
                return Ok(None);
            }

            let overrides = result.cast::<HttpOverrides>().map_err(|_| {
                let type_name = result
                    .get_type()
                    .name()
                    .map(|name| name.to_string())
                    .unwrap_or_else(|_| "unknown".to_string());
                format!("on_iteration must return HttpOverrides or None, got {type_name}")
            })?;

            overrides
                .get()
                .normalize()
                .map(Some)
                .map_err(|reason| format!("invalid HttpOverrides: {reason}"))
        })
    }
}

fn format_python_error(py: Python<'_>, err: &PyErr) -> String {
    let type_name = err
        .get_type(py)
        .name()
        .map(|name| name.to_string())
        .unwrap_or_else(|_| "Exception".to_string());
    format!("{type_name}: {err}")
}

/// Insert the form content type when the override does not provide one.
pub fn apply_form_content_type(headers: &mut HeaderMap) {
    if !headers.contains_key(CONTENT_TYPE) {
        headers.insert(
            CONTENT_TYPE,
            HeaderValue::from_static("application/x-www-form-urlencoded"),
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn overrides() -> HttpOverrides {
        HttpOverrides::default()
    }

    #[test]
    fn normalize_accepts_http_and_https_urls() {
        for url in ["http://127.0.0.1:8080/a", "https://example.test/b"] {
            let mut raw = overrides();
            raw.url = Some(url.to_string());
            let normalized = raw.normalize().expect("valid URL");
            assert_eq!(normalized.url.as_deref(), Some(url));
        }
    }

    #[test]
    fn normalize_rejects_non_http_urls() {
        let mut raw = overrides();
        raw.url = Some("ws://127.0.0.1:8080/socket".to_string());
        let err = raw.normalize().expect_err("websocket URL must be rejected");
        assert!(err.contains("http:// or https://"));
    }

    #[test]
    fn normalize_rejects_invalid_methods() {
        let mut raw = overrides();
        raw.method = Some("GET POST".to_string());
        let err = raw
            .normalize()
            .expect_err("invalid method must be rejected");
        assert!(err.contains("invalid override HTTP method"));
    }

    #[test]
    fn normalize_rejects_invalid_headers() {
        let mut raw = overrides();
        raw.headers = Some(vec![("bad header".to_string(), "value".to_string())]);
        let err = raw
            .normalize()
            .expect_err("invalid header must be rejected");
        assert!(err.contains("invalid override header name"));
    }

    #[test]
    fn normalize_encodes_forms_and_keeps_duplicate_names_last() {
        let mut raw = overrides();
        raw.form = Some(vec![
            ("a b".to_string(), "c&d".to_string()),
            ("empty".to_string(), String::new()),
        ]);
        raw.headers = Some(vec![
            ("X-Test".to_string(), "one".to_string()),
            ("X-Test".to_string(), "two".to_string()),
        ]);

        let normalized = raw.normalize().expect("valid overrides");
        assert_eq!(
            normalized.form.as_deref(),
            Some(b"a%20b=c%26d&empty=".as_slice())
        );
        assert_eq!(
            normalized
                .headers
                .get("X-Test")
                .and_then(|v| v.to_str().ok()),
            Some("two")
        );
    }

    #[test]
    fn form_content_type_is_only_added_when_missing() {
        let mut headers = HeaderMap::new();
        apply_form_content_type(&mut headers);
        assert_eq!(
            headers.get(CONTENT_TYPE).and_then(|v| v.to_str().ok()),
            Some("application/x-www-form-urlencoded")
        );

        let mut headers = HeaderMap::new();
        headers.insert(CONTENT_TYPE, HeaderValue::from_static("text/plain"));
        apply_form_content_type(&mut headers);
        assert_eq!(
            headers.get(CONTENT_TYPE).and_then(|v| v.to_str().ok()),
            Some("text/plain")
        );
    }
}
