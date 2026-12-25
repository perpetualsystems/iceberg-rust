// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

//! HTTP client options for OpenDAL storage.

use std::sync::Arc;

use http::header::ACCEPT_ENCODING;
use http::{HeaderValue, Request, Response};
use iceberg::{Error, ErrorKind, Result};
use once_cell::sync::OnceCell;
use opendal::raw::{Operation, ServiceOperation};
use opendal::{Buffer, HttpBody, HttpTransport, HttpTransporter, Operator};
use opendal_http_transport_reqwest::ReqwestTransport;
use serde::{Deserialize, Serialize};

static DEFAULT_GCS_TRANSPORT: OnceCell<HttpTransporter> = OnceCell::new();

/// Adds `Accept-Encoding: gzip` only to GCS object media reads. GCS otherwise
/// applies decompressive transcoding to objects stored with `Content-Encoding:
/// gzip`, removing the length headers that OpenDAL 0.59 requires and making
/// ranged and whole-file reads inconsistent with object metadata.
#[derive(Clone, Debug)]
struct GcsObjectReadTransport<T> {
    inner: T,
}

impl<T: HttpTransport> HttpTransport for GcsObjectReadTransport<T> {
    async fn fetch(&self, mut req: Request<Buffer>) -> opendal::Result<Response<HttpBody>> {
        let is_object_read = req.extensions().get::<Operation>() == Some(&Operation::Read)
            && req
                .extensions()
                .get::<ServiceOperation>()
                .is_some_and(|operation| operation.0 == "GetObject");
        if is_object_read {
            req.headers_mut()
                .insert(ACCEPT_ENCODING, HeaderValue::from_static("gzip"));
        }
        self.inner.fetch(req).await
    }
}

// Response decompression is disabled because object reads must return the
// stored bytes that correspond to object metadata and range offsets. The
// explicit gzip negotiation above prevents GCS from transcoding instead.
fn gcs_transport(pool_max_idle_per_host: Option<usize>) -> Result<HttpTransporter> {
    let mut builder = reqwest::Client::builder()
        .no_gzip()
        .no_brotli()
        .no_zstd()
        .no_deflate();
    if let Some(max) = pool_max_idle_per_host {
        builder = builder.pool_max_idle_per_host(max);
    }
    let client = builder.build().map_err(|err| {
        Error::new(ErrorKind::Unexpected, "Failed to build storage HTTP client").with_source(err)
    })?;
    Ok(HttpTransporter::new(GcsObjectReadTransport {
        inner: ReqwestTransport::new(client),
    }))
}

fn with_http_transport(operator: Operator, transport: HttpTransporter) -> Operator {
    let context = operator.context().clone().with_http_transport(transport);
    operator.with_context(context)
}

pub(crate) fn apply_gcs_transport(operator: Operator) -> Result<Operator> {
    let transport = DEFAULT_GCS_TRANSPORT.get_or_try_init(|| gcs_transport(None))?;
    Ok(with_http_transport(operator, transport.clone()))
}

/// HTTP client options for OpenDAL storage.
///
/// Clones share one lazily initialized connection pool across factories,
/// storages, and operators. Serialization preserves the settings and omits the
/// runtime client; deserialization creates a fresh pool on first use.
/// Defaults use OpenDAL's existing HTTP transport.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct ClientOptions {
    pool_max_idle_per_host: Option<usize>,
    #[serde(skip)]
    client: Arc<OnceCell<HttpTransporter>>,
    #[serde(skip)]
    gcs_client: Arc<OnceCell<HttpTransporter>>,
}

impl ClientOptions {
    /// Limit idle connections retained per host. Zero disables idle pooling.
    /// Active requests are not limited.
    #[must_use]
    pub fn with_pool_max_idle_per_host(mut self, max: usize) -> Self {
        self.pool_max_idle_per_host = Some(max);
        // Changing settings must not reuse a client built with the old settings.
        self.client = Arc::default();
        self.gcs_client = Arc::default();
        self
    }

    pub(crate) fn apply(&self, operator: Operator) -> Result<Operator> {
        if operator.info().scheme() == "gcs" {
            let transport = self
                .gcs_client
                .get_or_try_init(|| gcs_transport(self.pool_max_idle_per_host))?;
            return Ok(with_http_transport(operator, transport.clone()));
        }

        let Some(max) = self.pool_max_idle_per_host else {
            return Ok(operator);
        };
        let client = self.client.get_or_try_init(|| {
            let client = reqwest::Client::builder()
                .pool_max_idle_per_host(max)
                .build()
                .map_err(|err| {
                    Error::new(ErrorKind::Unexpected, "Failed to build storage HTTP client")
                        .with_source(err)
                })?;
            Ok::<_, Error>(HttpTransporter::new(ReqwestTransport::new(client)))
        })?;
        Ok(with_http_transport(operator, client.clone()))
    }
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Mutex};

    use futures::stream;
    use http::StatusCode;

    use super::*;

    #[derive(Clone, Debug)]
    struct CaptureTransport {
        headers: Arc<Mutex<Option<http::HeaderMap>>>,
    }

    impl HttpTransport for CaptureTransport {
        async fn fetch(&self, req: Request<Buffer>) -> opendal::Result<Response<HttpBody>> {
            *self.headers.lock().expect("capture lock poisoned") = Some(req.headers().clone());
            let body = HttpBody::new(stream::empty::<opendal::Result<Buffer>>(), None);
            Ok(Response::builder()
                .status(StatusCode::OK)
                .body(body)
                .expect("response must build"))
        }
    }

    async fn captured_headers(
        operation: Operation,
        service_operation: &'static str,
    ) -> http::HeaderMap {
        let capture = CaptureTransport {
            headers: Arc::default(),
        };
        let transport = GcsObjectReadTransport {
            inner: capture.clone(),
        };
        let req =
            Request::get("https://storage.googleapis.com/storage/v1/b/bucket/o/object?alt=media")
                .extension(operation)
                .extension(ServiceOperation(service_operation))
                .body(Buffer::new())
                .expect("request must build");
        transport
            .fetch(req)
            .await
            .expect("capture fetch must succeed");
        capture
            .headers
            .lock()
            .expect("capture lock poisoned")
            .clone()
            .expect("request must be captured")
    }

    #[tokio::test]
    async fn gcs_object_read_accepts_gzip() {
        let headers = captured_headers(Operation::Read, "GetObject").await;
        assert_eq!(headers[ACCEPT_ENCODING], "gzip");
    }

    #[tokio::test]
    async fn non_object_read_does_not_accept_gzip() {
        let headers = captured_headers(Operation::Stat, "GetObject").await;
        assert!(!headers.contains_key(ACCEPT_ENCODING));

        let headers = captured_headers(Operation::Read, "ListObjects").await;
        assert!(!headers.contains_key(ACCEPT_ENCODING));
    }
}
