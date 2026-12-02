//! The network channel.

use std::future::Future;
use std::pin::Pin;
use std::task::{Context, Poll};
use std::time::Duration;

use tonic::body::Body;
use tonic::codegen::{http, Service, StdError};
use tonic::transport::{Channel, ClientTlsConfig, Endpoint};

use super::error::{Error, NotGrpc, Result};

/// A gRPC channel that tells an answer of the service from an answer of something in between.
///
/// tonic has no retries, no hedging and no service config, and it does not follow redirects. So nothing below this crate can send a
/// call a second time.
#[derive(Clone)]
pub(crate) struct Checked(Channel);

impl Checked {
    /// Opens nothing yet. The connection is made by the first call.
    pub(crate) fn new(secure: bool, target: &str) -> Result<Self> {
        let wrong = |e| Error::InvalidArgument(format!("grpc_server: {e}"));
        let scheme = if secure { "https" } else { "http" };
        let mut endpoint = Endpoint::from_shared(format!("{scheme}://{target}"))
            .map_err(wrong)?
            .connect_timeout(Duration::from_secs(20))
            .tcp_nodelay(true)
            .tcp_keepalive(Some(Duration::from_secs(30)))
            // A dead link is noticed after 20 + 10 seconds. Only while a call is open: servers refuse pings on idle connections.
            .http2_keep_alive_interval(Duration::from_secs(20))
            .keep_alive_timeout(Duration::from_secs(10))
            .keep_alive_while_idle(false);
        if secure {
            let tls = ClientTlsConfig::new().with_webpki_roots();
            endpoint = endpoint.tls_config(tls).map_err(wrong)?;
        }
        Ok(Checked(endpoint.connect_lazy()))
    }
}

impl Service<http::Request<Body>> for Checked {
    type Response = http::Response<Body>;
    type Error = StdError;
    type Future = Pin<Box<dyn Future<Output = Result<Self::Response, StdError>> + Send>>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), StdError>> {
        self.0.poll_ready(cx).map_err(Into::into)
    }

    fn call(&mut self, request: http::Request<Body>) -> Self::Future {
        let answer = self.0.call(request);
        Box::pin(async move {
            let answer = answer.await?;
            let is = |name, wanted: fn(&str) -> bool| {
                let value = answer.headers().get(name);
                value.is_some_and(|v| v.to_str().is_ok_and(wanted))
            };
            let grpc = is("content-type", |v| v.starts_with("application/grpc"));
            let plain = !answer.headers().contains_key("grpc-encoding")
                || is("grpc-encoding", |v| v == "identity");
            if answer.status() == 200 && grpc && plain {
                return Ok(answer);
            }
            let http_status = answer.status().as_u16();
            Err(NotGrpc { http_status }.into())
        })
    }
}
