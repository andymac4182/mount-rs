//! Mount-free branch access through the same catalog and authorization as QUIC.

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use http_body_util::{BodyExt, Full, Limited};
use hyper::body::Incoming;
use hyper::header::{AUTHORIZATION, CACHE_CONTROL, CONTENT_TYPE};
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper::{Method, Request, Response, StatusCode};
use hyper_util::rt::TokioIo;
use rustls::pki_types::{CertificateDer, PrivateKeyDer};
use serde_json::{Value, json};
use tokio::net::TcpListener;
use tokio::sync::oneshot;
use tokio::task::{JoinHandle, JoinSet};
use tokio_rustls::TlsAcceptor;

use crate::branches::BranchCommand;
use crate::dispatch::DriveDispatcher;
use crate::server::Authenticator;

const REQUEST_LIMIT: usize = 4 * 1024 * 1024;
const CONNECTION_LIMIT: usize = 32;
const CONNECTION_TIMEOUT: Duration = Duration::from_secs(30);

pub struct BranchHttpsServer {
    address: SocketAddr,
    stop: Option<oneshot::Sender<()>>,
    task: JoinHandle<()>,
}

impl BranchHttpsServer {
    pub async fn bind(
        address: SocketAddr,
        certs: Vec<CertificateDer<'static>>,
        key: PrivateKeyDer<'static>,
        dispatcher: Arc<DriveDispatcher>,
        authenticator: Arc<dyn Authenticator>,
    ) -> Result<Self, Box<dyn std::error::Error + Send + Sync>> {
        let mut config =
            rustls::ServerConfig::builder_with_provider(Arc::new(mount_rs_core::aws_lc_provider()))
                .with_safe_default_protocol_versions()?
                .with_no_client_auth()
                .with_single_cert(certs, key)?;
        config.alpn_protocols = vec![b"http/1.1".to_vec()];
        let acceptor = TlsAcceptor::from(Arc::new(config));
        let listener = TcpListener::bind(address).await?;
        let address = listener.local_addr()?;
        let (stop, mut stopped) = oneshot::channel();
        let task = tokio::spawn(async move {
            let mut connections = JoinSet::new();
            loop {
                tokio::select! {
                    _ = &mut stopped => break,
                    Some(_) = connections.join_next(), if !connections.is_empty() => {},
                    accepted = listener.accept(), if connections.len() < CONNECTION_LIMIT => {
                        let Ok((socket, _)) = accepted else { break };
                        let (tls, dispatcher, authenticator) =
                            (acceptor.clone(), dispatcher.clone(), authenticator.clone());
                        connections.spawn(async move {
                            let _ = tokio::time::timeout(CONNECTION_TIMEOUT, async {
                                let socket = tls.accept(socket).await?;
                                let handler = service_fn(|request| {
                                    handle(request, dispatcher.as_ref(), authenticator.as_ref())
                                });
                                let _ = http1::Builder::new()
                                    .keep_alive(false)
                                    .serve_connection(TokioIo::new(socket), handler)
                                    .await;
                                Ok::<_, std::io::Error>(())
                            })
                            .await;
                        });
                    }
                }
            }
            drop(listener);
            while connections.join_next().await.is_some() {}
        });
        Ok(Self {
            address,
            stop: Some(stop),
            task,
        })
    }

    pub fn local_addr(&self) -> SocketAddr {
        self.address
    }

    pub async fn close(mut self) {
        if let Some(stop) = self.stop.take() {
            let _ = stop.send(());
        }
        let _ = (&mut self.task).await;
    }
}

impl Drop for BranchHttpsServer {
    fn drop(&mut self) {
        self.task.abort();
    }
}

fn response(status: StatusCode, body: Value) -> Response<Full<Bytes>> {
    let mut response = Response::new(Full::new(Bytes::from(body.to_string())));
    *response.status_mut() = status;
    let headers = response.headers_mut();
    headers.insert(CONTENT_TYPE, "application/json".parse().unwrap());
    headers.insert(CACHE_CONTROL, "no-store".parse().unwrap());
    response
}

fn failure(status: StatusCode, code: &str) -> Response<Full<Bytes>> {
    let mut result = response(status, json!({"code":code}));
    if status == StatusCode::UNAUTHORIZED {
        result
            .headers_mut()
            .insert(hyper::header::WWW_AUTHENTICATE, "Bearer".parse().unwrap());
    }
    result
}

fn valid_id(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 64
        && value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || b"-_.".contains(&byte))
}

async fn handle(
    request: Request<Incoming>,
    dispatcher: &DriveDispatcher,
    authenticator: &dyn Authenticator,
) -> Result<Response<Full<Bytes>>, std::convert::Infallible> {
    let (parts, body) = request.into_parts();
    let mut path = parts.uri.path().split('/');
    let (Some(""), Some("v1"), Some("branches"), Some(partition), Some(control), None) = (
        path.next(),
        path.next(),
        path.next(),
        path.next(),
        path.next(),
        path.next(),
    ) else {
        return Ok(failure(StatusCode::NOT_FOUND, "ENOENT"));
    };
    if !valid_id(partition) || !valid_id(control) || parts.uri.query().is_some() {
        return Ok(failure(StatusCode::NOT_FOUND, "ENOENT"));
    }
    if parts.method != Method::POST {
        let mut result = failure(StatusCode::METHOD_NOT_ALLOWED, "EINVAL");
        result
            .headers_mut()
            .insert(hyper::header::ALLOW, "POST".parse().unwrap());
        return Ok(result);
    }
    let mut headers = parts.headers.get_all(AUTHORIZATION).iter();
    let bearer = headers
        .next()
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.split_once(' '))
        .filter(|(scheme, _)| scheme.eq_ignore_ascii_case("bearer"))
        .map(|(_, value)| value)
        .filter(|value| !value.is_empty() && value.len() <= 16 * 1024);
    let Some(bearer) = bearer.filter(|_| headers.next().is_none()) else {
        return Ok(failure(StatusCode::UNAUTHORIZED, "EACCES"));
    };
    let Ok(identity) = authenticator.authenticate(bearer, partition).await else {
        return Ok(failure(StatusCode::UNAUTHORIZED, "EACCES"));
    };
    if identity.partition_id != partition {
        return Ok(failure(StatusCode::FORBIDDEN, "EACCES"));
    }
    let Ok(data) = Limited::new(body, REQUEST_LIMIT).collect().await else {
        return Ok(failure(StatusCode::PAYLOAD_TOO_LARGE, "EFBIG"));
    };
    let Ok(command) = serde_json::from_slice::<BranchCommand>(&data.to_bytes()) else {
        return Ok(failure(StatusCode::BAD_REQUEST, "EINVAL"));
    };
    // Use revision-bound land for mount-free clients.
    if matches!(&command, BranchCommand::Land { .. }) {
        return Ok(failure(StatusCode::BAD_REQUEST, "EINVAL"));
    }
    let result = dispatcher.branch_http(&identity, control, command).await;
    Ok(match result {
        Ok(value) => response(StatusCode::OK, value),
        Err(error) => {
            let status = match error.code.as_str() {
                "EACCES" | "EPERM" | "EROFS" => StatusCode::FORBIDDEN,
                "ENOENT" => StatusCode::NOT_FOUND,
                "EAGAIN" | "EBUSY" | "EEXIST" | "ESTALE" => StatusCode::CONFLICT,
                "EFBIG" => StatusCode::PAYLOAD_TOO_LARGE,
                "EINVAL" | "EISDIR" | "ENOTDIR" | "EXDEV" => StatusCode::BAD_REQUEST,
                _ => StatusCode::INTERNAL_SERVER_ERROR,
            };
            failure(status, &error.code)
        }
    })
}
