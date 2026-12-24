//! HTTP load: virtual users that connect to the target and send single requests.
//!
//! On Linux, sockets run on io_uring (see [`crate::uring`]) unless the kernel does not allow it;
//! elsewhere, and as the fallback, they run on tokio's readiness-based sockets.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use bytes::Bytes;
use gumo::User;
use http::uri::{Authority, PathAndQuery, Scheme};
use http::{HeaderValue, Request, Uri, Version, header};
use http_body_util::{BodyExt, Full};
use hyper::client::conn::{http1, http2};
use hyper_util::rt::{TokioExecutor, TokioIo};
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::net::TcpStream;
use tokio::sync::Mutex;
use tokio_rustls::TlsConnector;
use tokio_rustls::rustls::pki_types::ServerName;
use tokio_rustls::rustls::{ClientConfig, RootCertStore};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Protocol {
    Http1,
    Http2,
}

/// Where requests go, parsed once from the configured target address.
pub struct Target {
    address: String,
    protocol: Protocol,
    scheme: Scheme,
    authority: Authority,
    host: String,
    port: u16,
    base_path: String,
    tls: Option<TlsConnector>,
}

impl Target {
    /// Panics if `target` is not an http or https URL.
    pub fn new(target: &str, protocol: Protocol) -> Self {
        let uri: Uri = target
            .parse()
            .unwrap_or_else(|e| panic!("gumo: invalid target address {target:?}: {e}"));
        let scheme = uri.scheme().cloned().unwrap_or(Scheme::HTTP);
        let authority = uri
            .authority()
            .cloned()
            .unwrap_or_else(|| panic!("gumo: target address {target:?} has no host"));
        let https = if scheme == Scheme::HTTPS {
            true
        } else if scheme == Scheme::HTTP {
            false
        } else {
            panic!("gumo: target address {target:?} is neither http nor https");
        };
        let host = authority
            .host()
            .trim_start_matches('[')
            .trim_end_matches(']')
            .to_string();
        let port = authority.port_u16().unwrap_or(if https { 443 } else { 80 });
        let tls = https.then(|| {
            let mut roots = RootCertStore::empty();
            roots.add_parsable_certificates(rustls_native_certs::load_native_certs().certs);
            let mut config = ClientConfig::builder()
                .with_root_certificates(roots)
                .with_no_client_auth();
            config.alpn_protocols = vec![match protocol {
                Protocol::Http1 => b"http/1.1".to_vec(),
                Protocol::Http2 => b"h2".to_vec(),
            }];
            TlsConnector::from(Arc::new(config))
        });
        Target {
            address: target.to_string(),
            protocol,
            scheme,
            authority,
            host,
            port,
            base_path: uri.path().trim_end_matches('/').to_string(),
            tls,
        }
    }

    /// Points a request built against a path (`/hello?x=1`) at the target.
    pub fn prepare(&self, request: Request<impl Into<Bytes>>) -> Request<Full<Bytes>> {
        let (mut parts, body) = request.into_parts();
        let path = parts.uri.path_and_query().map_or("/", PathAndQuery::as_str);
        let path: PathAndQuery = format!("{}{path}", self.base_path)
            .parse()
            .unwrap_or_else(|e| panic!("gumo: invalid request path {path:?}: {e}"));
        match self.protocol {
            Protocol::Http1 => {
                parts.version = Version::HTTP_11;
                parts.uri = Uri::from(path);
                parts.headers.entry(header::HOST).or_insert_with(|| {
                    HeaderValue::from_str(self.authority.as_str())
                        .expect("gumo: target authority is a valid header")
                });
            }
            Protocol::Http2 => {
                parts.version = Version::HTTP_2;
                parts.uri = Uri::builder()
                    .scheme(self.scheme.clone())
                    .authority(self.authority.clone())
                    .path_and_query(path)
                    .build()
                    .expect("gumo: cannot build the request URI");
                // HTTP/2 carries the host in :authority.
                parts.headers.remove(header::HOST);
            }
        }
        Request::from_parts(parts, Full::new(body.into()))
    }

    async fn connect(&self, transport: &Transport) -> Result<Sender, String> {
        #[cfg(target_os = "linux")]
        if let Some(uring) = &transport.uring {
            let tcp = crate::uring::TcpStream::connect(uring, &self.host, self.port)
                .await
                .map_err(|e| format!("connect: {e}"))?;
            return self.secure(tcp).await;
        }
        #[cfg(not(target_os = "linux"))]
        let Transport {} = transport;
        let tcp = TcpStream::connect((self.host.as_str(), self.port))
            .await
            .map_err(|e| format!("connect: {e}"))?;
        tcp.set_nodelay(true).map_err(|e| format!("connect: {e}"))?;
        self.secure(tcp).await
    }

    /// Wraps a connected socket in TLS if the target asks for it.
    async fn secure<IO>(&self, tcp: IO) -> Result<Sender, String>
    where
        IO: AsyncRead + AsyncWrite + Unpin + Send + 'static,
    {
        match &self.tls {
            None => self.handshake(tcp).await,
            Some(tls) => {
                let name = ServerName::try_from(self.host.clone())
                    .map_err(|e| format!("tls: invalid server name: {e}"))?;
                let stream = tls
                    .connect(name, tcp)
                    .await
                    .map_err(|e| format!("tls: {e}"))?;
                self.handshake(stream).await
            }
        }
    }

    async fn handshake<IO>(&self, io: IO) -> Result<Sender, String>
    where
        IO: AsyncRead + AsyncWrite + Unpin + Send + 'static,
    {
        let io = TokioIo::new(io);
        let handshake_error = |e: hyper::Error| format!("handshake: {e}");
        match self.protocol {
            Protocol::Http1 => {
                let (sender, connection) = http1::handshake(io).await.map_err(handshake_error)?;
                tokio::spawn(connection);
                Ok(Sender::Http1(sender))
            }
            Protocol::Http2 => {
                let (sender, connection) = http2::handshake(TokioExecutor::new(), io)
                    .await
                    .map_err(handshake_error)?;
                tokio::spawn(connection);
                Ok(Sender::Http2(sender))
            }
        }
    }
}

/// How connections reach the network.
#[derive(Clone)]
struct Transport {
    /// The ring that connections use, if io_uring is available.
    #[cfg(target_os = "linux")]
    uring: Option<Arc<crate::uring::Driver>>,
}

impl Transport {
    /// Must be called within a tokio runtime, which drives the connections' io_uring.
    fn new() -> Self {
        Transport {
            #[cfg(target_os = "linux")]
            uring: crate::uring::Driver::new().ok(),
        }
    }
}

enum Sender {
    Http1(http1::SendRequest<Full<Bytes>>),
    Http2(http2::SendRequest<Full<Bytes>>),
}

impl Sender {
    fn is_closed(&self) -> bool {
        match self {
            Sender::Http1(sender) => sender.is_closed(),
            Sender::Http2(sender) => sender.is_closed(),
        }
    }

    async fn ready(&mut self) -> hyper::Result<()> {
        match self {
            Sender::Http1(sender) => sender.ready().await,
            Sender::Http2(sender) => sender.ready().await,
        }
    }

    async fn send(
        &mut self,
        request: Request<Full<Bytes>>,
    ) -> hyper::Result<http::Response<hyper::body::Incoming>> {
        match self {
            Sender::Http1(sender) => sender.send_request(request).await,
            Sender::Http2(sender) => sender.send_request(request).await,
        }
    }
}

/// An HTTP/2 connection shared by the streams that multiplex over it.
type SharedConnection = Arc<Mutex<Option<http2::SendRequest<Full<Bytes>>>>>;

/// One virtual user: sends one request at a time over its connection.
pub struct Client {
    target: Arc<Target>,
    transport: Transport,
    /// Some for HTTP/2, where streams share a connection; HTTP/1 connections are private.
    shared: Option<SharedConnection>,
    sender: Option<Sender>,
    /// Whether there was a connection before.
    connected: bool,
    timeout: Duration,
    error_statuses: Arc<AtomicU64>,
}

/// Creates the virtual users that send requests to `target`, for
/// [`Bencher::iter_with_users`](gumo::Bencher::iter_with_users).
///
/// With HTTP/2, every `streams` users in a row share a connection. A response with an error status
/// is still a response: it does not fail the request, but is counted in `error_statuses`.
pub fn clients(
    target: Arc<Target>,
    streams: usize,
    timeout: Duration,
    error_statuses: Arc<AtomicU64>,
) -> impl FnMut(usize) -> Client {
    let mut transport = None;
    let mut shared = None;
    move |vu| {
        if target.protocol == Protocol::Http2 && vu.is_multiple_of(streams) {
            shared = Some(SharedConnection::default());
        }
        Client {
            target: target.clone(),
            transport: transport.get_or_insert_with(Transport::new).clone(),
            shared: shared.clone(),
            sender: None,
            connected: false,
            timeout,
            error_statuses: error_statuses.clone(),
        }
    }
}

impl Client {
    /// Opens the connection if there is none, or the old one was closed.
    async fn connect(&mut self) -> Result<(), String> {
        if self
            .sender
            .as_ref()
            .is_some_and(|sender| !sender.is_closed())
        {
            return Ok(());
        }
        self.sender = None;
        let connect = async {
            match &self.shared {
                None => self.target.connect(&self.transport).await,
                Some(shared) => {
                    let mut shared = shared.lock().await;
                    if let Some(sender) = shared.as_ref().filter(|sender| !sender.is_closed()) {
                        return Ok(Sender::Http2(sender.clone()));
                    }
                    let Sender::Http2(sender) = self.target.connect(&self.transport).await? else {
                        unreachable!("an HTTP/2 target opened an HTTP/1 connection");
                    };
                    *shared = Some(sender.clone());
                    Ok(Sender::Http2(sender))
                }
            }
        };
        let sender = tokio::time::timeout(self.timeout, connect)
            .await
            .map_err(|_| "connect: timed out".to_string())??;
        self.sender = Some(sender);
        Ok(())
    }
}

impl User for Client {
    type Request = Request<Full<Bytes>>;
    type Error = String;

    async fn ready(&mut self) -> Result<(), String> {
        if let Err(error) = self.connect().await {
            return Err(if self.connected {
                error
            } else {
                format!("cannot connect to {}: {error}", self.target.address)
            });
        }
        self.connected = true;
        // Waiting for a free HTTP/2 stream is not part of the request duration.
        let sender = self.sender.as_mut().expect("connected above");
        sender.ready().await.map_err(|e| {
            self.sender = None;
            e.to_string()
        })
    }

    async fn send(&mut self, request: Request<Full<Bytes>>) -> Result<(), String> {
        let sender = self.sender.as_mut().expect("ready was called before");
        let exchange = async {
            let response = sender.send(request).await?;
            let status = response.status();
            let mut body = response.into_body();
            while let Some(frame) = body.frame().await {
                frame?;
            }
            Ok::<_, hyper::Error>(status)
        };
        let result = match tokio::time::timeout(self.timeout, exchange).await {
            Ok(Ok(status)) => {
                if status.as_u16() >= 400 {
                    self.error_statuses.fetch_add(1, Ordering::Relaxed);
                }
                Ok(())
            }
            Ok(Err(e)) => Err(e.to_string()),
            Err(_) => Err("request timed out".to_string()),
        };
        if result.is_err() && matches!(self.sender, Some(Sender::Http1(_))) {
            // An HTTP/1 connection is unusable after an aborted exchange.
            self.sender = None;
        }
        result
    }
}
