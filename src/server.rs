//! The front door: one port for AMQP and HTTP (the management API, AMQP over WebSockets),
//! told apart by the first bytes a client sends, over plain TCP or TLS. Also runs the sweeper
//! (expired locks and messages, scheduled messages, idle entities) four times a second.

use std::io;
use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;

use anyhow::Context as _;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, ReadBuf};
use tokio::net::{TcpListener, TcpStream};
use tokio_rustls::TlsAcceptor;

use crate::broker::{now_ms, Broker};

const AMQP_PREFIX: &[u8] = b"AMQP";
const HEALTH_TIMEOUT: Duration = Duration::from_secs(3);

/// A stream with bytes already read put back in front, so a protocol can be sniffed without
/// `peek` (which TLS streams don't have).
pub struct Prefixed<S> {
    prefix: Vec<u8>,
    position: usize,
    inner: S,
}

impl<S> Prefixed<S> {
    pub fn new(prefix: Vec<u8>, inner: S) -> Self {
        Self {
            prefix,
            position: 0,
            inner,
        }
    }
}

impl<S: AsyncRead + Unpin> AsyncRead for Prefixed<S> {
    fn poll_read(mut self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &mut ReadBuf<'_>) -> Poll<io::Result<()>> {
        if self.position < self.prefix.len() {
            let n = (self.prefix.len() - self.position).min(buf.remaining());
            let start = self.position;
            buf.put_slice(&self.prefix[start..start + n]);
            self.position += n;
            return Poll::Ready(Ok(()));
        }
        Pin::new(&mut self.inner).poll_read(cx, buf)
    }
}

impl<S: AsyncWrite + Unpin> AsyncWrite for Prefixed<S> {
    fn poll_write(mut self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &[u8]) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.inner).poll_write(cx, buf)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_shutdown(cx)
    }
}

/// Both protocols have the client speak first: AMQP with its `AMQP` header, HTTP with a
/// method. Reads until the first bytes tell them apart.
async fn sniff<S: AsyncRead + Unpin>(stream: &mut S) -> io::Result<(bool, Vec<u8>)> {
    let mut head = Vec::with_capacity(AMQP_PREFIX.len());
    let mut byte = [0u8; 1];
    while head.len() < AMQP_PREFIX.len() && AMQP_PREFIX.starts_with(&head) {
        if stream.read(&mut byte).await? == 0 {
            break;
        }
        head.push(byte[0]);
    }
    Ok((head == AMQP_PREFIX, head))
}

/// Serves one accepted connection, plain or after its TLS handshake.
async fn serve_stream<S>(mut stream: S, local: String, secure: bool, broker: Arc<Broker>) -> anyhow::Result<()>
where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    let (amqp, head) = sniff(&mut stream).await?;
    let stream = Prefixed::new(head, stream);
    if amqp {
        crate::amqp::connection::serve(stream, broker).await
    } else {
        crate::admin::serve(stream, local, secure, broker).await
    }
}

fn start_sweeper(broker: Arc<Broker>) {
    tokio::spawn(async move {
        let mut tick = tokio::time::interval(Duration::from_millis(250));
        loop {
            tick.tick().await;
            broker.sweep(now_ms());
        }
    });
}

/// Serves the plain port, and runs the sweeper.
pub async fn serve(listener: TcpListener, broker: Arc<Broker>) -> anyhow::Result<()> {
    start_sweeper(broker.clone());
    let local = listener.local_addr()?.to_string();
    loop {
        let (stream, peer) = listener.accept().await?;
        let _ = stream.set_nodelay(true);
        let (broker, local) = (broker.clone(), local.clone());
        tokio::spawn(async move {
            match serve_stream(stream, local, false, broker).await {
                Ok(()) => tracing::debug!(%peer, "connection closed"),
                Err(e) => tracing::warn!(%peer, "connection ended: {e:#}"),
            }
        });
    }
}

/// Serves the TLS port: AMQPS, HTTPS and WSS.
pub async fn serve_tls(listener: TcpListener, acceptor: TlsAcceptor, broker: Arc<Broker>) -> anyhow::Result<()> {
    let local = listener.local_addr()?.to_string();
    loop {
        let (stream, peer) = listener.accept().await?;
        let _ = stream.set_nodelay(true);
        let (broker, local, acceptor) = (broker.clone(), local.clone(), acceptor.clone());
        tokio::spawn(async move {
            let result = match acceptor.accept(stream).await {
                Ok(tls) => serve_stream(tls, local, true, broker).await,
                Err(e) => Err(anyhow::anyhow!("TLS handshake failed: {e}")),
            };
            match result {
                Ok(()) => tracing::debug!(%peer, "TLS connection closed"),
                Err(e) => tracing::warn!(%peer, "TLS connection ended: {e:#}"),
            }
        });
    }
}

/// Asks the plain port at `address` for `/health`, as container health checks do
/// (`busrider-emulator --healthcheck`): fine when it answers `200 OK` in time.
pub async fn check_health(address: SocketAddr) -> anyhow::Result<()> {
    let ask = async {
        let mut stream = TcpStream::connect(address).await?;
        stream
            .write_all(b"GET /health HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
            .await?;
        let mut response = Vec::new();
        stream.read_to_end(&mut response).await?;
        anyhow::Ok(response)
    };
    let response = tokio::time::timeout(HEALTH_TIMEOUT, ask)
        .await
        .with_context(|| format!("{address} did not answer within {HEALTH_TIMEOUT:?}"))?
        .with_context(|| format!("asking {address} for /health"))?;
    let response = String::from_utf8_lossy(&response);
    let status = response.lines().next().unwrap_or_default();
    anyhow::ensure!(
        status.starts_with("HTTP/1.1 200 ") && response.ends_with("\r\n\r\nOK"),
        "{address} answered {status:?}"
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn sniffing_tells_amqp_from_http_and_keeps_the_bytes() {
        let (amqp, head) = sniff(&mut &b"AMQP\x00\x01\x00\x00"[..]).await.unwrap();
        assert!(amqp);
        assert_eq!(head, b"AMQP");
        let mut source = &b"GET / HTTP/1.1\r\n"[..];
        let (amqp, head) = sniff(&mut source).await.unwrap();
        assert!(!amqp);
        let mut whole = String::new();
        Prefixed::new(head, source).read_to_string(&mut whole).await.unwrap();
        assert_eq!(whole, "GET / HTTP/1.1\r\n");
    }

    #[tokio::test]
    async fn the_health_check_passes_on_a_running_emulator_only() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let broker = Arc::new(Broker::new(Default::default(), true));
        let server = tokio::spawn(serve(listener, broker));
        check_health(address).await.unwrap();
        server.abort();
        let _ = server.await;
        assert!(check_health(address).await.is_err());
    }
}
