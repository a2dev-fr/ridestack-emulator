//! AMQP over WebSockets (subprotocol `AMQPWSB10` or `amqp`, the SDKs' WebSocket transport): an
//! HTTP upgrade on the shared port, then the AMQP connection carried in binary WebSocket
//! frames. Plain `ws://` only, like the rest of the emulator.

use std::sync::Arc;

use anyhow::{bail, Result};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::sync::mpsc;

use crate::admin::http::Request;
use crate::broker::Broker;

/// Subprotocols carrying AMQP: the JavaScript SDK offers the first, .NET the second.
pub const SUBPROTOCOLS: [&str; 2] = ["AMQPWSB10", "amqp"];
const ACCEPT_GUID: &str = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11";
const MAX_FRAME: u64 = 64 * 1024 * 1024;

const CONTINUATION: u8 = 0x0;
const TEXT: u8 = 0x1;
const BINARY: u8 = 0x2;
const CLOSE: u8 = 0x8;
const PING: u8 = 0x9;
const PONG: u8 = 0xA;

pub fn is_upgrade(request: &Request) -> bool {
    request.method == "GET"
        && request
            .header("upgrade")
            .is_some_and(|v| v.eq_ignore_ascii_case("websocket"))
}

/// SHA-1, for the handshake's accept key only.
fn sha1(data: &[u8]) -> [u8; 20] {
    let mut h: [u32; 5] = [0x6745_2301, 0xEFCD_AB89, 0x98BA_DCFE, 0x1032_5476, 0xC3D2_E1F0];
    let mut message = data.to_vec();
    let bit_len = (data.len() as u64).wrapping_mul(8);
    message.push(0x80);
    while message.len() % 64 != 56 {
        message.push(0);
    }
    message.extend_from_slice(&bit_len.to_be_bytes());
    for block in message.chunks(64) {
        let mut w = [0u32; 80];
        for (i, word) in block.chunks(4).enumerate() {
            w[i] = u32::from_be_bytes([word[0], word[1], word[2], word[3]]);
        }
        for i in 16..80 {
            w[i] = (w[i - 3] ^ w[i - 8] ^ w[i - 14] ^ w[i - 16]).rotate_left(1);
        }
        let [mut a, mut b, mut c, mut d, mut e] = h;
        for (i, wi) in w.iter().enumerate() {
            let (f, k) = match i {
                0..=19 => ((b & c) | (!b & d), 0x5A82_7999),
                20..=39 => (b ^ c ^ d, 0x6ED9_EBA1),
                40..=59 => ((b & c) | (b & d) | (c & d), 0x8F1B_BCDC),
                _ => (b ^ c ^ d, 0xCA62_C1D6),
            };
            let t = a
                .rotate_left(5)
                .wrapping_add(f)
                .wrapping_add(e)
                .wrapping_add(k)
                .wrapping_add(*wi);
            e = d;
            d = c;
            c = b.rotate_left(30);
            b = a;
            a = t;
        }
        for (x, y) in h.iter_mut().zip([a, b, c, d, e]) {
            *x = x.wrapping_add(y);
        }
    }
    let mut out = [0u8; 20];
    for (i, word) in h.iter().enumerate() {
        out[i * 4..i * 4 + 4].copy_from_slice(&word.to_be_bytes());
    }
    out
}

pub fn accept_key(key: &str) -> String {
    crate::base64::encode(&sha1(format!("{}{ACCEPT_GUID}", key.trim()).as_bytes()))
}

/// The `101 Switching Protocols` answer, or why the upgrade is refused.
pub fn handshake(request: &Request) -> Result<Vec<u8>, String> {
    let key = request
        .header("sec-websocket-key")
        .ok_or("The upgrade has no Sec-WebSocket-Key.")?;
    let offered = request.header("sec-websocket-protocol").unwrap_or("");
    let protocol = offered
        .split(',')
        .map(str::trim)
        .find(|p| SUBPROTOCOLS.iter().any(|s| s.eq_ignore_ascii_case(p)))
        .ok_or_else(|| format!("The WebSocket subprotocol must be one of {}.", SUBPROTOCOLS.join(", ")))?;
    Ok(format!(
        "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: {}\r\nSec-WebSocket-Protocol: {protocol}\r\n\r\n",
        accept_key(key)
    )
    .into_bytes())
}

fn encode_frame(opcode: u8, payload: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(payload.len() + 10);
    out.push(0x80 | opcode);
    match payload.len() {
        n if n < 126 => out.push(n as u8),
        n if n <= 0xFFFF => {
            out.push(126);
            out.extend_from_slice(&(n as u16).to_be_bytes());
        }
        n => {
            out.push(127);
            out.extend_from_slice(&(n as u64).to_be_bytes());
        }
    }
    out.extend_from_slice(payload);
    out
}

/// One frame from the client (masked, as clients must); `None` at the end of the stream.
async fn read_frame<R: AsyncRead + Unpin>(reader: &mut R) -> Result<Option<(u8, Vec<u8>)>> {
    let mut head = [0u8; 2];
    match reader.read_exact(&mut head).await {
        Ok(_) => {}
        Err(e) if e.kind() == std::io::ErrorKind::UnexpectedEof => return Ok(None),
        Err(e) => return Err(e.into()),
    }
    let opcode = head[0] & 0x0F;
    let masked = head[1] & 0x80 != 0;
    let len = match head[1] & 0x7F {
        126 => u64::from(reader.read_u16().await?),
        127 => reader.read_u64().await?,
        n => u64::from(n),
    };
    if len > MAX_FRAME {
        bail!("a WebSocket frame of {len} bytes is too large");
    }
    let mut mask = [0u8; 4];
    if masked {
        reader.read_exact(&mut mask).await?;
    }
    let mut payload = vec![0u8; len as usize];
    reader.read_exact(&mut payload).await?;
    if masked {
        for (i, b) in payload.iter_mut().enumerate() {
            *b ^= mask[i % 4];
        }
    }
    Ok(Some((opcode, payload)))
}

/// Client frames to the AMQP side; pings and closes go to the writer to be answered.
async fn pump_in<R, W>(mut socket: R, mut amqp: W, control: mpsc::Sender<(u8, Vec<u8>)>) -> Result<()>
where
    R: AsyncRead + Unpin,
    W: AsyncWrite + Unpin,
{
    while let Some((opcode, payload)) = read_frame(&mut socket).await? {
        match opcode {
            BINARY | CONTINUATION => amqp.write_all(&payload).await?,
            PING => {
                let _ = control.send((PONG, payload)).await;
            }
            PONG => {}
            CLOSE => {
                let _ = control.send((CLOSE, payload)).await;
                break;
            }
            TEXT => bail!("AMQP over WebSockets uses binary frames"),
            other => bail!("unknown WebSocket opcode {other}"),
        }
    }
    amqp.shutdown().await?;
    Ok(())
}

/// AMQP bytes to the client in binary frames, and the answers to its control frames.
async fn pump_out<R, W>(mut amqp: R, mut socket: W, mut control: mpsc::Receiver<(u8, Vec<u8>)>) -> Result<()>
where
    R: AsyncRead + Unpin,
    W: AsyncWrite + Unpin,
{
    let mut buffer = vec![0u8; 64 * 1024];
    loop {
        tokio::select! {
            read = amqp.read(&mut buffer) => {
                let n = read?;
                if n == 0 {
                    socket.write_all(&encode_frame(CLOSE, &1000u16.to_be_bytes())).await?;
                    return Ok(());
                }
                socket.write_all(&encode_frame(BINARY, &buffer[..n])).await?;
            }
            Some((opcode, payload)) = control.recv() => {
                socket.write_all(&encode_frame(opcode, &payload)).await?;
                if opcode == CLOSE {
                    return Ok(());
                }
            }
        }
    }
}

/// Runs an AMQP connection over the upgraded socket; `early` holds bytes read past the
/// handshake.
pub async fn serve<S>(stream: S, early: Vec<u8>, broker: Arc<Broker>) -> Result<()>
where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    let (amqp_side, socket_side) = tokio::io::duplex(256 * 1024);
    let connection = tokio::spawn(crate::amqp::connection::serve(amqp_side, broker));
    let (tcp_in, tcp_out) = tokio::io::split(stream);
    let (from_amqp, to_amqp) = tokio::io::split(socket_side);
    let (control_tx, control_rx) = mpsc::channel(8);
    let incoming = std::io::Cursor::new(early).chain(tcp_in);
    let reader = tokio::spawn(pump_in(incoming, to_amqp, control_tx));
    let written = pump_out(from_amqp, tcp_out, control_rx).await;
    reader.abort();
    let _ = connection.await;
    written
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sha1_and_the_rfc_6455_example() {
        let hex: String = sha1(b"abc").iter().map(|b| format!("{b:02x}")).collect();
        assert_eq!(hex, "a9993e364706816aba3e25717850c26c9cd0d89d");
        assert_eq!(accept_key("dGhlIHNhbXBsZSBub25jZQ=="), "s3pPLMBiTxaQ9kYGzzhZRbK+xOo=");
    }

    fn upgrade(protocol: &str) -> Request {
        Request {
            method: "GET".into(),
            path: "/$servicebus/websocket".into(),
            headers: vec![
                ("Upgrade".into(), "websocket".into()),
                ("Sec-WebSocket-Key".into(), "dGhlIHNhbXBsZSBub25jZQ==".into()),
                ("Sec-WebSocket-Protocol".into(), protocol.into()),
            ],
            ..Default::default()
        }
    }

    #[test]
    fn the_handshake_echoes_the_subprotocol_offered() {
        assert!(is_upgrade(&upgrade("amqp")));
        let js = String::from_utf8(handshake(&upgrade("AMQPWSB10")).unwrap()).unwrap();
        assert!(js.starts_with("HTTP/1.1 101") && js.contains("Sec-WebSocket-Protocol: AMQPWSB10\r\n"));
        assert!(js.contains("Sec-WebSocket-Accept: s3pPLMBiTxaQ9kYGzzhZRbK+xOo=\r\n"));
        let dotnet = String::from_utf8(handshake(&upgrade("amqp")).unwrap()).unwrap();
        assert!(dotnet.contains("Sec-WebSocket-Protocol: amqp\r\n"));
        assert!(handshake(&upgrade("mqtt")).is_err());
    }

    #[tokio::test]
    async fn frames_round_trip_with_a_mask() {
        let payload = vec![7u8; 300];
        let mut frame = encode_frame(BINARY, &payload);
        // Mask it the way a client would.
        frame[1] |= 0x80;
        let mask = [1u8, 2, 3, 4];
        let header_len = 4;
        let mut masked: Vec<u8> = frame[..header_len].to_vec();
        masked.extend_from_slice(&mask);
        masked.extend(frame[header_len..].iter().enumerate().map(|(i, b)| b ^ mask[i % 4]));
        let mut reader = &masked[..];
        let (opcode, read) = read_frame(&mut reader).await.unwrap().unwrap();
        assert_eq!((opcode, read), (BINARY, payload));
        assert!(read_frame(&mut reader).await.unwrap().is_none());
    }
}
