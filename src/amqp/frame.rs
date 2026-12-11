//! AMQP 1.0 framing: protocol headers, the 8-byte frame header, performatives (de)serialized
//! with serde_amqp. Transfers carry the rest of the frame body as their payload.

use anyhow::{bail, Context, Result};
use bytes::{Buf, Bytes, BytesMut};
use fe2o3_amqp_types::performatives::Performative;
use serde::{Deserialize, Serialize};
use serde_amqp::{de::Deserializer, read::IoReader};
use tokio::io::{AsyncRead, AsyncReadExt};

pub const AMQP_HEADER: [u8; 8] = *b"AMQP\x00\x01\x00\x00";
pub const SASL_HEADER: [u8; 8] = *b"AMQP\x03\x01\x00\x00";
pub const FRAME_TYPE_AMQP: u8 = 0x00;
pub const FRAME_TYPE_SASL: u8 = 0x01;
/// Largest frame accepted from a client.
pub const MAX_FRAME_SIZE: u32 = 256 * 1024;

pub struct RawFrame {
    pub frame_type: u8,
    pub channel: u16,
    /// Frame body after the header; empty for a heartbeat.
    pub body: Bytes,
}

pub async fn read_protocol_header<R: AsyncRead + Unpin>(reader: &mut R) -> Result<[u8; 8]> {
    let mut header = [0u8; 8];
    reader
        .read_exact(&mut header)
        .await
        .context("reading the protocol header")?;
    Ok(header)
}

pub async fn read_frame<R: AsyncRead + Unpin>(reader: &mut R) -> Result<RawFrame> {
    let size = reader.read_u32().await?;
    if !(8..=MAX_FRAME_SIZE).contains(&size) {
        bail!("frame size {size} out of range");
    }
    let mut rest = vec![0u8; size as usize - 4];
    reader.read_exact(&mut rest).await?;
    let doff = rest[0] as usize * 4;
    if doff < 8 || doff > size as usize {
        bail!("bad data offset {doff}");
    }
    let frame_type = rest[1];
    let channel = u16::from_be_bytes([rest[2], rest[3]]);
    let body = Bytes::from(rest).slice(doff - 4..);
    Ok(RawFrame {
        frame_type,
        channel,
        body,
    })
}

/// One frame on the wire: size, doff = 2, type, channel, then the body.
pub fn encode_frame(frame_type: u8, channel: u16, body: &[u8], payload: &[u8]) -> Vec<u8> {
    let size = 8 + body.len() + payload.len();
    let mut out = Vec::with_capacity(size);
    out.extend_from_slice(&(size as u32).to_be_bytes());
    out.push(2);
    out.push(frame_type);
    out.extend_from_slice(&channel.to_be_bytes());
    out.extend_from_slice(body);
    out.extend_from_slice(payload);
    out
}

pub fn serialize<T: Serialize>(value: &T) -> Result<Vec<u8>> {
    serde_amqp::to_vec(value).context("encoding an AMQP value")
}

/// Splits a frame body into its performative and, for transfers, the payload that follows.
pub fn decode_performative(body: &Bytes) -> Result<(Performative, Bytes)> {
    let mut buf = BytesMut::from(&body[..]);
    let strict = {
        let reader = IoReader::new((&mut buf).reader());
        let mut deserializer = Deserializer::new(reader);
        Performative::deserialize(&mut deserializer)
    };
    match strict {
        Ok(performative) => Ok((performative, buf.freeze())),
        Err(e) => match super::lenient::performative(body) {
            Some(performative) => Ok((performative, Bytes::new())),
            None => {
                let head: String = body.iter().take(96).map(|b| format!("{b:02x}")).collect();
                Err(anyhow::Error::new(e).context(format!("decoding a performative (frame body starts with {head})")))
            }
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use fe2o3_amqp_types::definitions::Handle;
    use fe2o3_amqp_types::performatives::{Open, Transfer};

    #[test]
    fn an_open_survives_a_round_trip() {
        let open = Open {
            container_id: "busrider-emulator".into(),
            hostname: None,
            max_frame_size: Default::default(),
            channel_max: Default::default(),
            idle_time_out: Some(30_000),
            outgoing_locales: None,
            incoming_locales: None,
            offered_capabilities: None,
            desired_capabilities: None,
            properties: None,
        };
        let frame = encode_frame(FRAME_TYPE_AMQP, 0, &serialize(&Performative::Open(open)).unwrap(), &[]);
        assert_eq!(
            u32::from_be_bytes(frame[0..4].try_into().unwrap()) as usize,
            frame.len()
        );
        let (performative, payload) = decode_performative(&Bytes::from(frame[8..].to_vec())).unwrap();
        match performative {
            Performative::Open(o) => {
                assert_eq!(o.container_id, "busrider-emulator");
                assert_eq!(o.idle_time_out, Some(30_000));
            }
            other => panic!("expected open, got {other:?}"),
        }
        assert!(payload.is_empty());
    }

    #[test]
    fn a_transfer_keeps_its_payload() {
        let transfer = Transfer {
            handle: Handle(3),
            delivery_id: Some(7),
            delivery_tag: Some(serde_bytes::ByteBuf::from(vec![1, 2, 3, 4])),
            message_format: Some(0),
            settled: Some(false),
            more: false,
            rcv_settle_mode: None,
            state: None,
            resume: false,
            aborted: false,
            batchable: false,
        };
        let body = serialize(&Performative::Transfer(transfer)).unwrap();
        let frame = encode_frame(FRAME_TYPE_AMQP, 1, &body, b"payload");
        let (performative, payload) = decode_performative(&Bytes::from(frame[8..].to_vec())).unwrap();
        assert!(matches!(performative, Performative::Transfer(t) if t.delivery_id == Some(7)));
        assert_eq!(&payload[..], b"payload");
    }
}
