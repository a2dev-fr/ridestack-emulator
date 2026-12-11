//! A minimal HTTP/1.1 server side: requests with a length or chunked body, keep-alive,
//! `Expect: 100-continue`. Enough for the SDKs' management clients.

use anyhow::{bail, Context, Result};
use tokio::io::{AsyncBufRead, AsyncBufReadExt, AsyncReadExt, AsyncWrite, AsyncWriteExt};

const MAX_HEAD: usize = 64 * 1024;
const MAX_BODY: usize = 16 * 1024 * 1024;

#[derive(Debug, Default)]
pub struct Request {
    pub method: String,
    /// Decoded path, without the query.
    pub path: String,
    pub query: Vec<(String, String)>,
    pub headers: Vec<(String, String)>,
    pub body: Vec<u8>,
    pub http10: bool,
}

impl Request {
    pub fn header(&self, name: &str) -> Option<&str> {
        self.headers
            .iter()
            .find(|(k, _)| k.eq_ignore_ascii_case(name))
            .map(|(_, v)| v.as_str())
    }

    pub fn query(&self, name: &str) -> Option<&str> {
        self.query.iter().find(|(k, _)| k == name).map(|(_, v)| v.as_str())
    }

    pub fn keep_alive(&self) -> bool {
        match self.header("connection") {
            Some(v) if v.eq_ignore_ascii_case("close") => false,
            Some(v) if v.eq_ignore_ascii_case("keep-alive") => true,
            _ => !self.http10,
        }
    }
}

pub struct Response {
    pub status: u16,
    pub content_type: &'static str,
    pub body: String,
}

fn reason(status: u16) -> &'static str {
    match status {
        200 => "OK",
        201 => "Created",
        400 => "Bad Request",
        401 => "Unauthorized",
        404 => "Not Found",
        405 => "Method Not Allowed",
        409 => "Conflict",
        _ => "Internal Server Error",
    }
}

pub fn percent_decode(text: &str, plus_is_space: bool) -> String {
    let bytes = text.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        match bytes[i] {
            b'%' if i + 2 < bytes.len() => {
                let hex = |b: u8| (b as char).to_digit(16);
                match (hex(bytes[i + 1]), hex(bytes[i + 2])) {
                    (Some(high), Some(low)) => {
                        out.push((high * 16 + low) as u8);
                        i += 3;
                    }
                    _ => {
                        out.push(b'%');
                        i += 1;
                    }
                }
            }
            b'+' if plus_is_space => {
                out.push(b' ');
                i += 1;
            }
            b => {
                out.push(b);
                i += 1;
            }
        }
    }
    String::from_utf8_lossy(&out).into_owned()
}

/// `/orders?api-version=2021-05`, or the absolute form a proxy-style client may send.
fn split_target(target: &str) -> (String, Vec<(String, String)>) {
    let without_authority = match target.find("://") {
        Some(i) => target[i + 3..].find('/').map(|j| &target[i + 3 + j..]).unwrap_or("/"),
        None => target,
    };
    let (path, query) = without_authority.split_once('?').unwrap_or((without_authority, ""));
    let query = query
        .split('&')
        .filter(|p| !p.is_empty())
        .map(|pair| {
            let (k, v) = pair.split_once('=').unwrap_or((pair, ""));
            (percent_decode(k, true), percent_decode(v, true))
        })
        .collect();
    (percent_decode(path, false), query)
}

async fn read_line<R: AsyncBufRead + Unpin>(reader: &mut R, budget: &mut usize) -> Result<Option<String>> {
    let mut line = Vec::new();
    let n = (&mut *reader)
        .take(*budget as u64 + 1)
        .read_until(b'\n', &mut line)
        .await?;
    if n == 0 {
        return Ok(None);
    }
    if n > *budget {
        bail!("request head too large");
    }
    *budget -= n;
    while matches!(line.last(), Some(b'\n' | b'\r')) {
        line.pop();
    }
    Ok(Some(String::from_utf8_lossy(&line).into_owned()))
}

/// Reads one request; `None` when the client closed the connection between requests.
pub async fn read_request<R, W>(reader: &mut R, writer: &mut W) -> Result<Option<Request>>
where
    R: AsyncBufRead + Unpin,
    W: AsyncWrite + Unpin,
{
    let mut budget = MAX_HEAD;
    let request_line = loop {
        match read_line(reader, &mut budget).await? {
            None => return Ok(None),
            Some(line) if line.is_empty() => continue,
            Some(line) => break line,
        }
    };
    let mut parts = request_line.split_whitespace();
    let (Some(method), Some(target), Some(version)) = (parts.next(), parts.next(), parts.next()) else {
        bail!("malformed request line");
    };
    let (path, query) = split_target(target);
    let mut request = Request {
        method: method.to_ascii_uppercase(),
        path,
        query,
        http10: version.eq_ignore_ascii_case("HTTP/1.0"),
        ..Default::default()
    };
    loop {
        let line = read_line(reader, &mut budget)
            .await?
            .context("connection closed in the headers")?;
        if line.is_empty() {
            break;
        }
        if let Some((k, v)) = line.split_once(':') {
            request.headers.push((k.trim().to_string(), v.trim().to_string()));
        }
    }
    if request
        .header("expect")
        .is_some_and(|v| v.eq_ignore_ascii_case("100-continue"))
    {
        writer.write_all(b"HTTP/1.1 100 Continue\r\n\r\n").await?;
    }
    let chunked = request
        .header("transfer-encoding")
        .is_some_and(|v| v.to_ascii_lowercase().contains("chunked"));
    if chunked {
        loop {
            let mut budget = MAX_HEAD;
            let size_line = read_line(reader, &mut budget)
                .await?
                .context("connection closed in a chunk")?;
            let size = usize::from_str_radix(size_line.split(';').next().unwrap_or("").trim(), 16)
                .context("bad chunk size")?;
            if request.body.len() + size > MAX_BODY {
                bail!("request body too large");
            }
            if size == 0 {
                // Trailers, up to the blank line.
                while read_line(reader, &mut budget).await?.is_some_and(|l| !l.is_empty()) {}
                break;
            }
            let start = request.body.len();
            request.body.resize(start + size, 0);
            reader.read_exact(&mut request.body[start..]).await?;
            read_line(reader, &mut budget).await?;
        }
    } else if let Some(length) = request.header("content-length") {
        let length: usize = length.parse().context("bad content-length")?;
        if length > MAX_BODY {
            bail!("request body too large");
        }
        request.body.resize(length, 0);
        reader.read_exact(&mut request.body).await?;
    }
    Ok(Some(request))
}

pub fn encode_response(response: &Response, keep_alive: bool) -> Vec<u8> {
    let mut out = format!(
        "HTTP/1.1 {} {}\r\nContent-Type: {}\r\nContent-Length: {}\r\nServer: busrider-emulator\r\nConnection: {}\r\n\r\n",
        response.status,
        reason(response.status),
        response.content_type,
        response.body.len(),
        if keep_alive { "keep-alive" } else { "close" },
    )
    .into_bytes();
    out.extend_from_slice(response.body.as_bytes());
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::BufReader;

    async fn read(raw: &str) -> (Request, Vec<u8>) {
        let mut reader = BufReader::new(raw.as_bytes());
        let mut written = Vec::new();
        let request = read_request(&mut reader, &mut written).await.unwrap().unwrap();
        (request, written)
    }

    #[tokio::test]
    async fn reads_a_put_with_a_length() {
        let (r, written) = read(
            "PUT /orders?api-version=2021-05&%24skip=10 HTTP/1.1\r\nHost: 127.0.0.1:5682\r\nIf-Match: *\r\nExpect: 100-continue\r\nContent-Length: 5\r\n\r\nhello",
        )
        .await;
        assert_eq!(r.method, "PUT");
        assert_eq!(r.path, "/orders");
        assert_eq!(r.query("api-version"), Some("2021-05"));
        assert_eq!(r.query("$skip"), Some("10"));
        assert_eq!(r.header("if-match"), Some("*"));
        assert_eq!(r.body, b"hello");
        assert!(r.keep_alive());
        assert_eq!(written, b"HTTP/1.1 100 Continue\r\n\r\n");
    }

    #[tokio::test]
    async fn reads_a_chunked_body_and_decodes_the_path() {
        let (r, _) = read(
            "GET http://host:1/%24Resources/queues HTTP/1.1\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n3\r\nabc\r\n2;x=y\r\nde\r\n0\r\n\r\n",
        )
        .await;
        assert_eq!(r.path, "/$Resources/queues");
        assert_eq!(r.body, b"abcde");
        assert!(!r.keep_alive());
    }

    #[tokio::test]
    async fn end_of_stream_between_requests_is_not_an_error() {
        let mut reader = BufReader::new(&b""[..]);
        let mut sink = Vec::new();
        assert!(read_request(&mut reader, &mut sink).await.unwrap().is_none());
    }

    #[test]
    fn percent_decoding_keeps_bad_escapes() {
        assert_eq!(percent_decode("a%2Fb%zz%", false), "a/b%zz%");
        assert_eq!(percent_decode("a+b", true), "a b");
    }
}
