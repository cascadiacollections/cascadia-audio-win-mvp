//! A loopback HTTP server that hands one stream URL to ffmpeg without
//! putting the URL on ffmpeg's command line.
//!
//! MP4 needs ffmpeg to seek, so it cannot be piped. Passing the stream URL as
//! ffmpeg's input would show any token in it to everyone who can list
//! processes. Instead the engine listens on `127.0.0.1`, on a port the OS
//! picks, under a random 256-bit path, and ffmpeg opens that. Each request is
//! fetched from the real URL in-process, with ffmpeg's byte range forwarded,
//! so ffmpeg still seeks and reconnects as it would against the server.
//!
//! What ffmpeg's command line shows is only the loopback URL. Anyone who can
//! read it can fetch the same audio while the session lasts, and nothing
//! after: the server stops with the ffmpeg process. The token, the query and
//! the userinfo never leave this process except towards the stream server.

use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use anyhow::{anyhow, Context, Result};
use futures::StreamExt;
use reqwest::header::{
    HeaderMap, HeaderValue, ACCEPT_RANGES, CONTENT_LENGTH, CONTENT_RANGE, CONTENT_TYPE, RANGE,
    USER_AGENT,
};
use reqwest::StatusCode;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::Semaphore;
use tokio::task::{JoinHandle, JoinSet};

use crate::{http_failure, redact_stream_url, Session, HTTP_CLIENT, HTTP_READ_TIMEOUT, RUNTIME};

/// Longest request head accepted. ffmpeg's are a few hundred bytes.
pub(crate) const MAX_REQUEST_HEAD: usize = 8 * 1024;
/// Budget for a client to send its request head.
const REQUEST_HEAD_TIMEOUT: Duration = Duration::from_secs(5);
/// Connections served at once. ffmpeg uses one, and briefly two while it
/// seeks. A client that does not know the path is turned away within
/// [`REQUEST_HEAD_TIMEOUT`], so it cannot hold a slot for long.
const MAX_CONNECTIONS: usize = 4;
/// Bytes of randomness in the path.
const SECRET_BYTES: usize = 32;

/// A single `bytes=start-[end]` range, the only form ffmpeg sends.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct ByteRange {
    pub(crate) start: u64,
    pub(crate) end: Option<u64>,
}

impl ByteRange {
    fn header_value(self) -> String {
        match self.end {
            Some(end) => format!("bytes={}-{end}", self.start),
            None => format!("bytes={}-", self.start),
        }
    }
}

/// Why a request head was refused, as the status sent back.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Refusal {
    BadRequest,
    NotFound,
    MethodNotAllowed,
}

impl Refusal {
    fn status_line(self) -> &'static str {
        match self {
            Self::BadRequest => "400 Bad Request",
            Self::NotFound => "404 Not Found",
            Self::MethodNotAllowed => "405 Method Not Allowed",
        }
    }
}

/// Parses a request head (without the blank line that ends it) addressed to
/// `/{secret}`. Returns the byte range to forward, if any.
///
/// Only `GET` on the exact path is served. A `Range` this parser does not
/// understand (several ranges, a suffix range) is dropped rather than
/// forwarded, which RFC 9110 allows: the client then gets the whole body.
pub(crate) fn parse_request_head(head: &[u8], secret: &str) -> Result<Option<ByteRange>, Refusal> {
    let mut lines = head
        .split(|&b| b == b'\n')
        .map(|line| line.strip_suffix(b"\r").unwrap_or(line));
    let request_line = lines.next().ok_or(Refusal::BadRequest)?;
    let mut parts = request_line.split(|&b| b == b' ');
    let (Some(method), Some(target), Some(version), None) =
        (parts.next(), parts.next(), parts.next(), parts.next())
    else {
        return Err(Refusal::BadRequest);
    };
    if !version.starts_with(b"HTTP/1.") {
        return Err(Refusal::BadRequest);
    }
    if !path_matches(target, secret) {
        return Err(Refusal::NotFound);
    }
    if method != b"GET" {
        return Err(Refusal::MethodNotAllowed);
    }

    let mut range = None;
    let mut seen_range = false;
    for line in lines {
        if line.is_empty() {
            continue;
        }
        let Some(colon) = line.iter().position(|&b| b == b':') else {
            return Err(Refusal::BadRequest);
        };
        let (name, value) = (&line[..colon], &line[colon + 1..]);
        if name.eq_ignore_ascii_case(b"range") {
            if seen_range {
                return Err(Refusal::BadRequest);
            }
            seen_range = true;
            range = parse_range(value.trim_ascii());
        }
    }
    Ok(range)
}

/// Compares `target` with `/{secret}` in time that does not depend on where
/// they first differ.
fn path_matches(target: &[u8], secret: &str) -> bool {
    let Some(path) = target.strip_prefix(b"/") else {
        return false;
    };
    let secret = secret.as_bytes();
    if path.len() != secret.len() {
        return false;
    }
    path.iter()
        .zip(secret)
        .fold(0u8, |diff, (a, b)| diff | (a ^ b))
        == 0
}

/// Parses `bytes=start-` or `bytes=start-end`. Anything else is `None`.
pub(crate) fn parse_range(value: &[u8]) -> Option<ByteRange> {
    let unit = value.get(..6)?;
    if !unit.eq_ignore_ascii_case(b"bytes=") {
        return None;
    }
    let spec = value[6..].trim_ascii();
    let dash = spec.iter().position(|&b| b == b'-')?;
    let start = parse_decimal(spec[..dash].trim_ascii())?;
    let end = spec[dash + 1..].trim_ascii();
    let end = if end.is_empty() {
        None
    } else {
        let end = parse_decimal(end)?;
        if end < start {
            return None;
        }
        Some(end)
    };
    Some(ByteRange { start, end })
}

fn parse_decimal(digits: &[u8]) -> Option<u64> {
    if digits.is_empty() || !digits.iter().all(u8::is_ascii_digit) {
        return None;
    }
    std::str::from_utf8(digits).ok()?.parse().ok()
}

/// The response head sent back for an upstream response. Only headers ffmpeg
/// uses to frame and seek are copied, and the connection always closes.
/// Without `body`, the upstream body is not relayed and the length is 0.
fn response_head(status: StatusCode, headers: &HeaderMap, body: bool) -> String {
    let mut head = format!(
        "HTTP/1.1 {} {}\r\n",
        status.as_u16(),
        status.canonical_reason().unwrap_or("")
    );
    if !body {
        head.push_str("Content-Length: 0\r\n");
    }
    for name in [CONTENT_TYPE, CONTENT_LENGTH, CONTENT_RANGE, ACCEPT_RANGES] {
        if !body && name == CONTENT_LENGTH {
            continue;
        }
        if let Some(value) = headers.get(&name).and_then(|v| v.to_str().ok()) {
            head.push_str(name.as_str());
            head.push_str(": ");
            head.push_str(value);
            head.push_str("\r\n");
        }
    }
    head.push_str("Connection: close\r\n\r\n");
    head
}

/// The last upstream failure, already redacted.
type UpstreamError = Arc<Mutex<Option<String>>>;

/// Serves one stream URL on `127.0.0.1` until dropped.
pub(crate) struct LoopbackServer {
    local_url: String,
    upstream_error: UpstreamError,
    task: JoinHandle<()>,
}

impl LoopbackServer {
    /// Starts serving `upstream` while `session` is active.
    pub(crate) fn start(session: Session, upstream: &str) -> Result<Self> {
        let mut secret = [0u8; SECRET_BYTES];
        getrandom::fill(&mut secret)
            .map_err(|err| anyhow!("no randomness for the loopback stream path: {err}"))?;
        let secret: String = secret.iter().map(|b| format!("{b:02x}")).collect();

        let listener = std::net::TcpListener::bind(("127.0.0.1", 0))
            .context("failed to open the loopback port for ffmpeg")?;
        listener
            .set_nonblocking(true)
            .context("failed to open the loopback port for ffmpeg")?;
        let address = listener
            .local_addr()
            .context("failed to open the loopback port for ffmpeg")?;
        let local_url = format!("http://{address}/{secret}");

        let upstream_error = UpstreamError::default();
        let state = Arc::new(Upstream {
            session,
            url: upstream.to_owned(),
            secret,
            error: Arc::clone(&upstream_error),
        });
        let task = RUNTIME.spawn(serve(listener, state));
        Ok(Self {
            local_url,
            upstream_error,
            task,
        })
    }

    /// The URL ffmpeg opens. It names only the loopback port and path.
    pub(crate) fn local_url(&self) -> &str {
        &self.local_url
    }

    /// The last failure fetching the stream, redacted, if there was one.
    pub(crate) fn upstream_error(&self) -> Option<String> {
        self.upstream_error
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }
}

impl Drop for LoopbackServer {
    fn drop(&mut self) {
        // Cancelling the accept task drops the listener and its JoinSet,
        // which aborts every open connection.
        self.task.abort();
    }
}

struct Upstream {
    session: Session,
    url: String,
    secret: String,
    error: UpstreamError,
}

impl Upstream {
    fn record_error(&self, message: String) {
        *self.error.lock().unwrap_or_else(PoisonError::into_inner) = Some(message);
    }
}

async fn serve(listener: std::net::TcpListener, upstream: Arc<Upstream>) {
    let Ok(listener) = TcpListener::from_std(listener) else {
        upstream.record_error("failed to open the loopback port for ffmpeg".to_owned());
        return;
    };
    let slots = Arc::new(Semaphore::new(MAX_CONNECTIONS));
    let mut connections = JoinSet::new();
    loop {
        tokio::select! {
            biased;
            _ = upstream.session.until_inactive() => return,
            accepted = listener.accept() => {
                let Ok((socket, _)) = accepted else {
                    // Out of descriptors, say. Do not spin while it lasts.
                    tokio::time::sleep(Duration::from_millis(50)).await;
                    continue;
                };
                // Reap finished connections so the set does not grow.
                while connections.try_join_next().is_some() {}
                let Ok(permit) = Arc::clone(&slots).try_acquire_owned() else {
                    drop(socket);
                    continue;
                };
                let upstream = Arc::clone(&upstream);
                connections.spawn(async move {
                    let _permit = permit;
                    let _ = handle_connection(socket, &upstream).await;
                });
            }
        }
    }
}

/// Reads a request head, up to and without the blank line that ends it.
/// `None` if the client sent more than [`MAX_REQUEST_HEAD`] bytes or closed
/// the connection first.
pub(crate) async fn read_request_head<R: AsyncRead + Unpin>(reader: &mut R) -> Option<Vec<u8>> {
    let mut head = Vec::with_capacity(1024);
    let mut buffer = [0u8; 1024];
    loop {
        let n = reader.read(&mut buffer).await.ok()?;
        if n == 0 {
            return None;
        }
        let search_from = head.len().saturating_sub(3);
        head.extend_from_slice(&buffer[..n]);
        if let Some(end) = head[search_from..]
            .windows(4)
            .position(|window| window == b"\r\n\r\n")
        {
            head.truncate(search_from + end);
            return Some(head);
        }
        if head.len() > MAX_REQUEST_HEAD {
            return None;
        }
    }
}

async fn refuse<W: AsyncWrite + Unpin>(socket: &mut W, status_line: &str) -> std::io::Result<()> {
    let response =
        format!("HTTP/1.1 {status_line}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n");
    socket.write_all(response.as_bytes()).await?;
    socket.shutdown().await
}

async fn handle_connection(mut socket: TcpStream, upstream: &Upstream) -> std::io::Result<()> {
    let head =
        match tokio::time::timeout(REQUEST_HEAD_TIMEOUT, read_request_head(&mut socket)).await {
            Ok(Some(head)) => head,
            Ok(None) => return refuse(&mut socket, "400 Bad Request").await,
            Err(_) => return Ok(()),
        };
    let range = match parse_request_head(&head, &upstream.secret) {
        Ok(range) => range,
        Err(refusal) => return refuse(&mut socket, refusal.status_line()).await,
    };

    let mut request = HTTP_CLIENT.get(&upstream.url).header(
        USER_AGENT,
        HeaderValue::from_static("cascadia-audio-win-mvp/0.1"),
    );
    if let Some(range) = range {
        request = request.header(RANGE, range.header_value());
    }
    let response = match tokio::time::timeout(HTTP_READ_TIMEOUT, request.send()).await {
        Ok(Ok(response)) => response,
        Ok(Err(err)) => {
            upstream.record_error(
                http_failure("request failed for stream URL", &upstream.url, &err).to_string(),
            );
            return refuse(&mut socket, "502 Bad Gateway").await;
        }
        Err(_) => {
            upstream.record_error(format!(
                "timed out waiting for a response from {}",
                redact_stream_url(&upstream.url)
            ));
            return refuse(&mut socket, "504 Gateway Timeout").await;
        }
    };

    let status = response.status();
    if status == StatusCode::RANGE_NOT_SATISFIABLE {
        // ffmpeg reads past the end this way. Not a stream failure.
        let head = response_head(status, response.headers(), false);
        socket.write_all(head.as_bytes()).await?;
        return socket.shutdown().await;
    }
    let response = match response.error_for_status() {
        Ok(response) if status.is_success() => response,
        Ok(_) => {
            upstream.record_error(format!(
                "stream returned unexpected status {status}: {}",
                redact_stream_url(&upstream.url)
            ));
            return refuse(&mut socket, "502 Bad Gateway").await;
        }
        Err(err) => {
            upstream.record_error(
                http_failure("stream returned non-success status", &upstream.url, &err).to_string(),
            );
            return refuse(&mut socket, "502 Bad Gateway").await;
        }
    };

    let head = response_head(status, response.headers(), true);
    socket.write_all(head.as_bytes()).await?;
    let mut body = response.bytes_stream();
    while let Some(chunk) = body.next().await {
        match chunk {
            Ok(chunk) => socket.write_all(&chunk).await?,
            Err(err) => {
                // Closing early tells ffmpeg the body was cut short, so it
                // reconnects from where it stopped.
                upstream.record_error(
                    http_failure("stream read failed", &upstream.url, &err).to_string(),
                );
                return Ok(());
            }
        }
    }
    socket.shutdown().await
}

#[cfg(test)]
mod tests {
    use super::*;

    const SECRET: &str = "0123456789abcdef";

    fn head(text: &str) -> Vec<u8> {
        text.replace('\n', "\r\n").into_bytes()
    }

    #[test]
    fn parses_the_range_ffmpeg_sends() {
        let request = head(
            "GET /0123456789abcdef HTTP/1.1\nUser-Agent: Lavf/61\nAccept: */*\nRange: bytes=1234-\nConnection: close\nHost: 127.0.0.1:5000\nIcy-MetaData: 1",
        );
        assert_eq!(
            parse_request_head(&request, SECRET),
            Ok(Some(ByteRange {
                start: 1234,
                end: None
            }))
        );
        let request = head("GET /0123456789abcdef HTTP/1.1\nrange:  bytes=0-99 ");
        assert_eq!(
            parse_request_head(&request, SECRET),
            Ok(Some(ByteRange {
                start: 0,
                end: Some(99)
            }))
        );
        assert_eq!(
            parse_request_head(&head("GET /0123456789abcdef HTTP/1.0"), SECRET),
            Ok(None)
        );
    }

    #[test]
    fn refuses_other_paths_methods_and_malformed_heads() {
        for (request, refusal) in [
            ("GET /0123456789abcdee HTTP/1.1", Refusal::NotFound),
            ("GET /0123456789abcdef0 HTTP/1.1", Refusal::NotFound),
            ("GET / HTTP/1.1", Refusal::NotFound),
            ("GET 0123456789abcdef HTTP/1.1", Refusal::NotFound),
            ("GET /0123456789abcdef?x HTTP/1.1", Refusal::NotFound),
            ("POST /0123456789abcdef HTTP/1.1", Refusal::MethodNotAllowed),
            ("HEAD /0123456789abcdef HTTP/1.1", Refusal::MethodNotAllowed),
            ("GET /0123456789abcdef HTTP/2", Refusal::BadRequest),
            ("GET /0123456789abcdef", Refusal::BadRequest),
            ("GET  /0123456789abcdef HTTP/1.1", Refusal::BadRequest),
            ("", Refusal::BadRequest),
            (
                "GET /0123456789abcdef HTTP/1.1\nno colon",
                Refusal::BadRequest,
            ),
            (
                "GET /0123456789abcdef HTTP/1.1\nRange: bytes=0-\nRange: bytes=5-",
                Refusal::BadRequest,
            ),
        ] {
            assert_eq!(
                parse_request_head(&head(request), SECRET),
                Err(refusal),
                "{request:?}"
            );
        }
    }

    #[test]
    fn drops_ranges_it_does_not_forward() {
        for value in [
            "bytes=-500",
            "bytes=0-1,5-9",
            "bytes=9-1",
            "bytes=+1-",
            "bytes=1-+5",
            "items=0-",
            "bytes=",
            "bytes=18446744073709551616-",
            "",
        ] {
            assert_eq!(parse_range(value.as_bytes()), None, "{value:?}");
        }
        assert_eq!(
            parse_range(b"BYTES=18446744073709551615-"),
            Some(ByteRange {
                start: u64::MAX,
                end: None
            })
        );
    }

    #[test]
    fn forwards_only_framing_headers() {
        let mut headers = HeaderMap::new();
        headers.insert(CONTENT_TYPE, HeaderValue::from_static("audio/mp4"));
        headers.insert(CONTENT_LENGTH, HeaderValue::from_static("10"));
        headers.insert(CONTENT_RANGE, HeaderValue::from_static("bytes 0-9/20"));
        headers.insert(
            "set-cookie",
            HeaderValue::from_static("session=SECRET; Path=/"),
        );
        headers.insert("location", HeaderValue::from_static("https://h/?token=x"));
        let head = response_head(StatusCode::PARTIAL_CONTENT, &headers, true);
        assert_eq!(
            head,
            "HTTP/1.1 206 Partial Content\r\ncontent-type: audio/mp4\r\ncontent-length: 10\r\ncontent-range: bytes 0-9/20\r\nConnection: close\r\n\r\n"
        );
        let head = response_head(StatusCode::RANGE_NOT_SATISFIABLE, &headers, false);
        assert_eq!(
            head,
            "HTTP/1.1 416 Range Not Satisfiable\r\nContent-Length: 0\r\ncontent-type: audio/mp4\r\ncontent-range: bytes 0-9/20\r\nConnection: close\r\n\r\n"
        );
    }
}
