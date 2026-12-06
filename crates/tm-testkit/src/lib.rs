//! Shared loopback HTTP test servers and deterministic fixtures used only as
//! dev-dependencies across workspace tests.

#![allow(clippy::expect_used, clippy::unwrap_used, clippy::panic)]

use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::thread;
use std::time::Duration;

use tokio::io::AsyncReadExt;

/// Deterministic 256-bit test key (64 hex chars).
pub const KEY_HEX: &str = "000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f";

/// Distinct second 256-bit test key (64 hex chars).
pub const OTHER_KEY_HEX: &str = "ffeeddccbbaa99887766554433221100ffeeddccbbaa99887766554433221100";

/// Builds a UTC [`time::OffsetDateTime`] from Unix seconds.
#[must_use]
pub fn ts(unix_seconds: i64) -> time::OffsetDateTime {
    time::OffsetDateTime::from_unix_timestamp(unix_seconds).expect("valid test timestamp")
}

/// Raw HTTP request captured by a loopback test server.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CapturedRequest {
    pub raw: String,
    pub head: String,
    pub body: String,
}

/// Reads a single HTTP/1.1 request (headers + `Content-Length` body) from a
/// blocking [`TcpStream`].
#[must_use]
pub fn read_http_request(stream: &mut TcpStream) -> String {
    let _ = stream.set_read_timeout(Some(Duration::from_secs(5)));
    let mut raw = Vec::new();
    let mut buf = [0_u8; 4096];
    let mut header_end = None;
    let mut content_length = 0_usize;

    loop {
        match stream.read(&mut buf) {
            Ok(0) => break,
            Ok(read) => {
                raw.extend_from_slice(&buf[..read]);
                if header_end.is_none() {
                    if let Some(pos) = raw.windows(4).position(|window| window == b"\r\n\r\n") {
                        header_end = Some(pos + 4);
                        let headers = String::from_utf8_lossy(&raw[..pos]);
                        content_length = parse_content_length(&headers);
                    }
                }
                if let Some(end) = header_end {
                    if raw.len() >= end + content_length {
                        break;
                    }
                }
            }
            Err(error)
                if matches!(
                    error.kind(),
                    std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut
                ) =>
            {
                break;
            }
            Err(_) => break,
        }
    }

    String::from_utf8_lossy(&raw).into_owned()
}

/// Async equivalent of [`read_http_request`] for `tokio::net::TcpStream`.
pub async fn read_http_request_async(stream: &mut tokio::net::TcpStream) -> CapturedRequest {
    let mut raw = Vec::new();
    let mut buf = [0_u8; 4096];
    let mut header_end = None;
    let mut content_length = 0_usize;

    loop {
        let Ok(Ok(read)) =
            tokio::time::timeout(Duration::from_secs(5), stream.read(&mut buf)).await
        else {
            break;
        };
        if read == 0 {
            break;
        }
        raw.extend_from_slice(&buf[..read]);
        if header_end.is_none() {
            if let Some(pos) = raw.windows(4).position(|window| window == b"\r\n\r\n") {
                header_end = Some(pos + 4);
                let headers = String::from_utf8_lossy(&raw[..pos]);
                content_length = parse_content_length(&headers);
            }
        }
        if let Some(end) = header_end {
            if raw.len() >= end + content_length {
                break;
            }
        }
    }

    let full = String::from_utf8_lossy(&raw).into_owned();
    let (head, body) = match header_end {
        Some(end) if end <= full.len() => (full[..end].to_string(), full[end..].to_string()),
        _ => (full.clone(), String::new()),
    };
    CapturedRequest {
        raw: full,
        head,
        body,
    }
}

fn parse_content_length(headers: &str) -> usize {
    headers
        .lines()
        .find_map(|line| {
            let (name, value) = line.split_once(':')?;
            if name.eq_ignore_ascii_case("content-length") {
                value.trim().parse::<usize>().ok()
            } else {
                None
            }
        })
        .unwrap_or(0)
}

/// Formats an HTTP/1.1 JSON response with `Content-Length` and `Connection: close`.
#[must_use]
pub fn json_response(status: &str, body: &str) -> Vec<u8> {
    format!(
        "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    )
    .into_bytes()
}

/// Formats an empty HTTP/1.1 response with `Content-Length: 0` and `Connection: close`.
#[must_use]
pub fn empty_response(status: &str) -> Vec<u8> {
    format!("HTTP/1.1 {status}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n").into_bytes()
}

/// Spawns a blocking loopback server that answers `responses.len()` connections
/// in order and returns the base URL plus a join handle yielding all captured
/// raw requests.
#[must_use]
pub fn spawn_scripted_server(responses: Vec<Vec<u8>>) -> (String, thread::JoinHandle<Vec<String>>) {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind scripted test server");
    let address = listener.local_addr().expect("scripted server local addr");
    let handle = thread::spawn(move || {
        let mut requests = Vec::with_capacity(responses.len());
        for response in responses {
            let (mut stream, _) = listener.accept().expect("accept scripted connection");
            requests.push(read_http_request(&mut stream));
            stream
                .write_all(&response)
                .expect("write scripted response");
            let _ = stream.flush();
        }
        requests
    });
    (format!("http://{address}"), handle)
}
