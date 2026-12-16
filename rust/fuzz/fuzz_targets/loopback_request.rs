//! The loopback server's request parsing. Any local process can connect to
//! the port ffmpeg reads MP4 from, so the head reader, the request-line and
//! path check, and the `Range` parser all take untrusted bytes.

#![no_main]

use arbitrary::Unstructured;
use cascadia_audio_win_mvp::fuzzing::{
    loopback_range, loopback_read_head, loopback_request, LOOPBACK_MAX_REQUEST_HEAD,
};
use libfuzzer_sys::fuzz_target;

const SECRET: &str = "5f0c2a9de1b34c7788a6f1e2d3c4b5a60718293a4b5c6d7e8f90a1b2c3d4e5f6";

/// The head a correct reader returns for a client that sends `chunks` and
/// closes: the bytes before the first blank line, if it arrives before the
/// reader has buffered more than the limit without one.
fn reference_head(chunks: &[Vec<u8>]) -> Option<Vec<u8>> {
    let mut received = Vec::new();
    for chunk in chunks {
        received.extend_from_slice(chunk);
        if let Some(end) = received.windows(4).position(|w| w == b"\r\n\r\n") {
            return Some(received[..end].to_vec());
        }
        if received.len() > LOOPBACK_MAX_REQUEST_HEAD {
            return None;
        }
    }
    None
}

fn check_range(value: &[u8]) {
    let Some((start, end)) = loopback_range(value) else {
        return;
    };
    let canonical = match end {
        Some(end) => {
            assert!(end >= start);
            format!("bytes={start}-{end}")
        }
        None => format!("bytes={start}-"),
    };
    // What is forwarded parses back to the same range.
    assert_eq!(loopback_range(canonical.as_bytes()), Some((start, end)));
}

fn run(u: &mut Unstructured<'_>) -> arbitrary::Result<()> {
    match u.int_in_range(0..=2)? {
        0 => {
            // Raw bytes, split into reads of 1..=1024 bytes.
            let mut chunks = Vec::new();
            while !u.is_empty() && chunks.len() < 64 {
                let len = u.int_in_range(1..=1024)?;
                let chunk = u.bytes(len.min(u.len()))?.to_vec();
                if chunk.is_empty() {
                    break;
                }
                chunks.push(chunk);
            }
            let head = loopback_read_head(&chunks);
            assert_eq!(head, reference_head(&chunks));
            if let Some(head) = head {
                assert!(head.len() <= LOOPBACK_MAX_REQUEST_HEAD + 1024);
                check_request(&head);
            }
        }
        1 => {
            let head: &[u8] = u.arbitrary()?;
            check_request(head);
        }
        _ => {
            // A well-formed request, with the path optionally changed.
            let method: &str = if u.arbitrary()? {
                "GET"
            } else {
                u.arbitrary()?
            };
            let mut path = format!("/{SECRET}").into_bytes();
            let tamper: Option<(usize, u8)> = u.arbitrary()?;
            if let Some((at, byte)) = tamper {
                let at = at % path.len();
                path[at] = byte;
            }
            let range: Option<&str> = u.arbitrary()?;
            let mut head = format!("{method} ").into_bytes();
            head.extend_from_slice(&path);
            head.extend_from_slice(b" HTTP/1.1\r\nHost: 127.0.0.1:1234\r\n");
            if let Some(range) = range {
                head.extend_from_slice(format!("Range: {range}\r\n").as_bytes());
            }
            let result = loopback_request(&head, SECRET);
            let path_ok = path == format!("/{SECRET}").as_bytes();
            if !path_ok
                && !method.contains([' ', '\n'])
                && !path.contains(&b' ')
                && !path.contains(&b'\n')
            {
                assert_eq!(result, Err(404));
            }
            if let Ok(parsed) = result {
                assert!(path_ok);
                assert_eq!(method, "GET");
                if let Some(range) = range {
                    if !range.contains(['\r', '\n']) {
                        assert_eq!(parsed, loopback_range(range.as_bytes().trim_ascii()));
                    }
                }
            }
            if let Some(range) = range {
                check_range(range.as_bytes());
            }
        }
    }
    Ok(())
}

/// Whatever the bytes, a request is served only on `GET /SECRET HTTP/1.x`.
fn check_request(head: &[u8]) {
    let result = loopback_request(head, SECRET);
    if let Ok(range) = result {
        let line_end = head.iter().position(|&b| b == b'\n').unwrap_or(head.len());
        let line = head[..line_end]
            .strip_suffix(b"\r")
            .unwrap_or(&head[..line_end]);
        let prefix = format!("GET /{SECRET} HTTP/1.");
        assert!(line.starts_with(prefix.as_bytes()));
        assert!(!line[prefix.len()..].contains(&b' '));
        if let Some((start, end)) = range {
            assert!(end.is_none_or(|end| end >= start));
        }
    } else {
        assert!(matches!(result, Err(400 | 404 | 405)));
    }
}

fuzz_target!(|data: &[u8]| {
    let _ = run(&mut Unstructured::new(data));
});
