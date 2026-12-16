//! Header and first-chunk sniffing: `icy-metaint` parsing (checked against
//! the 1-15 ASCII digit rule, with repeated headers that must agree) and the codec
//! classifier, which decides whether ffmpeg gets a pipe or the loopback
//! server. Both run on server-controlled headers before any decode.

#![no_main]

use arbitrary::{Arbitrary, Unstructured};
use cascadia_audio_win_mvp::fuzzing::{classify, parse_icy_metaint};
use libfuzzer_sys::fuzz_target;

/// One `icy-metaint` value as the sibling apps read it: 1 to 15 ASCII
/// digits between spaces or tabs, and not zero.
fn reference_value(value: &[u8]) -> Option<usize> {
    let text = std::str::from_utf8(value).ok()?;
    let digits = text.trim_matches([' ', '\t']);
    if digits.is_empty() || digits.len() > 15 || !digits.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    digits.parse::<usize>().ok().filter(|&n| n > 0)
}

fn run(u: &mut Unstructured<'_>) -> arbitrary::Result<()> {
    // Mostly digit-heavy values, so the accept path is reached often.
    let metaint: Vec<Vec<u8>> = (0..u.int_in_range(0..=3)?)
        .map(|_| -> arbitrary::Result<Vec<u8>> {
            let len = u.int_in_range(0..=20)?;
            (0..len)
                .map(|_| {
                    Ok(match u8::arbitrary(u)? % 8 {
                        0 => b' ',
                        1 => b'\t',
                        2 => u8::arbitrary(u)?,
                        _ => b'0' + u8::arbitrary(u)? % 10,
                    })
                })
                .collect()
        })
        .collect::<arbitrary::Result<_>>()?;
    let content_type: Option<&str> = Option::arbitrary(u)?;
    let url: &str = <&str>::arbitrary(u)?;
    let sniff: Option<&[u8]> = Option::arbitrary(u)?;

    // Every value must be valid and all must agree; otherwise no metadata.
    let values: Vec<&[u8]> = metaint.iter().map(Vec::as_slice).collect();
    let parsed: Vec<Option<usize>> = values.iter().map(|v| reference_value(v)).collect();
    let expected = match parsed.first() {
        Some(&Some(first)) if parsed.iter().all(|&p| p == Some(first)) => Some(first),
        _ => None,
    };
    assert_eq!(parse_icy_metaint(&values), expected, "{values:?}");

    let class = classify(content_type, url, sniff);
    // MP4 never reaches the pipe or Symphonia: by its first box, or by an
    // extension, which `open_route` also routes without probing.
    let mp4_box = sniff
        .and_then(|bytes| bytes.get(4..8))
        .is_some_and(|kind| matches!(kind, b"ftyp" | b"styp" | b"moov" | b"moof"));
    let path = url
        .split(['?', '#'])
        .next()
        .unwrap_or(url)
        .to_ascii_lowercase();
    if mp4_box || path.ends_with(".m4a") || path.ends_with(".mp4") {
        assert_eq!(class, 2);
    }
    // ADTS sync is elementary AAC unless the content type says MP4.
    if let Some(bytes) = sniff {
        let adts = bytes.len() >= 2 && bytes[0] == 0xFF && bytes[1] & 0xF6 == 0xF0;
        if adts {
            assert_ne!(class, 0);
        }
    }
    Ok(())
}

fuzz_target!(|data: &[u8]| {
    let _ = run(&mut Unstructured::new(data));
});
