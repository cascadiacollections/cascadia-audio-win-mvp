//! Header and first-chunk sniffing: `icy-metaint` parsing and the codec
//! classifier, which decides whether ffmpeg gets a pipe or the loopback
//! server. Both run on server-controlled headers before any decode.

#![no_main]

use arbitrary::{Arbitrary, Unstructured};
use cascadia_audio_win_mvp::fuzzing::{classify, parse_icy_metaint};
use libfuzzer_sys::fuzz_target;

fn run(u: &mut Unstructured<'_>) -> arbitrary::Result<()> {
    let metaint: Option<&str> = Option::arbitrary(u)?;
    let content_type: Option<&str> = Option::arbitrary(u)?;
    let url: &str = <&str>::arbitrary(u)?;
    let sniff: Option<&[u8]> = Option::arbitrary(u)?;

    if let Some(interval) = parse_icy_metaint(metaint) {
        assert!(interval > 0);
        assert_eq!(
            metaint.map(|value| value.trim().parse::<usize>().ok()),
            Some(Some(interval))
        );
    }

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
