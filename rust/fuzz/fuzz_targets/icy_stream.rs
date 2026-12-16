//! ICY metadata stripping in `ChannelSource`.
//!
//! The wire bytes are split into network chunks and read back with varying
//! buffer sizes. The audio must match a straight-line reference stripper no
//! matter where the chunk and read boundaries fall, and the end must stay
//! the end.

#![no_main]

use arbitrary::{Arbitrary, Unstructured};
use cascadia_audio_win_mvp::fuzzing::icy_read;
use libfuzzer_sys::fuzz_target;
use std::io::ErrorKind;

/// Strips ICY metadata from a whole stream in one pass.
fn reference(wire: &[u8], interval: Option<usize>) -> Vec<u8> {
    let Some(interval) = interval else {
        return wire.to_vec();
    };
    let mut audio = Vec::new();
    let mut at = 0usize;
    while at < wire.len() {
        let take = interval.min(wire.len() - at);
        audio.extend_from_slice(&wire[at..at + take]);
        at += take;
        if at >= wire.len() {
            break;
        }
        let metadata = usize::from(wire[at]) * 16;
        at = (at + 1 + metadata).min(wire.len());
    }
    audio
}

fn run(u: &mut Unstructured<'_>) -> arbitrary::Result<()> {
    let interval = match u8::arbitrary(u)? % 4 {
        0 => None,
        1 => Some(usize::from(u8::arbitrary(u)?).max(1)),
        2 => Some(usize::from(u16::arbitrary(u)?).max(1)),
        _ => Some(usize::arbitrary(u)?.max(1)),
    };
    let prebuffered = usize::from(u8::arbitrary(u)? % 8);
    let splits: Vec<u16> = Vec::arbitrary(u)?;
    let read_sizes: Vec<usize> = Vec::<u16>::arbitrary(u)?
        .into_iter()
        .map(|size| usize::from(size % 9000).max(1))
        .collect();
    let wire: &[u8] = u.bytes(u.len())?;

    let mut chunks = Vec::new();
    let mut rest = wire;
    for split in splits {
        let at = usize::from(split) % (rest.len() + 1);
        let (chunk, after) = rest.split_at(at);
        chunks.push(chunk.to_vec());
        rest = after;
    }
    chunks.push(rest.to_vec());

    let read = icy_read(&chunks, prebuffered, interval, &read_sizes);
    assert!(
        read.error.is_none() || read.error == Some(ErrorKind::UnexpectedEof),
        "unexpected error {:?}",
        read.error
    );
    assert_eq!(read.audio, reference(wire, interval));
    assert!(
        read.end_is_sticky,
        "a read after the end returned more data"
    );
    Ok(())
}

fuzz_target!(|data: &[u8]| {
    let _ = run(&mut Unstructured::new(data));
});
