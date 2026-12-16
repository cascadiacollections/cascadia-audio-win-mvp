//! The Symphonia path end to end, minus the output device: network chunks
//! through `ChannelSource` (with ICY stripping when an interval is set), the
//! format probe, and the decode loop into the PCM ring.
//!
//! Any panic, hang, or runaway allocation here would happen on a live
//! stream a server controls.

#![no_main]

use cascadia_audio_win_mvp::fuzzing::decode_stream;
use libfuzzer_sys::fuzz_target;

const CONTENT_TYPES: [Option<&str>; 5] = [
    None,
    Some("audio/mpeg"),
    Some("audio/ogg"),
    Some("audio/aac"),
    Some("application/octet-stream"),
];

fuzz_target!(|data: &[u8]| {
    let Some((&control, body)) = data.split_first() else {
        return;
    };
    let content_type = CONTENT_TYPES[usize::from(control & 0x7) % CONTENT_TYPES.len()];
    // Most runs feed a plain stream; some add ICY framing on top.
    let icy_interval = match control >> 3 {
        0 => Some(16),
        1 => Some(1024),
        _ => None,
    };
    let chunks: Vec<Vec<u8>> = body.chunks(1500).map(<[u8]>::to_vec).collect();
    let _ = decode_stream(&chunks, icy_interval, content_type);
});
