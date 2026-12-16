//! The Symphonia path end to end, minus the output device: network chunks
//! through `ChannelSource` (with ICY stripping when an interval is set), the
//! format probe, the decode loop, channel remixing and sample-rate
//! conversion into the PCM ring, for a device of any common layout and rate.
//! Some runs unplug the device partway through.
//!
//! Any panic, hang, or runaway allocation here would happen on a live
//! stream a server controls.

#![no_main]

use cascadia_audio_win_mvp::fuzzing::{decode_stream, Device};
use libfuzzer_sys::fuzz_target;

const CONTENT_TYPES: [Option<&str>; 5] = [
    None,
    Some("audio/mpeg"),
    Some("audio/ogg"),
    Some("audio/aac"),
    Some("application/octet-stream"),
];

const DEVICE_RATES: [u32; 8] = [
    8_000, 22_050, 44_100, 48_000, 88_200, 96_000, 192_000, 384_000,
];

fuzz_target!(|data: &[u8]| {
    let [control, device, body @ ..] = data else {
        return;
    };
    let content_type = CONTENT_TYPES[usize::from(control & 0x7) % CONTENT_TYPES.len()];
    // Most runs feed a plain stream; some add ICY framing on top.
    let icy_interval = match control >> 3 {
        0 => Some(16),
        1 => Some(1024),
        _ => None,
    };
    let device = Device {
        channels: usize::from(device & 0x7) + 1,
        sample_rate: DEVICE_RATES[usize::from((device >> 3) & 0x7)],
        // Two runs in four unplug after a few callbacks' worth.
        unplug_after: match device >> 6 {
            0 => Some(0),
            1 => Some(4096),
            _ => None,
        },
    };
    let chunks: Vec<Vec<u8>> = body.chunks(1500).map(<[u8]>::to_vec).collect();
    let decoded = decode_stream(&chunks, icy_interval, content_type, &device);
    if let Some(Err(error)) = &decoded.result {
        // A failure must be one of the decode path's own errors. An
        // unplugged device is reported, never silently treated as the end.
        assert!(
            error.contains("audio output stopped")
                || error.contains("unsupported stream sample rate")
                || error.contains("format read error")
                || error.contains("decoder error")
                || error.contains("stream read failed"),
            "unexpected error: {error}"
        );
    }
    assert!(decoded.finite, "the callback got NaN or infinity");
    if device.unplug_after.is_none() {
        assert!(
            !matches!(&decoded.result, Some(Err(error)) if error.contains("audio output stopped")),
            "a device that never failed reported a fault"
        );
    }
});
