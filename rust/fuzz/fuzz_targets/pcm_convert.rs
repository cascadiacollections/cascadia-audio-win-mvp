//! `F32leReader` (ffmpeg's pipe output, split at arbitrary byte boundaries)
//! and `remix_channels`.
//!
//! Decoding is split-invariant and round-trips to the same bytes. Remixing
//! gives whole frames, never NaN or infinity from finite input, and a
//! stereo-to-mono sample lies between its two inputs.

#![no_main]

use arbitrary::{Arbitrary, Unstructured};
use cascadia_audio_win_mvp::fuzzing::{f32le_decode, remix_channels};
use libfuzzer_sys::fuzz_target;

fn run(u: &mut Unstructured<'_>) -> arbitrary::Result<()> {
    let splits: Vec<u8> = Vec::arbitrary(u)?;
    let input_channels = usize::from(u8::arbitrary(u)? % 12);
    let output_channels = usize::from(u8::arbitrary(u)? % 12);
    let bytes: &[u8] = u.bytes(u.len())?;

    let mut pieces = Vec::new();
    let mut rest = bytes;
    for split in splits {
        let at = usize::from(split) % (rest.len() + 1);
        let (piece, after) = rest.split_at(at);
        pieces.push(piece);
        rest = after;
    }
    pieces.push(rest);

    let whole = f32le_decode(&[bytes]);
    let split = f32le_decode(&pieces);
    assert_eq!(whole.len(), bytes.len() / 4);
    assert_eq!(
        whole.iter().map(|s| s.to_bits()).collect::<Vec<_>>(),
        split.iter().map(|s| s.to_bits()).collect::<Vec<_>>()
    );

    let encoded: Vec<u8> = whole.iter().flat_map(|s| s.to_le_bytes()).collect();
    assert_eq!(encoded, bytes[..bytes.len() / 4 * 4], "f32le round trip");

    let remixed = remix_channels(&whole, input_channels, output_channels);
    if input_channels > 0 && output_channels > 0 {
        for (frame, out) in whole
            .chunks_exact(input_channels)
            .zip(remixed.chunks_exact(output_channels))
        {
            if frame.iter().all(|s| s.is_finite()) {
                assert!(
                    out.iter().all(|s| s.is_finite()),
                    "{frame:?} remixed to {out:?}"
                );
            }
            if (input_channels, output_channels) == (2, 1) && !frame.iter().any(|s| s.is_nan()) {
                let (low, high) = (frame[0].min(frame[1]), frame[0].max(frame[1]));
                assert!(
                    out[0] >= low && out[0] <= high,
                    "{frame:?} mixed to {out:?}"
                );
            }
        }
    }
    if input_channels == 0 || output_channels == 0 {
        assert!(remixed.is_empty());
    } else if input_channels == output_channels {
        assert_eq!(remixed.len(), whole.len());
    } else {
        assert_eq!(
            remixed.len(),
            whole.len() / input_channels * output_channels
        );
    }
    Ok(())
}

fuzz_target!(|data: &[u8]| {
    let _ = run(&mut Unstructured::new(data));
});
