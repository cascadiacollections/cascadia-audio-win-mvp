//! `F32leReader` (ffmpeg's pipe output, split at arbitrary byte boundaries)
//! and `remix_channels`.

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

    let remixed = remix_channels(&whole, input_channels, output_channels);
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
