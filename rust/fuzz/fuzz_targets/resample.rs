//! Sample-rate conversion in the Symphonia path. The stream's rate comes
//! from the server, so any rate and any packet split must be safe.
//!
//! Properties: the output does not depend on how the input was split into
//! packets; `n` frames give exactly `ceil((n - 1) * to / from)` frames, so
//! there is no drift; each output sample lies between the two input
//! samples it was interpolated from, so finite input never gives NaN or
//! infinity; rates outside real audio are refused; and a rate change
//! mid-stream starts over cleanly.

#![no_main]

use arbitrary::{Arbitrary, Unstructured};
use cascadia_audio_win_mvp::fuzzing::{Resampler, STREAM_RATES};
use libfuzzer_sys::fuzz_target;

fn rate(u: &mut Unstructured<'_>) -> arbitrary::Result<u32> {
    // Mostly real rates, sometimes anything at all.
    Ok(match u8::arbitrary(u)? % 4 {
        0 => u32::arbitrary(u)?,
        _ => u.int_in_range(*STREAM_RATES.start()..=*STREAM_RATES.end())?,
    })
}

fn bits(samples: &[f32]) -> Vec<u32> {
    samples.iter().map(|s| s.to_bits()).collect()
}

fn run(u: &mut Unstructured<'_>) -> arbitrary::Result<()> {
    let from = rate(u)?;
    let to = u.int_in_range(1..=*STREAM_RATES.end())?;
    let channels = usize::from(u8::arbitrary(u)? % 8) + 1;
    let splits: Vec<u8> = Vec::arbitrary(u)?;
    let input: Vec<f32> = Vec::<u32>::arbitrary(u)?
        .into_iter()
        .map(f32::from_bits)
        .collect();
    let input = &input[..input.len() / channels * channels];
    let frames = (input.len() / channels) as u64;

    let Some(whole) = Resampler::default().process(input, channels, from, to) else {
        assert!(!STREAM_RATES.contains(&from), "{from} Hz refused");
        return Ok(());
    };
    assert!(STREAM_RATES.contains(&from), "{from} Hz accepted");

    let mut resampler = Resampler::default();
    let mut split = Vec::new();
    let mut rest = input;
    for frames in splits {
        let take = (usize::from(frames) * channels).min(rest.len());
        let (piece, after) = rest.split_at(take);
        split.extend(
            resampler
                .process(piece, channels, from, to)
                .expect("same rates"),
        );
        rest = after;
    }
    split.extend(
        resampler
            .process(rest, channels, from, to)
            .expect("same rates"),
    );
    assert_eq!(bits(&whole), bits(&split), "split changed the output");

    if from == to {
        assert_eq!(bits(&whole), bits(input));
    } else {
        let expected = if frames == 0 {
            0
        } else {
            ((frames - 1) * u64::from(to)).div_ceil(u64::from(from))
        };
        assert_eq!(whole.len() as u64, expected * channels as u64);
        let (from, to) = (u64::from(from), u64::from(to));
        for (k, frame) in whole.chunks_exact(channels).enumerate() {
            let index = (k as u64 * from / to) as usize;
            let a = &input[index * channels..][..channels];
            let b = &input[(index + 1) * channels..][..channels];
            for ((&out, &a), &b) in frame.iter().zip(a).zip(b) {
                if a.is_finite() && b.is_finite() {
                    assert!(
                        out.is_finite() && out >= a.min(b) && out <= a.max(b),
                        "{a} and {b} gave {out}"
                    );
                }
            }
        }
    }

    // A new rate mid-stream restarts from that packet, as a fresh
    // resampler would.
    let next = rate(u)?;
    if next == from {
        return Ok(());
    }
    let fresh = Resampler::default().process(input, channels, next, to);
    let switched = resampler.process(input, channels, next, to);
    assert_eq!(fresh.map(|s| bits(&s)), switched.map(|s| bits(&s)));
    Ok(())
}

fuzz_target!(|data: &[u8]| {
    let _ = run(&mut Unstructured::new(data));
});
