//! The SPSC PCM ring between the decoder and the output callback.
//!
//! A producer thread pushes numbered samples in chunks of arbitrary size
//! while this thread drains them with arbitrary callback sizes. Every sample
//! must come out once, in order, the ring must not stall while both sides
//! are running, and the buffered/queued counters must end at zero.

#![no_main]

use arbitrary::{Arbitrary, Unstructured};
use cascadia_audio_win_mvp::fuzzing::{fill_samples, queue_counters, reset_queue_counters};
use cascadia_audio_win_mvp::pcm_queue_with_capacity;
use libfuzzer_sys::fuzz_target;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

/// Samples are numbered, and f32 holds integers exactly up to 2^24.
const MAX_TOTAL: usize = 1 << 22;
/// Both sides run the whole time, so a ring that makes no progress for
/// this long is stuck, not slow.
const STALL: Duration = Duration::from_secs(5);

fn run(u: &mut Unstructured<'_>) -> arbitrary::Result<()> {
    let capacity = usize::from(u16::arbitrary(u)?);
    let chunks: Vec<usize> = Vec::<u16>::arbitrary(u)?
        .into_iter()
        .map(|size| usize::from(size) % 40_000)
        .collect();
    let callbacks: Vec<usize> = Vec::<u16>::arbitrary(u)?
        .into_iter()
        .map(|size| usize::from(size % 8192).max(1))
        .collect();
    let total: usize = chunks.iter().sum();
    // A full ring makes the producer sleep 1 ms, so a 2-sample ring moving
    // millions of samples took 10-20 s a run (3 runs/s) without being
    // stuck. The engine's rings hold at least two 16 Ki pushes. Bound the
    // number of ring-fulls instead of skipping tiny rings.
    if total > MAX_TOTAL || total / capacity.max(2) > 2_048 {
        return Ok(());
    }

    reset_queue_counters();
    let (mut producer, mut consumer) = pcm_queue_with_capacity(capacity);
    let stop = Arc::new(AtomicBool::new(false));
    let producer_stop = Arc::clone(&stop);
    let producer_thread = std::thread::spawn(move || {
        let mut next = 0usize;
        for size in chunks {
            let pcm: Vec<f32> = (next..next + size).map(|n| n as f32).collect();
            if !producer.push(&pcm, || !producer_stop.load(Ordering::Relaxed)) {
                return false;
            }
            next += size;
        }
        true
    });

    let mut received = Vec::with_capacity(total);
    let mut sizes = callbacks.iter().copied().cycle();
    let mut output = Vec::new();
    let mut last_progress = Instant::now();
    loop {
        output.resize(sizes.next().unwrap_or(512), -1.0);
        let fill = consumer.fill_output(&mut output, 1.0, 48_000, 2);
        let (samples, _gap, drained) = fill_samples(&fill);
        let samples = usize::try_from(samples).expect("fits");
        assert!(
            output[samples..].iter().all(|&s| s == 0.0),
            "short read is not silence"
        );
        received.extend_from_slice(&output[..samples]);
        if drained {
            break;
        }
        if samples > 0 {
            last_progress = Instant::now();
        } else {
            if last_progress.elapsed() > STALL {
                stop.store(true, Ordering::Relaxed);
                let _ = producer_thread.join();
                panic!(
                    "ring stalled: capacity {capacity}, {} of {total} samples out",
                    received.len()
                );
            }
            std::thread::yield_now();
        }
    }
    assert!(producer_thread.join().expect("producer thread"));

    assert_eq!(received.len(), total);
    for (index, &sample) in received.iter().enumerate() {
        assert_eq!(sample, index as f32, "sample {index} out of order");
    }
    assert_eq!(queue_counters(), (0, 0), "counters left behind");
    Ok(())
}

fuzz_target!(|data: &[u8]| {
    let _ = run(&mut Unstructured::new(data));
});
