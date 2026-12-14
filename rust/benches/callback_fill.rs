//! Cost of one realtime callback fill.
//!
//! - `callback_fill` times only `copy_into`. The queue is built and dropped
//!   outside the timed section.
//! - `fill_output` times `fill_output`, which is `copy_into` plus the playback
//!   telemetry both output streams update.
//!
//! divan reports fastest, median, mean and slowest. Under `cargo bench` a
//! second pass times each call on its own and prints the median, p95, p99
//! and worst call; each sample includes one `Instant::now` pair. That pass
//! also runs `fill_output_contended`: `fill_output` while a producer thread
//! pushes chunks of 1 to 64 samples, so the callback's counter decrements
//! race the producer's increments on the same counters. Calls are spaced
//! out (untimed) so the producer can refill the ring between them, and the
//! report gives the share of calls that found a full callback's worth.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use cascadia_audio_win_mvp::{pcm_queue_with_capacity, PcmConsumer, PcmProducer};

const FRAMES: [usize; 2] = [480, 1024];

fn main() {
    divan::main();
    if std::env::args().any(|arg| arg == "--bench") {
        percentiles();
    }
}

/// A queue holding one callback's worth of stereo samples.
fn one_callback(frames: usize) -> (PcmProducer, PcmConsumer, Vec<f32>) {
    let samples = frames * 2;
    let (mut producer, consumer) = pcm_queue_with_capacity(samples.max(2));
    let pcm = vec![0.25f32; samples];
    assert!(producer.push(&pcm, || true));
    (producer, consumer, vec![0.0f32; samples])
}

#[divan::bench(args = FRAMES)]
fn callback_fill(bencher: divan::Bencher, frames: usize) {
    bencher
        .with_inputs(move || one_callback(frames))
        .bench_local_refs(
            |(_producer, consumer, output): &mut (PcmProducer, PcmConsumer, Vec<f32>)| {
                consumer.copy_into(output, 0.8);
            },
        );
}

#[divan::bench(args = FRAMES)]
fn fill_output(bencher: divan::Bencher, frames: usize) {
    bencher
        .with_inputs(move || one_callback(frames))
        .bench_local_refs(
            |(_producer, consumer, output): &mut (PcmProducer, PcmConsumer, Vec<f32>)| {
                consumer.fill_output(output, 0.8, 48_000, 2);
            },
        );
}

/// A producer thread that keeps the ring topped up with chunks of 1 to 64
/// samples, so it bumps the telemetry counters as often as it can.
struct BusyProducer {
    stop: Arc<AtomicBool>,
    thread: Option<JoinHandle<()>>,
}

impl BusyProducer {
    fn start(mut producer: PcmProducer) -> Self {
        let stop = Arc::new(AtomicBool::new(false));
        let thread = {
            let stop = Arc::clone(&stop);
            std::thread::spawn(move || {
                let pcm = [0.25f32; 64];
                let mut size = 1;
                while producer.push(&pcm[..size], || !stop.load(Ordering::Relaxed)) {
                    size = size % 64 + 1;
                }
            })
        };
        Self {
            stop,
            thread: Some(thread),
        }
    }
}

impl Drop for BusyProducer {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Relaxed);
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

/// A consumer whose producer is pushing, with the ring already full.
fn contended(frames: usize) -> (BusyProducer, PcmConsumer, Vec<f32>) {
    // Large enough that the producer's 1 ms backoff on a full ring does not
    // let the callback empty it.
    let (producer, consumer) = pcm_queue_with_capacity(1 << 20);
    let busy = BusyProducer::start(producer);
    std::thread::sleep(Duration::from_millis(50));
    (busy, consumer, vec![0.0f32; frames * 2])
}

const CALLS: usize = 200_000;

fn percentiles() {
    println!();
    println!("per-call timings, {CALLS} calls each (ns)");
    println!(
        "{:<28} {:>6} {:>8} {:>8} {:>8} {:>9}",
        "case", "frames", "median", "p95", "p99", "worst"
    );
    for frames in FRAMES {
        report(
            "copy_into",
            frames,
            uncontended(frames, |c, o| {
                c.copy_into(o, 0.8);
            }),
        );
        report(
            "fill_output",
            frames,
            uncontended(frames, |c, o| {
                c.fill_output(o, 0.8, 48_000, 2);
            }),
        );
        let (times, full) = contended_calls(frames);
        report("fill_output_contended", frames, times);
        println!(
            "  {:.1}% of contended calls were full",
            full as f64 * 100.0 / CALLS as f64
        );
    }
}

/// Times `call` on a ring refilled with one callback's samples before each
/// call. The refill is not timed.
fn uncontended(frames: usize, mut call: impl FnMut(&mut PcmConsumer, &mut [f32])) -> Vec<u64> {
    let samples = frames * 2;
    let (mut producer, mut consumer) = pcm_queue_with_capacity(samples);
    let pcm = vec![0.25f32; samples];
    let mut output = vec![0.0f32; samples];
    let mut times = Vec::with_capacity(CALLS);
    for _ in 0..CALLS {
        assert!(producer.push(&pcm, || true));
        let start = Instant::now();
        call(&mut consumer, &mut output);
        times.push(start.elapsed().as_nanos() as u64);
    }
    times
}

/// Untimed gap between contended calls, for the producer to refill the ring.
const CONTENDED_GAP: Duration = Duration::from_micros(10);

fn contended_calls(frames: usize) -> (Vec<u64>, usize) {
    let (_busy, mut consumer, mut output) = contended(frames);
    let mut times = Vec::with_capacity(CALLS);
    let mut full = 0;
    for _ in 0..CALLS {
        let start = Instant::now();
        divan::black_box(consumer.fill_output(&mut output, 0.8, 48_000, 2));
        times.push(start.elapsed().as_nanos() as u64);
        // A short read leaves silence at the end of the buffer.
        if output.last().is_some_and(|&sample| sample != 0.0) {
            full += 1;
        }
        let paused = Instant::now();
        while paused.elapsed() < CONTENDED_GAP {
            std::hint::spin_loop();
        }
    }
    (times, full)
}

fn report(case: &str, frames: usize, mut times: Vec<u64>) {
    times.sort_unstable();
    let at = |q: f64| times[((times.len() - 1) as f64 * q) as usize];
    println!(
        "{case:<28} {frames:>6} {:>8} {:>8} {:>8} {:>9}",
        at(0.5),
        at(0.95),
        at(0.99),
        times[times.len() - 1]
    );
}
