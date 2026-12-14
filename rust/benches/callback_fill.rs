//! Cost of one realtime callback fill. The timed section is only `copy_into`.

use cascadia_audio_win_mvp::{pcm_queue_with_capacity, PcmConsumer, PcmProducer};

fn main() {
    divan::main();
}

#[divan::bench(args = [480usize, 1024])]
fn callback_fill(bencher: divan::Bencher, frames: usize) {
    let samples = frames * 2;
    bencher
        .with_inputs(move || {
            let (mut producer, consumer) = pcm_queue_with_capacity(samples.max(2));
            let pcm = vec![0.25f32; samples];
            assert!(producer.push(&pcm, || true));
            let output = vec![0.0f32; samples];
            (producer, consumer, output)
        })
        .bench_local_values(
            |(_producer, mut consumer, mut output): (PcmProducer, PcmConsumer, Vec<f32>)| {
                consumer.copy_into(&mut output, 0.8);
            },
        );
}
