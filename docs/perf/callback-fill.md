# Callback fill baseline

`copy_into` copies queued `f32` samples into one device buffer and applies volume. The timed section does not include allocating the buffer or refilling the ring. Measured with `cargo bench` in `rust/` (divan, optimized bench profile) on one Linux x86_64 host. CI compiles the bench with `cargo bench --no-run` and does not record new numbers.

Stereo `f32`, 100 samples, 800 iterations:

| Frames | Fastest | Median | Mean | Slowest |
| --- | --- | --- | --- | --- |
| 480 | 357.5 ns | 379.4 ns | 387.9 ns | 1.15 µs |
| 1024 | 1.346 µs | 1.961 µs | 2.057 µs | 3.552 µs |

480 frames is 960 samples (about 0.40 ns/sample at the median). 1024 frames is 2048 samples (about 0.96 ns/sample at the median).
