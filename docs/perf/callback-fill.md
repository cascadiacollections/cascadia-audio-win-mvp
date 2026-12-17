# Callback fill baseline

`copy_into` copies queued `f32` samples into one device buffer and applies volume. `fill_output` is what both output streams run per callback: `copy_into`, then the playback telemetry (underruns, buffered samples, queued chunks, latency). Measured with `cargo bench --bench callback_fill` in `rust/` (optimized bench profile) on one shared 4-vCPU Linux x86_64 container. CI compiles the bench with `cargo bench --no-run` and does not record new numbers.

## divan

Stereo `f32`, 100 samples. Building the queue and dropping it afterwards are outside the timed section. Earlier baselines moved the queue into the timed closure, so they also timed dropping it; that is why they read higher.

| Bench | Frames | Fastest | Median | Mean | Slowest |
| --- | --- | --- | --- | --- | --- |
| `callback_fill` (`copy_into`) | 480 | 168.4 ns | 172.5 ns | 187.5 ns | 1.195 µs |
| `callback_fill` (`copy_into`) | 1024 | 335.8 ns | 349.0 ns | 367.2 ns | 1.924 µs |
| `fill_output` | 480 | 172.9 ns | 179.3 ns | 180.0 ns | 214.6 ns |
| `fill_output` | 1024 | 328.8 ns | 354.5 ns | 357.0 ns | 408.7 ns |

## Per-call percentiles

divan does not report percentiles, so `cargo bench` also times 200,000 single calls. Each sample includes one `Instant::now` pair (about 20 ns). In the uncontended cases the ring is refilled with one callback's worth before each call, untimed. In `fill_output_contended` a producer thread pushes chunks of 1 to 64 samples into a 2^20-sample ring, so the callback updates the telemetry while the producer keeps counting new chunks. Calls are 10 µs apart (untimed). The contended reads are slower mostly because the samples were just written on another core and come out of shared cache.

| Case | Frames | Median | p95 | p99 | Worst |
| --- | --- | --- | --- | --- | --- |
| `copy_into` | 480 | 122 ns | 128 ns | 171 ns | 126 µs |
| `fill_output` | 480 | 146 ns | 151 ns | 168 ns | 71 µs |
| `fill_output_contended` (99.6% full) | 480 | 801 ns | 1.27 µs | 1.74 µs | 1.1 ms |
| `copy_into` | 1024 | 191 ns | 197 ns | 229 ns | 122 µs |
| `fill_output` | 1024 | 215 ns | 220 ns | 250 ns | 48 µs |
| `fill_output_contended` (70.6% full) | 1024 | 1.38 µs | 2.10 µs | 3.05 µs | 590 µs |

"Full" is the share of contended calls that found a whole callback's worth queued; the rest were short reads. Worst-case times on this host come from the thread being preempted, not from the callback. They vary by an order of magnitude between runs and say nothing about a real-time audio thread on Windows.

## Counter publication fix

Counting a chunk before its length record is committed changed none of these numbers beyond run-to-run noise. Same harness and host, before the fix → after:

| Case | Frames | Median | p95 | p99 |
| --- | --- | --- | --- | --- |
| `fill_output` | 480 | 147 → 146 ns | 152 → 151 ns | 167 → 168 ns |
| `fill_output` | 1024 | 215 → 215 ns | 218 → 220 ns | 237 → 250 ns |
| `fill_output_contended` | 480 | 798 → 801 ns | 1.28 → 1.27 µs | 1.79 → 1.74 µs |
| `fill_output_contended` | 1024 | 1.37 → 1.38 µs | 2.13 → 2.10 µs | 3.08 → 3.05 µs |

## Per-queue counters

Each queue now keeps its own running totals: `pushed`, written only by the producer, and `consumed`, written only by the callback. The telemetry reports their difference for the current session's newest queue. Each side updates its totals with a load and a store on its own cache line, so the callback no longer runs the compare-exchange loop on counters the producer also writes. Its telemetry work is now a fixed number of steps.

Same harness, on a different host from the tables above (a faster 4-vCPU container). The before and after binaries were run alternately, three times each; the ranges are the lowest and highest of the three runs.

| Case | Frames | Median before | Median after | p99 before | p99 after |
| --- | --- | --- | --- | --- | --- |
| `copy_into` (unchanged code) | 480 | 103 ns | 103 ns | 126–140 ns | 120–137 ns |
| `copy_into` (unchanged code) | 1024 | 162–163 ns | 161–162 ns | 178–202 ns | 178–214 ns |
| `fill_output` | 480 | 123–124 ns | 111 ns | 148–162 ns | 120–149 ns |
| `fill_output` | 1024 | 183 ns | 168–169 ns | 195–226 ns | 186–215 ns |
| `fill_output_contended` | 480 | 804–879 ns | 811–863 ns | 1.51–1.97 µs | 1.70–1.95 µs |
| `fill_output_contended` | 1024 | 1.19–1.44 µs | 1.25–1.46 µs | 2.79–3.49 µs | 2.95–3.12 µs |

The telemetry share of an uncontended callback drops from about 20 ns to about 8 ns. With a producer pushing alongside, the cost is dominated by reading samples just written on another core, and the change is within run-to-run noise.
