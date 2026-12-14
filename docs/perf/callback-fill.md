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

divan does not report percentiles, so `cargo bench` also times 200,000 single calls. Each sample includes one `Instant::now` pair (about 20 ns). In the uncontended cases the ring is refilled with one callback's worth before each call, untimed. In `fill_output_contended` a producer thread pushes chunks of 1 to 64 samples into a 2^20-sample ring, so the callback's counter decrements race the producer's increments. Calls are 10 µs apart (untimed). The contended reads are slower mostly because the samples were just written on another core and come out of shared cache.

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

## Follow-up: counters without compare-exchange

The callback subtracts from `BUFFERED_SAMPLES` and `QUEUED_BUFFERS` with a compare-exchange loop that stops at zero. The loop is lock-free, not wait-free. It retries whenever the producer's increment or a session reset lands between its load and its exchange, so under contention a callback's step count is bounded only by how often the producer pushes.

The floor exists because the counters are process-wide and `Session::begin` zeroes them while an old callback may still be subtracting. Each queue could instead own two monotonic counters, both written by a single thread: `pushed` by the producer and `consumed` by the callback. Both become plain `fetch_add` or `store` operations with no retry. Telemetry would read the active queue's `pushed - consumed`. A reset would replace the active queue instead of zeroing shared counters, so leftovers from a dropped queue, a stale producer, or a reconnect could no longer leak into the next session. That changes how telemetry finds the active queue, so it is a separate change from this fix.
