//! C ABI for live HTTP audio playback.
//!
//! Hosts call the `cascadia_audio_*` entry points through P/Invoke. Panics on
//! the session thread are caught so they cannot unwind across that boundary.

use std::collections::VecDeque;
use std::ffi::{CStr, OsStr};
use std::io::{
    BufReader, Error as IoError, ErrorKind, Read, Result as IoResult, Seek, SeekFrom, Write,
};
use std::os::raw::c_char;
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering};
use std::sync::mpsc::{self, Receiver, RecvTimeoutError};
use std::sync::{Arc, LazyLock, Mutex, MutexGuard, OnceLock, PoisonError};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use anyhow::{anyhow, Context, Result};
use bytes::Bytes;
use cpal::{
    traits::{DeviceTrait, HostTrait, StreamTrait},
    BufferSize,
};
use futures::{Stream, StreamExt};
use reqwest::header::{HeaderValue, CONTENT_TYPE};
use symphonia::core::codecs::audio::{AudioDecoder, AudioDecoderOptions};
use symphonia::core::codecs::CodecParameters;
use symphonia::core::errors::Error as SymphoniaError;
use symphonia::core::formats::probe::Hint;
use symphonia::core::formats::{FormatOptions, FormatReader, TrackType};
use symphonia::core::io::{MediaSource, MediaSourceStream};
use symphonia::core::meta::MetadataOptions;
use symphonia::default::{get_codecs, get_probe};
use tokio::sync::Notify;

mod loopback;
use loopback::LoopbackServer;

static PLAYING: AtomicBool = AtomicBool::new(false);
static VOLUME_BITS: AtomicU32 = AtomicU32::new(f32::to_bits(1.0));
static DECODED_PACKETS: AtomicU64 = AtomicU64::new(0);
static DECODE_ERRORS: AtomicU64 = AtomicU64::new(0);
static UNDERRUNS: AtomicU64 = AtomicU64::new(0);
static LATENCY_MS: AtomicU64 = AtomicU64::new(0);
static RECONNECTS: AtomicU64 = AtomicU64::new(0);
static PLAYBACK_STATE: AtomicU32 = AtomicU32::new(PlaybackState::Stopped as u32);
/// When the playback state last became `Playing`, or `None` while it is not.
static PLAYING_SINCE: Mutex<Option<Instant>> = Mutex::new(None);
static LAST_ERROR: LazyLock<Mutex<String>> = LazyLock::new(|| Mutex::new(String::new()));
static RUNTIME: LazyLock<tokio::runtime::Runtime> = LazyLock::new(|| {
    #[allow(
        clippy::expect_used,
        reason = "a static initializer cannot return the error, and playback cannot start without a runtime"
    )]
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .expect("failed to create tokio runtime")
});
/// Wakes network awaits when playback stops. A notify that lands before the
/// waiter is registered is covered by the poll in `Session::until_inactive`.
static STOP_NOTIFY: LazyLock<Notify> = LazyLock::new(Notify::new);
/// Shared by every open, including reconnects, so timeouts are not per call.
static HTTP_CLIENT: LazyLock<reqwest::Client> = LazyLock::new(|| {
    #[allow(
        clippy::expect_used,
        reason = "a static initializer cannot return the error, and every stream open uses this client"
    )]
    reqwest::Client::builder()
        .connect_timeout(HTTP_CONNECT_TIMEOUT)
        .read_timeout(HTTP_READ_TIMEOUT)
        .build()
        .expect("failed to build HTTP client")
});

/// Generation of the most recently started playback session. A session that
/// has been stopped and superseded by a newer start keeps its old generation,
/// so its threads can tell they no longer own the global playback state.
static GENERATION: AtomicU64 = AtomicU64::new(0);
/// Generation of the session most recently stopped by `cascadia_audio_stop`.
/// Kept separately from `PLAYBACK_STATE` so a rejected start transitioning
/// `Stopping` to `Error` while the stopped session winds down does not make
/// that session report an unexpected stop and overwrite the rejection error.
static STOPPED_GENERATION: AtomicU64 = AtomicU64::new(0);
/// Serialises start, stop, session state writes and session teardown.
static SESSION_LOCK: Mutex<()> = Mutex::new(());

/// Test-only: the next `stream_and_play` panics once. Unit tests use this to
/// prove a panic in the session thread still clears `PLAYING`.
#[cfg(test)]
static INJECT_SESSION_PANIC: AtomicBool = AtomicBool::new(false);

/// Frames per output callback requested from the device.
const OUTPUT_BUFFER_FRAMES: u32 = 8192;
/// Longest a stream that ended normally waits for its queued audio to play.
const MAX_DRAIN_WAIT: Duration = Duration::from_secs(5);
/// TCP handshake budget. A connect that never completes must not pin the session.
const HTTP_CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
/// Budget for each body read, and for the wait for response headers.
///
/// reqwest's read timeout starts only after the response body exists, so a
/// peer that accepts and then sends nothing is bounded separately around
/// `send`.
const HTTP_READ_TIMEOUT: Duration = Duration::from_secs(20);

#[repr(u32)]
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
enum PlaybackState {
    Stopped = 0,
    Starting = 1,
    Buffering = 2,
    Playing = 3,
    Reconnecting = 4,
    Stopping = 5,
    Error = 6,
}

fn set_state(state: PlaybackState) {
    let mut since = PLAYING_SINCE.lock().unwrap_or_else(PoisonError::into_inner);
    let previous = PLAYBACK_STATE.swap(state as u32, Ordering::SeqCst);
    if state != PlaybackState::Playing {
        *since = None;
    } else if previous != PlaybackState::Playing as u32 || since.is_none() {
        *since = Some(Instant::now());
    }
}

/// How long the playback state has been `Playing`, or `None` when it is not.
fn playing_for() -> Option<Duration> {
    let since = PLAYING_SINCE.lock().unwrap_or_else(PoisonError::into_inner);
    since
        .filter(|_| state() == PlaybackState::Playing)
        .map(|since| since.elapsed())
}

fn state() -> PlaybackState {
    match PLAYBACK_STATE.load(Ordering::SeqCst) {
        1 => PlaybackState::Starting,
        2 => PlaybackState::Buffering,
        3 => PlaybackState::Playing,
        4 => PlaybackState::Reconnecting,
        5 => PlaybackState::Stopping,
        6 => PlaybackState::Error,
        _ => PlaybackState::Stopped,
    }
}

fn set_error(message: &str) {
    let message = redact_urls_in_text(message);
    if let Ok(mut lock) = LAST_ERROR.lock() {
        lock.clear();
        lock.push_str(&message);
    }
    set_state(PlaybackState::Error);
}

fn clear_error() {
    if let Ok(mut lock) = LAST_ERROR.lock() {
        lock.clear();
    }
}

fn lock_session() -> MutexGuard<'static, ()> {
    SESSION_LOCK.lock().unwrap_or_else(PoisonError::into_inner)
}

/// One playback session, started by a successful `cascadia_audio_start`.
///
/// Every thread a session spawns carries its `Session` and only touches the
/// global playback state while it is still the current generation, so a
/// stopped session that is slow to wind down cannot clobber a newer one.
#[derive(Copy, Clone, Debug)]
struct Session {
    generation: u64,
}

impl Session {
    /// Claims playback for a new session. Returns `None` if a session is
    /// already playing.
    fn begin() -> Option<Self> {
        let _guard = lock_session();
        if PLAYING
            .compare_exchange(false, true, Ordering::SeqCst, Ordering::SeqCst)
            .is_err()
        {
            return None;
        }

        let generation = GENERATION.fetch_add(1, Ordering::SeqCst) + 1;
        DECODED_PACKETS.store(0, Ordering::SeqCst);
        DECODE_ERRORS.store(0, Ordering::SeqCst);
        UNDERRUNS.store(0, Ordering::SeqCst);
        LATENCY_MS.store(0, Ordering::SeqCst);
        RECONNECTS.store(0, Ordering::SeqCst);
        *active_queue() = None;
        clear_error();
        set_state(PlaybackState::Starting);
        Some(Self { generation })
    }

    /// Makes `queue` the one the telemetry reports, unless a newer session
    /// has begun. A reconnect attaches its new queue in place of the old
    /// one, so audio left in a dropped queue is never reported.
    fn attach_queue(self, queue: &Arc<QueueCounters>) {
        let _guard = lock_session();
        if self.is_current() {
            *active_queue() = Some(Arc::clone(queue));
        }
    }

    fn is_current(self) -> bool {
        GENERATION.load(Ordering::SeqCst) == self.generation
    }

    /// True while this session should keep streaming.
    fn is_active(self) -> bool {
        self.is_current() && PLAYING.load(Ordering::SeqCst)
    }

    /// True if the session ended because it was stopped or superseded, as
    /// opposed to failing on its own.
    fn stop_requested(self) -> bool {
        !self.is_current()
            || STOPPED_GENERATION.load(Ordering::SeqCst) == self.generation
            || stop_requested()
    }

    /// Resolves when this session should abandon an in-flight await.
    ///
    /// `stop` notifies current waiters and also clears `PLAYING`, so a notify
    /// that arrives before `notified()` is polled is still observed on the
    /// next 50 ms poll.
    async fn until_inactive(self) {
        loop {
            if !self.is_active() {
                return;
            }
            tokio::select! {
                _ = STOP_NOTIFY.notified() => {}
                _ = tokio::time::sleep(Duration::from_millis(50)) => {}
            }
        }
    }

    /// Reports progress. Ignored once the session is stopped or superseded,
    /// so a session winding down cannot show `Playing` after `Stopping`.
    fn set_state(self, state: PlaybackState) {
        let _guard = lock_session();
        if self.is_active() {
            set_state(state);
        }
    }

    /// Publishes the session's outcome, unless a newer session owns the
    /// playback state by now.
    fn finish(self, result: Result<()>) {
        let _guard = lock_session();
        if !self.is_current() {
            return;
        }
        PLAYING.store(false, Ordering::SeqCst);
        if let Err(error) = result {
            set_error(&error.to_string());
        } else if state() != PlaybackState::Error {
            set_state(PlaybackState::Stopped);
        }
    }
}

fn update_latency(buffered_samples: u64, sample_rate: u32, channels: usize) {
    let samples_per_second = u64::from(sample_rate).saturating_mul(channels as u64);
    let latency_ms = buffered_samples
        .saturating_mul(1000)
        .checked_div(samples_per_second)
        .unwrap_or(0);
    LATENCY_MS.store(latency_ms, Ordering::Relaxed);
}

/// Running totals for one side of a PCM queue. Only that side's thread
/// writes them, so each update is a load and a store, never a
/// read-modify-write that could retry. Aligned so the producer's totals and
/// the callback's do not share a cache line.
#[derive(Default)]
#[repr(align(64))]
struct SideTotals {
    samples: AtomicU64,
    chunks: AtomicU64,
}

impl SideTotals {
    /// Adds to the totals. Call only from the side's own thread.
    fn add(&self, samples: u64, chunks: u64, order: Ordering) {
        let total = self.samples.load(Ordering::Relaxed);
        self.samples.store(total.wrapping_add(samples), order);
        let total = self.chunks.load(Ordering::Relaxed);
        self.chunks.store(total.wrapping_add(chunks), order);
    }
}

/// What one PCM queue has taken in and played out, for the playback
/// telemetry.
///
/// The producer adds each chunk to `pushed` before publishing it, and the
/// callback adds what it took to `consumed`. Both only grow, so what is
/// still queued is their difference. Nothing is ever reset or shared with
/// another queue: a reconnect or a new session gets a new queue, and audio
/// left in an old one cannot leak into its telemetry.
#[derive(Default)]
struct QueueCounters {
    pushed: SideTotals,
    consumed: SideTotals,
    /// Set when the producer side is dropped after its last push.
    finished: AtomicBool,
    /// Set when the callback side is dropped. Nothing left in the ring will
    /// play, so the queue reports nothing buffered from then on.
    abandoned: AtomicBool,
}

impl QueueCounters {
    fn is_finished(&self) -> bool {
        self.finished.load(Ordering::Acquire)
    }

    /// Total samples pushed so far. When called after [`Self::is_finished`]
    /// returns true, the Acquire load on `finished` synchronises with the
    /// producer's drop so this includes every pushed chunk.
    fn pushed_samples(&self) -> u64 {
        self.pushed.samples.load(Ordering::Relaxed)
    }

    /// Samples and chunks pushed but not yet played. Callable from any
    /// thread.
    ///
    /// `consumed` is read first, with Acquire, pairing with the callback's
    /// Release stores. The callback only plays a chunk after its Acquire
    /// load of the ring's write position, which the producer Release-stored
    /// after counting the chunk in `pushed`. So the `pushed` totals read
    /// afterwards already include everything in the `consumed` totals, and
    /// the difference cannot go negative.
    fn queued(&self) -> (u64, u64) {
        if self.abandoned.load(Ordering::Acquire) {
            return (0, 0);
        }
        let consumed_samples = self.consumed.samples.load(Ordering::Acquire);
        let consumed_chunks = self.consumed.chunks.load(Ordering::Acquire);
        let pushed_samples = self.pushed.samples.load(Ordering::Relaxed);
        let pushed_chunks = self.pushed.chunks.load(Ordering::Relaxed);
        (
            pushed_samples.saturating_sub(consumed_samples),
            pushed_chunks.saturating_sub(consumed_chunks),
        )
    }
}

/// The queue the playback telemetry reports: the current session's newest.
static ACTIVE_QUEUE: Mutex<Option<Arc<QueueCounters>>> = Mutex::new(None);

fn active_queue() -> MutexGuard<'static, Option<Arc<QueueCounters>>> {
    ACTIVE_QUEUE.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Samples and chunks queued in the active queue, or none without one.
fn active_queue_counts() -> (u64, u64) {
    active_queue()
        .as_ref()
        .map_or((0, 0), |queue| queue.queued())
}

fn stop_requested() -> bool {
    !PLAYING.load(Ordering::SeqCst) && state() == PlaybackState::Stopping
}

/// Largest PCM chunk copied into the ring in one commit.
///
/// One ffmpeg read is 16_384 samples. Staying under that keeps a single
/// length record honest and lets the ring always accept a chunk while the
/// prebuffer target has not been reached.
const MAX_PCM_PUSH: usize = 16_384;

/// Chunk length records the ring holds. A producer that gets this many
/// chunks ahead of the callback waits for a free record.
const LENGTH_RECORDS: usize = 4096;

/// What one output callback did with the ring.
pub struct CallbackFill {
    /// Samples copied from the ring. The rest of the device buffer is silence.
    samples: u64,
    /// Chunks fully consumed by this callback.
    chunks: u64,
    /// The producer is still running and the ring ran dry.
    gap: bool,
    /// The producer has finished and every committed sample has been copied.
    drained: bool,
}

/// SPSC queue of `f32` samples for the output callback.
///
/// The decoder thread is the only producer. The cpal callback is the only
/// consumer. Samples become visible only after `push` commits them and then
/// publishes the chunk length, so the callback never observes a half-written
/// chunk and never takes a lock.
pub struct PcmProducer {
    samples: rtrb::Producer<f32>,
    lengths: rtrb::Producer<u32>,
    counters: Arc<QueueCounters>,
}

/// The callback side of [`PcmProducer`].
pub struct PcmConsumer {
    samples: rtrb::Consumer<f32>,
    lengths: rtrb::Consumer<u32>,
    /// Samples still owed from the chunk whose length was already popped.
    pending: u32,
    counters: Arc<QueueCounters>,
}

/// Ring large enough to hold `prebuffer_samples` plus several max-sized chunks,
/// so the producer can commit the chunk that crosses the prebuffer target
/// before the callback exists to drain it. The playback telemetry reports
/// this queue from now on, unless `session` has been superseded.
fn pcm_queue(session: Session, prebuffer_samples: usize) -> (PcmProducer, PcmConsumer) {
    let samples = prebuffer_samples
        .saturating_add(MAX_PCM_PUSH.saturating_mul(4))
        .max(MAX_PCM_PUSH.saturating_mul(2));
    let queue = pcm_queue_with_capacity(samples);
    session.attach_queue(&queue.0.counters);
    queue
}

/// A ring with room for `samples` plus the length records of those chunks.
pub fn pcm_queue_with_capacity(samples: usize) -> (PcmProducer, PcmConsumer) {
    let samples = samples.max(2);
    let (sample_producer, sample_consumer) = rtrb::RingBuffer::new(samples);
    let (length_producer, length_consumer) = rtrb::RingBuffer::new(LENGTH_RECORDS);
    let counters = Arc::new(QueueCounters::default());
    (
        PcmProducer {
            samples: sample_producer,
            lengths: length_producer,
            counters: Arc::clone(&counters),
        },
        PcmConsumer {
            samples: sample_consumer,
            lengths: length_consumer,
            pending: 0,
            counters,
        },
    )
}

impl PcmProducer {
    /// Copies `samples` into the ring, waiting while it is full.
    ///
    /// Returns false when `active` is false or the consumer has been dropped,
    /// including halfway through a chunk. A chunk length is published only
    /// after that piece is fully copied, so the callback does not play a
    /// partial piece. Each piece is added to the queue's pushed totals before
    /// its length is published, so the callback never plays a piece that has
    /// not been counted.
    ///
    /// Pieces are at most [`MAX_PCM_PUSH`] samples and never longer than the
    /// ring. The callback reads only published pieces, so a piece that could
    /// not fit would wait forever for room it is itself holding.
    pub fn push(&mut self, samples: &[f32], mut active: impl FnMut() -> bool) -> bool {
        if samples.is_empty() {
            return true;
        }
        let piece_len = MAX_PCM_PUSH.min(self.samples.buffer().capacity());
        for piece in samples.chunks(piece_len) {
            if !self.push_piece(piece, &mut active) {
                return false;
            }
        }
        true
    }

    fn push_piece(&mut self, samples: &[f32], active: &mut impl FnMut() -> bool) -> bool {
        let mut rest = samples;
        while !rest.is_empty() {
            if !active() || self.samples.is_abandoned() {
                return false;
            }
            let (_, remainder) = self.samples.push_partial_slice(rest);
            if remainder.len() == rest.len() {
                std::thread::sleep(Duration::from_millis(1));
                continue;
            }
            rest = remainder;
        }
        let Ok(len) = u32::try_from(samples.len()) else {
            return false;
        };
        loop {
            if !active() || self.lengths.is_abandoned() {
                return false;
            }
            // Reserve the record first and count the chunk before committing
            // it. Once the record is committed the callback can play the
            // chunk and count it as consumed at once, and the telemetry
            // must never see more consumed than pushed. A reservation that
            // fails, or a push stopped before this point, counts nothing,
            // and nothing after the reservation can fail.
            //
            // Relaxed is enough. `commit_all` stores the ring's write
            // position with Release, and the callback loads it with Acquire
            // before it can see this record, so this count happens before
            // the callback's (see `QueueCounters::queued`).
            if let Ok(mut record) = self.lengths.write_chunk(1) {
                self.counters
                    .pushed
                    .add(samples.len() as u64, 1, Ordering::Relaxed);
                let (slot, _) = record.as_mut_slices();
                slot.fill(len);
                record.commit_all();
                length_published();
                return true;
            }
            std::thread::sleep(Duration::from_millis(1));
        }
    }
}

/// Called on the producer's thread right after a chunk's length record
/// becomes visible to the consumer. Tests use it to run the callback at that
/// exact point; elsewhere it is nothing.
#[cfg(not(test))]
#[inline(always)]
fn length_published() {}

#[cfg(test)]
thread_local! {
    static ON_LENGTH_PUBLISHED: std::cell::RefCell<Option<Box<dyn FnMut()>>> =
        const { std::cell::RefCell::new(None) };
}

#[cfg(test)]
fn length_published() {
    let hook = ON_LENGTH_PUBLISHED.with_borrow_mut(Option::take);
    if let Some(mut hook) = hook {
        hook();
        ON_LENGTH_PUBLISHED.with_borrow_mut(|slot| *slot = Some(hook));
    }
}

impl Drop for PcmConsumer {
    fn drop(&mut self) {
        // Whatever is left in the ring will not play.
        self.counters.abandoned.store(true, Ordering::Release);
    }
}

impl Drop for PcmProducer {
    fn drop(&mut self) {
        // After the last successful push. An Acquire load that sees this
        // also sees those samples.
        self.counters.finished.store(true, Ordering::Release);
    }
}

impl PcmConsumer {
    /// Copies queued samples into `output`, scaled by `volume`.
    ///
    /// Does not allocate, lock, or panic. A short read is silence.
    pub fn copy_into(&mut self, output: &mut [f32], volume: f32) -> CallbackFill {
        let mut written = 0usize;
        let mut chunks = 0u64;
        // After the producer finishes, one extra look picks up the last push.
        let mut saw_finished = false;
        while written < output.len() {
            if self.pending == 0 {
                match self.lengths.pop() {
                    Ok(0) => continue,
                    Ok(len) => self.pending = len,
                    Err(_) => {
                        if !saw_finished && self.counters.is_finished() {
                            saw_finished = true;
                            continue;
                        }
                        output[written..].fill(0.0);
                        return CallbackFill {
                            samples: written as u64,
                            chunks,
                            gap: !saw_finished,
                            drained: saw_finished,
                        };
                    }
                }
            }
            let want = (output.len() - written).min(self.pending as usize);
            let (filled, _) = self
                .samples
                .pop_partial_slice(&mut output[written..written + want]);
            let n = filled.len();
            if n == 0 {
                if !saw_finished && self.counters.is_finished() {
                    saw_finished = true;
                    continue;
                }
                output[written..].fill(0.0);
                return CallbackFill {
                    samples: written as u64,
                    chunks,
                    gap: !saw_finished,
                    drained: saw_finished,
                };
            }
            for sample in filled {
                *sample *= volume;
            }
            written += n;
            self.pending = self
                .pending
                .saturating_sub(u32::try_from(n).unwrap_or(u32::MAX));
            if self.pending == 0 {
                chunks += 1;
            }
        }
        CallbackFill {
            samples: written as u64,
            chunks,
            gap: false,
            drained: false,
        }
    }

    /// One output callback: [`Self::copy_into`], then the playback telemetry
    /// for what it took (underruns, buffered samples, queued chunks, latency).
    ///
    /// Both output streams call this, so the telemetry work is the same on
    /// either path. Does not allocate, lock, or panic.
    pub fn fill_output(
        &mut self,
        output: &mut [f32],
        volume: f32,
        sample_rate: u32,
        channels: usize,
    ) -> CallbackFill {
        let fill = self.copy_into(output, volume);
        if fill.gap {
            UNDERRUNS.fetch_add(1, Ordering::Relaxed);
        }
        let counters = &*self.counters;
        if fill.samples > 0 || fill.chunks > 0 {
            // Release: see `QueueCounters::queued`.
            counters
                .consumed
                .add(fill.samples, fill.chunks, Ordering::Release);
        }
        // This thread wrote `consumed`, and has already seen every count
        // in `pushed` that covers what it played.
        let pushed = counters.pushed.samples.load(Ordering::Relaxed);
        let consumed = counters.consumed.samples.load(Ordering::Relaxed);
        update_latency(pushed.saturating_sub(consumed), sample_rate, channels);
        fill
    }

    /// How many chunk lengths are sitting in the ring.
    #[cfg(test)]
    fn committed_chunks(&mut self) -> usize {
        let mut count = 0usize;
        while self.lengths.pop().is_ok() {
            count += 1;
        }
        count
    }
}

/// Starts playing the stream at `url`. Returns 1 if playback started, 0 if
/// the URL was rejected or a stream is already playing.
///
/// # Safety
///
/// `url` must be null or point to a NUL-terminated string that stays valid
/// for the duration of the call.
#[no_mangle]
pub unsafe extern "C" fn cascadia_audio_start(url: *const c_char) -> i32 {
    // Validate before claiming PLAYING, so a rejected call is never
    // observable as playing by a concurrent cascadia_audio_is_playing().
    if url.is_null() {
        reject_start("stream URL is null");
        return 0;
    }

    // SAFETY: the caller guarantees a non-null `url` is a valid C string.
    let url = unsafe { CStr::from_ptr(url) };
    let url = match url.to_str() {
        Ok(value) => value.to_owned(),
        Err(_) => {
            reject_start("stream URL is not valid UTF-8");
            return 0;
        }
    };

    let Some(session) = Session::begin() else {
        return 0;
    };

    std::thread::spawn(move || {
        // `finish` must run even if playback panics, or `PLAYING` stays set.
        // Catch the panic on this thread so it cannot unwind across the
        // `extern "C"` boundary.
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            RUNTIME.block_on(stream_and_play(session, url))
        }));
        session.finish(match result {
            Ok(result) => result,
            Err(payload) => Err(anyhow!("playback panicked: {}", panic_message(&payload))),
        });
    });

    1
}

/// Records why a start call was rejected. A session that is playing owns
/// the playback state and the last error, so they are left alone then.
fn reject_start(message: &str) {
    let _guard = lock_session();
    if !PLAYING.load(Ordering::SeqCst) {
        set_error(message);
    }
}

/// Asks the current session to stop. Returns 1.
///
/// If nothing is playing, the playback state is left unchanged.
#[no_mangle]
pub extern "C" fn cascadia_audio_stop() -> i32 {
    let _guard = lock_session();
    if PLAYING.swap(false, Ordering::SeqCst) {
        STOPPED_GENERATION.store(GENERATION.load(Ordering::SeqCst), Ordering::SeqCst);
        set_state(PlaybackState::Stopping);
        STOP_NOTIFY.notify_waiters();
    }
    1
}

/// Returns 1 while the current session is playing, otherwise 0.
#[no_mangle]
pub extern "C" fn cascadia_audio_is_playing() -> i32 {
    if PLAYING.load(Ordering::SeqCst) {
        1
    } else {
        0
    }
}

/// Returns the playback state discriminant.
///
/// `0` stopped, `1` starting, `2` buffering, `3` playing, `4` reconnecting,
/// `5` stopping, `6` error.
#[no_mangle]
pub extern "C" fn cascadia_audio_state() -> i32 {
    PLAYBACK_STATE.load(Ordering::SeqCst) as i32
}

/// Copies the last error message into `buffer` as a NUL-terminated UTF-8
/// string, truncated on a character boundary to fit. Returns the number of
/// bytes copied, excluding the terminator.
///
/// # Safety
///
/// `buffer` must be null or valid for writes of `buffer_len` bytes.
#[no_mangle]
pub unsafe extern "C" fn cascadia_audio_last_error(buffer: *mut u8, buffer_len: usize) -> i32 {
    if buffer.is_null() || buffer_len == 0 {
        return 0;
    }

    let copied = if let Ok(lock) = LAST_ERROR.lock() {
        let bytes = lock.as_bytes();
        // Back up to a character boundary, so a truncated copy is still
        // UTF-8 and the host does not decode half a character.
        let mut len = bytes.len().min(buffer_len.saturating_sub(1));
        while !lock.is_char_boundary(len) {
            len -= 1;
        }
        // SAFETY: the caller guarantees `buffer` holds `buffer_len` bytes,
        // and `len < buffer_len`.
        unsafe {
            std::ptr::copy_nonoverlapping(bytes.as_ptr(), buffer, len);
            *buffer.add(len) = 0;
        }
        len
    } else {
        0
    };

    copied as i32
}

/// Writes the decode counters. Returns 0 if any pointer is null.
///
/// # Safety
///
/// Each pointer must be null or valid for a `u64` write.
#[no_mangle]
pub unsafe extern "C" fn cascadia_audio_debug_counters(
    decoded_packets: *mut u64,
    decode_errors: *mut u64,
    queued_buffers: *mut u64,
) -> i32 {
    if decoded_packets.is_null() || decode_errors.is_null() || queued_buffers.is_null() {
        return 0;
    }

    // SAFETY: the caller guarantees each non-null pointer is writable.
    unsafe {
        *decoded_packets = DECODED_PACKETS.load(Ordering::SeqCst);
        *decode_errors = DECODE_ERRORS.load(Ordering::SeqCst);
        *queued_buffers = active_queue_counts().1;
    }

    1
}

/// Writes the playback telemetry. Returns 0 if any pointer is null.
///
/// # Safety
///
/// Each pointer must be null or valid for a `u64` write.
#[no_mangle]
pub unsafe extern "C" fn cascadia_audio_debug_telemetry(
    underruns: *mut u64,
    latency_ms: *mut u64,
    reconnects: *mut u64,
) -> i32 {
    if underruns.is_null() || latency_ms.is_null() || reconnects.is_null() {
        return 0;
    }

    // SAFETY: the caller guarantees each non-null pointer is writable.
    unsafe {
        *underruns = UNDERRUNS.load(Ordering::SeqCst);
        *latency_ms = LATENCY_MS.load(Ordering::SeqCst);
        *reconnects = RECONNECTS.load(Ordering::SeqCst);
    }

    1
}

/// Consecutive failed reconnects before a session gives up.
const MAX_RECONNECT_ATTEMPTS: usize = 3;
/// An attempt that had been `Playing` this long when it failed recovered the
/// stream, so its failure starts a fresh run of [`MAX_RECONNECT_ATTEMPTS`].
/// Time spent connecting and buffering before `Playing` does not count.
const STABLE_PLAYBACK: Duration = Duration::from_secs(30);

fn panic_message(payload: &Box<dyn std::any::Any + Send>) -> String {
    // Coercing `&Box<dyn Any>` to `&(dyn Any + Send)` unsizes the box, so the
    // downcast would miss a `&str` or `String` payload. Deref first.
    let payload: &(dyn std::any::Any + Send) = &**payload;
    if let Some(message) = payload.downcast_ref::<&str>() {
        (*message).to_owned()
    } else if let Some(message) = payload.downcast_ref::<String>() {
        message.clone()
    } else {
        "unknown panic".to_owned()
    }
}

async fn stream_and_play(session: Session, url: String) -> Result<()> {
    #[cfg(test)]
    if INJECT_SESSION_PANIC.swap(false, Ordering::SeqCst) {
        #[allow(
            clippy::panic,
            reason = "the session-panic test injects one panic so catch_unwind must clear PLAYING"
        )]
        fn inject_session_panic() -> ! {
            panic!("injected session panic");
        }
        inject_session_panic();
    }

    run_with_reconnects(session, STABLE_PLAYBACK, || {
        stream_and_play_once(session, &url)
    })
    .await
}

/// Runs `attempt` until it ends normally, playback is stopped, or
/// [`MAX_RECONNECT_ATTEMPTS`] reconnects in a row have failed.
///
/// The limit counts consecutive failures, not failures over the whole
/// session: an attempt that played for `stable_after` resets it, so a stream
/// that drops now and then over hours keeps reconnecting.
async fn run_with_reconnects<F, Fut>(
    session: Session,
    stable_after: Duration,
    mut attempt: F,
) -> Result<()>
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = Result<()>>,
{
    let mut attempts = 0usize;
    loop {
        if !session.is_active() {
            return if session.stop_requested() {
                Ok(())
            } else {
                Err(anyhow!("playback stopped unexpectedly"))
            };
        }

        if attempts == 0 {
            session.set_state(PlaybackState::Starting);
        } else {
            RECONNECTS.fetch_add(1, Ordering::SeqCst);
            session.set_state(PlaybackState::Reconnecting);
            tokio::select! {
                biased;
                _ = session.until_inactive() => {}
                _ = tokio::time::sleep(Duration::from_secs((attempts as u64).min(5))) => {}
            }
            if !session.is_active() {
                continue;
            }
        }

        let result = attempt().await;
        // Measured from when the attempt reached Playing, not from its start:
        // an attempt that spent the window connecting and buffering, then
        // dropped as soon as it played, did not recover the stream.
        if result.is_err() && playing_for().is_some_and(|played| played >= stable_after) {
            attempts = 0;
        }
        match result {
            Ok(()) => return Ok(()),
            Err(_err) if session.stop_requested() => return Ok(()),
            Err(err) if attempts >= MAX_RECONNECT_ATTEMPTS => {
                return Err(anyhow!(
                    "playback failed after {} reconnect attempts: {err}",
                    attempts
                ))
            }
            Err(_) => {
                attempts += 1;
            }
        }
    }
}

/// Most digits an `icy-metaint` value may have. Real intervals are a few
/// thousand bytes. The sibling apps (smodr-winui3, sir-ios, ShoutKit) use the
/// same limit.
const MAX_ICY_METAINT_DIGITS: usize = 15;

/// Parses one `icy-metaint` header value: 1 to 15 ASCII digits, with spaces
/// or tabs around them. A sign, a radix prefix, an exponent or any other
/// character makes the value invalid. Zero means the server sends no
/// metadata blocks, the same as a missing header.
fn parse_icy_metaint_value(value: &[u8]) -> Option<usize> {
    let digits = value
        .iter()
        .position(|&b| b != b' ' && b != b'\t')
        .map_or(&[][..], |start| &value[start..]);
    let digits = digits
        .iter()
        .rposition(|&b| b != b' ' && b != b'\t')
        .map_or(&[][..], |end| &digits[..=end]);
    if digits.is_empty()
        || digits.len() > MAX_ICY_METAINT_DIGITS
        || !digits.iter().all(u8::is_ascii_digit)
    {
        return None;
    }
    // 15 digits are below 10^15, so this cannot overflow a u64.
    let interval = digits
        .iter()
        .fold(0u64, |n, &digit| n * 10 + u64::from(digit - b'0'));
    usize::try_from(interval)
        .ok()
        .filter(|&interval| interval > 0)
}

/// Parses every `icy-metaint` header of a response. A malformed value, or
/// copies that disagree, mean no metadata: stripping at a guessed interval
/// would cut audio bytes out of the stream as if they were metadata.
fn parse_icy_metaint<'a>(values: impl IntoIterator<Item = &'a [u8]>) -> Option<usize> {
    let mut interval = None;
    for value in values {
        let parsed = parse_icy_metaint_value(value)?;
        if interval.is_some_and(|seen| seen != parsed) {
            return None;
        }
        interval = Some(parsed);
    }
    interval
}

/// An HTTP audio stream with its first body chunk already read for sniffing.
struct HttpStream<S> {
    icy_interval: Option<usize>,
    content_type: Option<String>,
    first_chunk: Option<Bytes>,
    body: S,
}

/// What [`redact_stream_url`] leaves of text that is not an absolute URL.
const HIDDEN_URL: &str = "[stream URL]";

/// Reduces a stream URL to its scheme, host and port, so tokens never reach
/// an error or the UI. Stream servers put them in the userinfo, the query,
/// the fragment and the path too (`/listen/<key>/stream.mp3`), so only the
/// origin stays. Text that does not parse as an absolute URL is replaced
/// whole, as any part of it could be a secret.
fn redact_stream_url(url: &str) -> String {
    let Ok(parsed) = reqwest::Url::parse(url) else {
        return HIDDEN_URL.to_owned();
    };
    let Some(host) = parsed.host_str().filter(|host| !host.is_empty()) else {
        return HIDDEN_URL.to_owned();
    };
    match parsed.port() {
        Some(port) => format!("{}://{host}:{port}", parsed.scheme()),
        None => format!("{}://{host}", parsed.scheme()),
    }
}

/// Redacts every `http://` or `https://` URL embedded in `text`, in any
/// letter case.
fn redact_urls_in_text(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    let mut rest = text;
    while let Some(start) = next_http_url(rest) {
        let (before, url_and_after) = rest.split_at(start);
        out.push_str(before);
        let end = url_boundary(url_and_after);
        let (url, after) = url_and_after.split_at(end);
        out.push_str(&redact_stream_url(url));
        rest = after;
    }
    out.push_str(rest);
    out
}

fn next_http_url(text: &str) -> Option<usize> {
    // A match starts with an ASCII byte, so its index is a char boundary.
    let bytes = text.as_bytes();
    (0..bytes.len()).find(|&start| {
        let rest = &bytes[start..];
        [&b"http://"[..], &b"https://"[..]].iter().any(|scheme| {
            rest.get(..scheme.len())
                .is_some_and(|head| head.eq_ignore_ascii_case(scheme))
        })
    })
}

/// End of a URL inside an error string. reqwest wraps URLs in parentheses,
/// but `)` is also legal, unencoded, in a query (`?sig=a)b`), so a `)` ends
/// the URL only when no more URL text follows it. A colon followed by
/// whitespace is the separator in our own messages (`{url}: {reason}`), not
/// part of the URL. A port (`:8080`) is kept.
fn url_boundary(url_and_after: &str) -> usize {
    let mut chars = url_and_after.char_indices().peekable();
    while let Some((index, c)) = chars.next() {
        if c.is_whitespace() || matches!(c, '"' | '\'' | '<' | '>') {
            return index;
        }
        if c == ')'
            && chars
                .peek()
                .is_none_or(|&(_, next)| !continues_url_after_paren(next))
        {
            return index;
        }
        if c == ':' && chars.peek().is_some_and(|(_, next)| next.is_whitespace()) {
            return index;
        }
    }
    url_and_after.len()
}

/// Whether `next`, right after a `)`, is more of the URL rather than the
/// text around it.
fn continues_url_after_paren(next: char) -> bool {
    !next.is_whitespace() && !matches!(next, ')' | '"' | '\'' | '<' | '>' | ':' | ',' | ';')
}

fn http_failure(prefix: &str, url: &str, err: &reqwest::Error) -> anyhow::Error {
    anyhow!(
        "{prefix}: {}: {}",
        redact_stream_url(url),
        redact_http_error(&err.to_string(), url, err.url().map(reqwest::Url::as_str))
    )
}

/// Redacts a reqwest error message. reqwest quotes the URL the request
/// ended on, which after a redirect is not `url`, so that URL is replaced
/// whole as well before [`redact_request_url`].
fn redact_http_error(text: &str, url: &str, error_url: Option<&str>) -> String {
    match error_url {
        Some(error_url) if !error_url.is_empty() => {
            redact_request_url(&text.replace(error_url, &redact_stream_url(error_url)), url)
        }
        _ => redact_request_url(text, url),
    }
}

/// Redacts `text`, which may quote the request `url` as given or as reqwest
/// serialised it. Both forms are replaced whole before the general pass, so
/// a query whose characters look like the end of a URL cannot leave part of
/// a token behind.
fn redact_request_url(text: &str, url: &str) -> String {
    let mut text = text.to_owned();
    if !url.is_empty() {
        text = text.replace(url, &redact_stream_url(url));
    }
    if let Ok(parsed) = reqwest::Url::parse(url) {
        let parsed = parsed.as_str();
        text = text.replace(parsed, &redact_stream_url(parsed));
    }
    redact_urls_in_text(&text)
}

async fn open_http_stream(
    session: Session,
    url: &str,
) -> Result<HttpStream<impl Stream<Item = reqwest::Result<Bytes>> + Send + Unpin + 'static>> {
    let request = HTTP_CLIENT
        .get(url)
        .header("Icy-MetaData", HeaderValue::from_static("1"))
        .header(
            "User-Agent",
            HeaderValue::from_static("cascadia-audio-win-mvp/0.1"),
        )
        .send();

    let response = tokio::select! {
        biased;
        _ = session.until_inactive() => return Err(anyhow!("playback stopped")),
        result = tokio::time::timeout(HTTP_READ_TIMEOUT, request) => {
            match result {
                Ok(Ok(response)) => response,
                Ok(Err(err)) => {
                    return Err(http_failure(
                        "request failed for stream URL",
                        url,
                        &err,
                    ));
                }
                Err(_) => {
                    return Err(anyhow!(
                        "timed out waiting for a response from {}",
                        redact_stream_url(url)
                    ));
                }
            }
        }
    };

    let response = match response.error_for_status() {
        Ok(response) => response,
        Err(err) => {
            return Err(http_failure(
                "stream returned non-success status",
                url,
                &err,
            ));
        }
    };

    let icy_interval = parse_icy_metaint(
        response
            .headers()
            .get_all("icy-metaint")
            .iter()
            .map(HeaderValue::as_bytes),
    );
    let content_type = response
        .headers()
        .get(CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .map(|s| s.to_owned());

    let mut body = response.bytes_stream();
    let first_chunk = tokio::select! {
        biased;
        _ = session.until_inactive() => return Err(anyhow!("playback stopped")),
        chunk = body.next() => chunk,
    };
    let first_chunk = match first_chunk {
        Some(Ok(chunk)) => Some(chunk),
        Some(Err(err)) => return Err(http_failure("stream read failed", url, &err)),
        None => None,
    };

    Ok(HttpStream {
        icy_interval,
        content_type,
        first_chunk,
        body,
    })
}

/// Forwards the HTTP body to the decoder thread. A network error is passed
/// on as an `Err` item, so the decoder can tell it apart from the end of the
/// stream; the channel closes after it.
fn spawn_producer<S>(
    session: Session,
    first_chunk: Option<Bytes>,
    mut body: S,
) -> (Receiver<IoResult<Bytes>>, tokio::task::JoinHandle<()>)
where
    S: Stream<Item = reqwest::Result<Bytes>> + Send + Unpin + 'static,
{
    let (tx, rx) = mpsc::sync_channel::<IoResult<Bytes>>(32);
    if let Some(chunk) = first_chunk {
        let _ = tx.send(Ok(chunk));
    }

    let producer = RUNTIME.spawn(async move {
        while session.is_active() {
            let next = tokio::select! {
                biased;
                _ = session.until_inactive() => break,
                chunk = body.next() => chunk,
            };
            match next {
                Some(Ok(chunk)) => {
                    if tx.send(Ok(chunk)).is_err() {
                        break;
                    }
                }
                Some(Err(err)) => {
                    let message = redact_urls_in_text(&format!("stream read failed: {err}"));
                    let _ = tx.send(Err(IoError::other(message)));
                    break;
                }
                None => break,
            }
        }
    });

    (rx, producer)
}

/// How one attempt plays a stream.
enum StreamRoute<S> {
    /// MP3, Ogg and other formats Symphonia decodes in-process.
    Symphonia(HttpStream<S>),
    /// AAC through ffmpeg. `producer` forwards the open body to a pipe.
    Ffmpeg {
        source: AacSource,
        producer: Option<tokio::task::JoinHandle<()>>,
    },
}

/// Opens `url` and picks how to play it.
///
/// ffmpeg never gets `url` itself: its command line is visible to other
/// processes, and stream URLs can carry tokens. Elementary AAC is piped to
/// its stdin from the response this opens. MP4 may need seeking, which a
/// pipe cannot do, so ffmpeg reads it from a [`LoopbackServer`] that
/// fetches `url` in-process.
async fn open_route(
    session: Session,
    url: &str,
) -> Result<StreamRoute<impl Stream<Item = reqwest::Result<Bytes>> + Send + Unpin + 'static>> {
    // The path already names an MP4 container, so skip the probe.
    let stream = if is_mp4_url(url) {
        None
    } else {
        Some(open_http_stream(session, url).await?)
    };
    let Some(stream) = stream else {
        return mp4_route(session, url);
    };
    let sniff = stream.first_chunk.as_deref();
    match classify_probed_audio(stream.content_type.as_deref(), url, sniff) {
        ProbedAudio::Symphonia => Ok(StreamRoute::Symphonia(stream)),
        ProbedAudio::ElementaryAac => {
            let icy_interval = stream.icy_interval;
            let (rx, producer) = spawn_producer(session, stream.first_chunk, stream.body);
            Ok(StreamRoute::Ffmpeg {
                source: AacSource::Pipe { rx, icy_interval },
                producer: Some(producer),
            })
        }
        ProbedAudio::SeekableMp4 => {
            // Sniffing already consumed this response. An MP4 index may sit
            // past those bytes, and ffmpeg cannot seek on a pipe (a slow
            // pipe of an m4a demuxes as "partial file" and emits no audio).
            // Drop the probe before the loopback server opens the URL again
            // so the two connections do not overlap.
            drop(stream);
            mp4_route(session, url)
        }
    }
}

fn mp4_route<S>(session: Session, url: &str) -> Result<StreamRoute<S>> {
    Ok(StreamRoute::Ffmpeg {
        source: AacSource::Loopback(LoopbackServer::start(session, url)?),
        producer: None,
    })
}

async fn stream_and_play_once(session: Session, url: &str) -> Result<()> {
    let route = open_route(session, url).await?;
    // The hand-off: from here on the attempt has to keep producing audio.
    let stall = StallWatch::arm(STALL_CEILING);
    match route {
        StreamRoute::Symphonia(stream) => {
            let (rx, producer) = spawn_producer(session, stream.first_chunk, stream.body);
            session.set_state(PlaybackState::Buffering);
            play_then_close(producer, || {
                decode_and_play(
                    session,
                    rx,
                    stream.content_type,
                    stream.icy_interval,
                    &stall,
                )
            })
            .await
        }
        StreamRoute::Ffmpeg { source, producer } => {
            session.set_state(PlaybackState::Buffering);
            let playback_result = decode_aac_ffmpeg(session, source, &stall);
            if let Some(producer) = producer {
                producer.abort();
                let _ = producer.await;
            }
            playback_result
        }
    }
}

/// Runs `play`, then closes the connection `producer` reads.
///
/// The producer is aborted rather than awaited. Once `play` has returned,
/// a producer waiting on a slow or stalled body would keep the old
/// connection open, and hold up the reconnect, until the next chunk or the
/// 20 s read timeout.
async fn play_then_close(
    producer: tokio::task::JoinHandle<()>,
    play: impl FnOnce() -> Result<()>,
) -> Result<()> {
    let playback_result = play();
    producer.abort();
    let _ = producer.await;
    playback_result
}

/// The URL path ends in an MP4 audio extension. The query is ignored.
fn is_mp4_url(url: &str) -> bool {
    let path = url
        .split(['?', '#'])
        .next()
        .unwrap_or(url)
        .to_ascii_lowercase();
    path.ends_with(".m4a") || path.ends_with(".mp4")
}

/// The first bytes are an ISO BMFF box that starts an MP4 file or fragment.
fn sniffs_as_mp4(sniff: Option<&[u8]>) -> bool {
    sniff
        .and_then(|bytes| bytes.get(4..8))
        .is_some_and(|kind| matches!(kind, b"ftyp" | b"styp" | b"moov" | b"moof"))
}

/// Bare `type/subtype` of a `Content-Type` header, lower-cased and stripped of
/// parameters (`; codecs=...`), so parameters cannot misclassify the media type.
fn media_type(content_type: Option<&str>) -> Option<String> {
    let media = content_type?.split(';').next()?.trim();
    (!media.is_empty()).then(|| media.to_ascii_lowercase())
}

fn is_likely_aac(content_type: Option<&str>, url: &str, sniff: Option<&[u8]>) -> bool {
    let content_type_aac = media_type(content_type).is_some_and(|ct| {
        ct.contains("aac")
            || ct.contains("aacp")
            || ct.contains("x-aac")
            || ct == "audio/mp4"
            || ct == "audio/mp4a-latm"
    });
    if content_type_aac {
        return true;
    }

    // The fragment is not part of the path either, as in `is_mp4_url`.
    let url_path = url
        .split(['?', '#'])
        .next()
        .unwrap_or(url)
        .to_ascii_lowercase();
    if url_path.ends_with(".aac")
        || url_path.ends_with(".aacp")
        || url_path.ends_with(".m4a")
        || url_path.ends_with(".mp4")
    {
        return true;
    }

    if let Some(bytes) = sniff {
        if bytes.len() >= 2 && bytes[0] == 0xFF && (bytes[1] & 0xF6) == 0xF0 {
            return true;
        }
        if bytes.len() >= 4 && &bytes[..4] == b"ADIF" {
            return true;
        }
    }

    false
}

/// How to play a response whose headers and first bytes have been sniffed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ProbedAudio {
    Symphonia,
    /// ADTS/ADIF, or an AAC content type. The open body is piped to ffmpeg.
    ElementaryAac,
    /// MP4, by content type, URL extension or first box. ffmpeg reads it
    /// from a [`LoopbackServer`] because the container may need a seek.
    SeekableMp4,
}

fn content_type_is_mp4(content_type: Option<&str>) -> bool {
    matches!(
        media_type(content_type).as_deref(),
        Some("audio/mp4" | "video/mp4" | "application/mp4" | "audio/m4a" | "audio/x-m4a")
    )
}

fn classify_probed_audio(
    content_type: Option<&str>,
    url: &str,
    sniff: Option<&[u8]>,
) -> ProbedAudio {
    // Checked first so the classifier agrees with `open_route`, which sends
    // an MP4 URL to ffmpeg without probing it, and so MP4/M4A content types
    // are not sent to Symphonia when the first chunk is too short to sniff.
    if is_mp4_url(url) || sniffs_as_mp4(sniff) || content_type_is_mp4(content_type) {
        return ProbedAudio::SeekableMp4;
    }
    if !is_likely_aac(content_type, url, sniff) {
        return ProbedAudio::Symphonia;
    }
    ProbedAudio::ElementaryAac
}

/// Where ffmpeg reads AAC from. Neither puts the stream URL on its command
/// line.
enum AacSource {
    /// The connection already opened to sniff the codec, piped to stdin.
    Pipe {
        rx: Receiver<IoResult<Bytes>>,
        icy_interval: Option<usize>,
    },
    /// MP4, served on loopback so ffmpeg can seek it.
    Loopback(LoopbackServer),
}

/// A probed stream and a decoder for its default audio track.
struct SymphoniaTrack {
    format: Box<dyn FormatReader>,
    decoder: Box<dyn AudioDecoder>,
    track_id: u32,
}

/// Probes the stream and builds a decoder for its default audio track.
fn open_symphonia_decoder(
    session: Session,
    rx: Receiver<IoResult<Bytes>>,
    content_type: Option<&str>,
    icy_interval: Option<usize>,
    stall: &StallWatch,
) -> Result<SymphoniaTrack> {
    let prebuffer = prebuffer_stream(session, &rx, 64 * 1024, Duration::from_secs(3));
    let source = ChannelSource::new(rx, icy_interval, prebuffer).watch_stall(stall.clone());

    let mss = MediaSourceStream::new(Box::new(source), Default::default());

    let mut hint = Hint::new();
    if let Some(ct) = content_type {
        if ct.contains("aac") {
            hint.with_extension("aac");
        } else if ct.contains("ogg") {
            hint.with_extension("ogg");
        } else if ct.contains("mpeg") || ct.contains("mp3") {
            hint.with_extension("mp3");
        }
    }

    let format = match get_probe().probe(
        &hint,
        mss,
        FormatOptions::default(),
        MetadataOptions::default(),
    ) {
        Ok(format) => format,
        // A probe cut short by the stall ceiling would otherwise read as
        // "no suitable format reader found".
        Err(error) => {
            stall.check()?;
            return Err(error.into());
        }
    };

    let track = format
        .default_track(TrackType::Audio)
        .ok_or_else(|| anyhow!("no default audio track found"))?;
    let track_id = track.id;
    let Some(CodecParameters::Audio(codec_params)) = &track.codec_params else {
        return Err(anyhow!("default track has no audio codec parameters"));
    };

    let decoder = get_codecs().make_audio_decoder(codec_params, &AudioDecoderOptions::default())?;
    Ok(SymphoniaTrack {
        format,
        decoder,
        track_id,
    })
}

fn decode_and_play(
    session: Session,
    rx: Receiver<IoResult<Bytes>>,
    content_type: Option<String>,
    icy_interval: Option<usize>,
    stall: &StallWatch,
) -> Result<()> {
    session.set_state(PlaybackState::Buffering);
    let SymphoniaTrack {
        mut format,
        mut decoder,
        track_id,
    } = open_symphonia_decoder(session, rx, content_type.as_deref(), icy_interval, stall)?;
    let host = cpal::default_host();
    let device = host
        .default_output_device()
        .ok_or_else(|| anyhow!("no default output device"))?;
    let config = select_output_config(&device)?;
    let output_channels = usize::from(config.channels);
    let output_sample_rate = config.sample_rate;

    let prebuffer_samples = (output_sample_rate as usize).saturating_mul(output_channels) * 4;
    let (pcm_tx, mut pcm_rx) = pcm_queue(session, prebuffer_samples);
    // Set by the callback once the decoder has finished and every committed
    // sample has been copied to the device.
    let drained = Arc::new(AtomicBool::new(false));
    let drained_in_callback = Arc::clone(&drained);
    let fault = OutputFault::default();
    let stream_fault = fault.clone();
    let stream = device.build_output_stream(
        config,
        move |output: &mut [f32], _| {
            if !session.is_active() {
                output.fill(0.0);
                return;
            }

            let volume = f32::from_bits(VOLUME_BITS.load(Ordering::Relaxed));
            let fill = pcm_rx.fill_output(output, volume, output_sample_rate, output_channels);
            if fill.drained {
                drained_in_callback.store(true, Ordering::SeqCst);
            }
        },
        move |err| stream_fault.report(&err),
        None,
    )?;
    stream.play()?;
    session.set_state(PlaybackState::Playing);

    // decode_loop owns the producer, so dropping it marks the ring finished.
    decode_loop(
        session,
        &mut *format,
        &mut *decoder,
        pcm_tx,
        track_id,
        &OutputTarget {
            channels: output_channels,
            sample_rate: output_sample_rate,
            fault: &fault,
        },
        stall,
    )?;

    // The stream ended normally: let the queued audio play out before the
    // output stream is dropped, unless playback is stopped meanwhile.
    let started = Instant::now();
    while session.is_active()
        && !fault.is_set()
        && !drained.load(Ordering::SeqCst)
        && started.elapsed() < MAX_DRAIN_WAIT
    {
        std::thread::sleep(Duration::from_millis(10));
    }
    fault.check()?;
    if session.is_active() && drained.load(Ordering::SeqCst) && output_sample_rate > 0 {
        // The device still holds up to one callback's worth of samples.
        std::thread::sleep(Duration::from_secs_f64(
            f64::from(OUTPUT_BUFFER_FRAMES) / f64::from(output_sample_rate),
        ));
    }
    Ok(())
}

/// Decodes ffmpeg's f32le output. Pipe reads can end anywhere, so the 1-3
/// bytes of an incomplete trailing sample are kept for the next read.
#[derive(Default)]
struct F32leReader {
    carry: [u8; 4],
    carry_len: usize,
}

impl F32leReader {
    fn decode(&mut self, bytes: &[u8]) -> Vec<f32> {
        let mut samples = Vec::with_capacity((self.carry_len + bytes.len()) / 4);
        let mut rest = bytes;

        if self.carry_len > 0 {
            let take = (4 - self.carry_len).min(rest.len());
            self.carry[self.carry_len..self.carry_len + take].copy_from_slice(&rest[..take]);
            self.carry_len += take;
            rest = &rest[take..];
            if self.carry_len < 4 {
                return samples;
            }
            samples.push(f32::from_le_bytes(self.carry));
            self.carry_len = 0;
        }

        let (whole, tail) = rest.as_chunks::<4>();
        samples.extend(whole.iter().map(|&bytes| f32::from_le_bytes(bytes)));
        self.carry[..tail.len()].copy_from_slice(tail);
        self.carry_len = tail.len();
        samples
    }
}

/// Owns an ffmpeg child and the threads that feed it or read its pipes.
///
/// On drop the feed is cancelled, the child is killed (an already-exited
/// child is not an error), waited on so it is reaped, and the threads are
/// joined. Feeder threads are queued before the stdout reader so the pump
/// drops its bridge before the writer is joined. Every exit from
/// `decode_aac_ffmpeg`, including `?` after the process is spawned, therefore
/// cleans up.
struct FfmpegGuard {
    child: Child,
    threads: Vec<JoinHandle<Result<()>>>,
    cancel_feed: Option<Arc<AtomicBool>>,
    /// Dropped after the child is reaped, which closes the loopback port.
    loopback: Option<LoopbackServer>,
    /// Upstream read error recorded by the piped AAC feeder before closing
    /// ffmpeg's stdin, so a mid-stream network drop is not mistaken for EOF.
    feed_error: Option<Arc<Mutex<Option<String>>>>,
    /// Cached exit status once the child has exited, so repeated polls stay
    /// consistent across prebuffering and playback.
    exit_status: Option<std::process::ExitStatus>,
}

impl FfmpegGuard {
    fn try_wait(&mut self) -> IoResult<Option<std::process::ExitStatus>> {
        if let Some(status) = self.exit_status {
            return Ok(Some(status));
        }
        if let Some(status) = self.child.try_wait()? {
            self.exit_status = Some(status);
        }
        Ok(self.exit_status)
    }

    fn upstream_error(&self) -> Option<String> {
        self.loopback
            .as_ref()
            .and_then(LoopbackServer::upstream_error)
            .or_else(|| {
                self.feed_error
                    .as_ref()
                    .and_then(|err| err.lock().unwrap_or_else(PoisonError::into_inner).clone())
            })
    }

    /// "ffmpeg exited unexpectedly", with the loopback server's or pipe
    /// feeder's last failure to fetch the stream, which says more than
    /// ffmpeg's exit status.
    fn exit_error(&self, status: std::process::ExitStatus) -> anyhow::Error {
        match self.upstream_error() {
            Some(upstream) => anyhow!("ffmpeg exited unexpectedly: {status}; {upstream}"),
            None => anyhow!("ffmpeg exited unexpectedly: {status}"),
        }
    }
}

impl Drop for FfmpegGuard {
    fn drop(&mut self) {
        if let Some(cancel) = &self.cancel_feed {
            cancel.store(true, Ordering::SeqCst);
        }
        // `Child::kill` returns `Ok` when the child has already exited. An
        // error means the same thing on some platforms; ignore it either way.
        // `wait` reaps the process, including one that already exited.
        // Killing also closes stdin, so a writer blocked on a full pipe wakes.
        let _ = self.child.kill();
        let _ = self.child.wait();
        for thread in self.threads.drain(..) {
            let _ = thread.join();
        }
    }
}

/// Copies an already-open elementary AAC body to ffmpeg's stdin, stripping
/// ICY metadata the probe requested. The pump polls `cancel` so drop can
/// unblock the writer, which is stuck in `ChannelSource`'s blocking read
/// until the bridge sender is dropped.
fn spawn_aac_feeder<W>(
    session: Session,
    cancel: Arc<AtomicBool>,
    rx: Receiver<IoResult<Bytes>>,
    icy_interval: Option<usize>,
    mut stdin: W,
    feed_error: Arc<Mutex<Option<String>>>,
) -> Vec<JoinHandle<Result<()>>>
where
    W: Write + Send + 'static,
{
    let (bridge_tx, bridge_rx) = mpsc::sync_channel(32);
    let pump = std::thread::spawn(move || -> Result<()> {
        loop {
            if cancel.load(Ordering::SeqCst) || !session.is_active() {
                break;
            }
            match rx.recv_timeout(Duration::from_millis(50)) {
                Ok(chunk) => {
                    if bridge_tx.send(chunk).is_err() {
                        break;
                    }
                }
                Err(RecvTimeoutError::Timeout) => continue,
                Err(RecvTimeoutError::Disconnected) => break,
            }
        }
        Ok(())
    });

    let writer = std::thread::spawn(move || -> Result<()> {
        let mut source = ChannelSource::new(bridge_rx, icy_interval, VecDeque::new());
        let mut buffer = [0u8; 16 * 1024];
        loop {
            let n = match source.read(&mut buffer) {
                Ok(0) => break,
                Ok(n) => n,
                Err(err) => {
                    if err.kind() != ErrorKind::UnexpectedEof {
                        *feed_error.lock().unwrap_or_else(PoisonError::into_inner) =
                            Some(err.to_string());
                    }
                    break;
                }
            };
            if stdin.write_all(&buffer[..n]).is_err() {
                break;
            }
        }
        let _ = stdin.flush();
        Ok(())
    });

    vec![pump, writer]
}

/// The ffmpeg program the engine runs. Found on `PATH`.
const FFMPEG: &str = "ffmpeg";

/// The ffmpeg command for `source`. Its arguments are visible to other
/// processes, so they hold no stream URL, header or identifier: the input is
/// `pipe:0` or the loopback server's random URL.
fn ffmpeg_command(
    program: &OsStr,
    source: &AacSource,
    sample_rate: u32,
    channels: usize,
) -> Command {
    let mut command = Command::new(program);
    command.arg("-hide_banner").arg("-loglevel").arg("error");
    match source {
        AacSource::Pipe { .. } => {
            command.arg("-protocol_whitelist").arg("pipe");
        }
        AacSource::Loopback(_) => {
            // `-reconnect` is an HTTP option. On a pipe it fails the process
            // with "Option reconnect not found".
            command
                .arg("-protocol_whitelist")
                .arg("http,tcp")
                .arg("-reconnect")
                .arg("1")
                .arg("-reconnect_streamed")
                .arg("1")
                .arg("-reconnect_delay_max")
                .arg("5");
            // A proxy from the environment would get the loopback request
            // and could not reach 127.0.0.1 on this machine.
            command.env_remove("http_proxy").env_remove("HTTP_PROXY");
        }
    }
    // No `-thread_queue_size`: ffmpeg 9 moved it to the muxer, so before
    // `-i` it fails the process ("cannot be applied to input url").
    command
        .arg("-fflags")
        .arg("nobuffer")
        .arg("-flags")
        .arg("low_delay")
        .arg("-i");
    match source {
        AacSource::Pipe { .. } => {
            command.arg("pipe:0");
        }
        AacSource::Loopback(server) => {
            command.arg(server.local_url());
        }
    }
    command
        .arg("-vn")
        .arg("-f")
        .arg("f32le")
        .arg("-ar")
        .arg(sample_rate.to_string())
        .arg("-ac")
        .arg(channels.to_string())
        .arg("pipe:1")
        .stdin(match source {
            AacSource::Pipe { .. } => Stdio::piped(),
            AacSource::Loopback(_) => Stdio::null(),
        })
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    command
}

fn spawn_ffmpeg_aac(
    session: Session,
    program: &OsStr,
    source: AacSource,
    sample_rate: u32,
    channels: usize,
) -> Result<FfmpegGuard> {
    let mut command = ffmpeg_command(program, &source, sample_rate, channels);
    let mut child = command
        .spawn()
        .context("failed to start ffmpeg; install ffmpeg to decode AAC/HE-AAC streams")?;

    let mut threads = Vec::new();
    let mut cancel_feed = None;
    let mut loopback = None;
    let mut feed_error = None;
    match source {
        AacSource::Pipe { rx, icy_interval } => {
            let Some(stdin) = child.stdin.take() else {
                let _ = child.kill();
                let _ = child.wait();
                return Err(anyhow!("ffmpeg stdin unavailable"));
            };
            let cancel = Arc::new(AtomicBool::new(false));
            let error = Arc::new(Mutex::new(None));
            threads.extend(spawn_aac_feeder(
                session,
                Arc::clone(&cancel),
                rx,
                icy_interval,
                stdin,
                Arc::clone(&error),
            ));
            cancel_feed = Some(cancel);
            feed_error = Some(error);
        }
        AacSource::Loopback(server) => loopback = Some(server),
    }

    Ok(FfmpegGuard {
        child,
        threads,
        cancel_feed,
        loopback,
        feed_error,
        exit_status: None,
    })
}

fn decode_aac_ffmpeg(session: Session, source: AacSource, stall: &StallWatch) -> Result<()> {
    session.set_state(PlaybackState::Buffering);
    let host = cpal::default_host();
    let device = host
        .default_output_device()
        .ok_or_else(|| anyhow!("no default output device"))?;
    let config = select_output_config(&device)?;
    let output_channels = usize::from(config.channels);
    let output_sample_rate = config.sample_rate;

    let prebuffer_samples = (output_sample_rate as usize).saturating_mul(output_channels) * 4;
    let prebuffer_frames = 96usize;
    let (pcm_tx, mut pcm_rx) = pcm_queue(session, prebuffer_samples);
    let queue = Arc::clone(&pcm_tx.counters);

    let mut ffmpeg = spawn_ffmpeg_aac(
        session,
        OsStr::new(FFMPEG),
        source,
        output_sample_rate,
        output_channels,
    )?;
    let fault = OutputFault::default();
    let producer_fault = fault.clone();
    let producer_stall = stall.clone();

    let child_stdout = ffmpeg
        .child
        .stdout
        .take()
        .ok_or_else(|| anyhow!("ffmpeg stdout unavailable"))?;
    let child_stderr = ffmpeg
        .child
        .stderr
        .take()
        .ok_or_else(|| anyhow!("ffmpeg stderr unavailable"))?;
    let child_stdout = BufReader::new(child_stdout);
    let child_stderr = BufReader::new(child_stderr);

    let stdout_thread = std::thread::spawn(move || -> Result<()> {
        let mut pcm_tx = pcm_tx;
        let mut child_stdout = child_stdout;
        let mut buffer = [0u8; 65536];
        let mut reader = F32leReader::default();
        while session.is_active() {
            let n = match child_stdout.read(&mut buffer) {
                Ok(n) => n,
                Err(err) if err.kind() == ErrorKind::UnexpectedEof => break,
                Err(_) => break,
            };
            if n == 0 {
                break;
            }

            let samples = reader.decode(&buffer[..n]);
            if samples.is_empty() {
                continue;
            }

            if !pcm_tx.push(&samples, || {
                session.is_active() && !producer_fault.is_set() && !producer_stall.expired()
            }) {
                break;
            }
            producer_stall.progress();
        }
        Ok(())
    });

    let stderr_thread = std::thread::spawn(move || -> Result<()> {
        let mut child_stderr = child_stderr;
        let mut buffer = [0u8; 2048];
        while let Ok(n) = child_stderr.read(&mut buffer) {
            if n == 0 {
                break;
            }
        }
        Ok(())
    });
    ffmpeg.threads.push(stdout_thread);
    ffmpeg.threads.push(stderr_thread);

    if let Err(error) = wait_for_ffmpeg_prebuffer(
        session,
        &mut ffmpeg,
        stall,
        &queue,
        prebuffer_samples as u64,
        prebuffer_frames as u64,
    ) {
        // Drop the consumer before joining the stdout thread, so a
        // producer blocked on a full ring observes `is_abandoned`.
        drop(pcm_rx);
        return Err(error);
    }

    if !session.is_active() {
        drop(pcm_rx);
        return Ok(());
    }

    let drained = Arc::new(AtomicBool::new(false));
    let drained_in_callback = Arc::clone(&drained);
    let stream = device.build_output_stream(
        config,
        move |output: &mut [f32], _| {
            if !session.is_active() {
                output.fill(0.0);
                return;
            }

            let volume = f32::from_bits(VOLUME_BITS.load(Ordering::Relaxed));
            let fill = pcm_rx.fill_output(output, volume, output_sample_rate, output_channels);
            if fill.drained {
                drained_in_callback.store(true, Ordering::SeqCst);
            }
        },
        {
            let fault = fault.clone();
            move |err| fault.report(&err)
        },
        None,
    )?;
    stream.play()?;
    session.set_state(PlaybackState::Playing);

    let ffmpeg_result = wait_for_ffmpeg_exit(session, &mut ffmpeg, &fault, stall, &queue);

    // The stdout thread's push gives up on a fault, so this join returns
    // even though the dead stream no longer drains the ring.
    drop(ffmpeg);
    fault.check()?;
    ffmpeg_result?;
    stall.check()?;

    // The stream ended normally: let the queued audio play out before the
    // output stream is dropped, unless playback is stopped meanwhile.
    if session.is_active() && queue.is_finished() {
        let started = Instant::now();
        while session.is_active()
            && !fault.is_set()
            && !drained.load(Ordering::SeqCst)
            && started.elapsed() < MAX_DRAIN_WAIT
        {
            std::thread::sleep(Duration::from_millis(10));
        }
        fault.check()?;
        if session.is_active() && drained.load(Ordering::SeqCst) && output_sample_rate > 0 {
            // The device still holds up to one callback's worth of samples.
            std::thread::sleep(Duration::from_secs_f64(
                f64::from(OUTPUT_BUFFER_FRAMES) / f64::from(output_sample_rate),
            ));
        }
    }
    Ok(())
}

/// Polls `ffmpeg` while audio plays until playback stops, a device fault or
/// stall occurs, or `ffmpeg` exits. A clean exit (`0`) after producing audio
/// with no upstream or feeder error ends playback normally; any other exit
/// returns an error so the reconnect path takes over.
fn wait_for_ffmpeg_exit(
    session: Session,
    ffmpeg: &mut FfmpegGuard,
    fault: &OutputFault,
    stall: &StallWatch,
    queue: &QueueCounters,
) -> Result<()> {
    while session.is_active() && !fault.is_set() && !stall.expired() {
        if let Some(status) = ffmpeg.try_wait()? {
            if !status.success() {
                return Err(ffmpeg.exit_error(status));
            }
            if queue.is_finished() {
                if ffmpeg.upstream_error().is_some() || queue.pushed_samples() == 0 {
                    return Err(ffmpeg.exit_error(status));
                }
                return Ok(());
            }
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    Ok(())
}

/// Waits until ffmpeg has queued `samples` samples or `chunks` chunks of
/// PCM in `queue`, finished decoding a short stream cleanly, or playback
/// stops. Fails if ffmpeg exits abnormally, with an upstream error, without
/// producing audio, or if the stall ceiling passes: ffmpeg that never writes
/// a sample (a stream that trickles, or that it cannot decode) used to keep
/// the session in `Buffering` for good.
fn wait_for_ffmpeg_prebuffer(
    session: Session,
    ffmpeg: &mut FfmpegGuard,
    stall: &StallWatch,
    queue: &QueueCounters,
    samples: u64,
    chunks: u64,
) -> Result<()> {
    while session.is_active() {
        let (queued_samples, queued_chunks) = queue.queued();
        if queued_samples >= samples || queued_chunks >= chunks {
            break;
        }
        if let Some(status) = ffmpeg.try_wait()? {
            if !status.success() {
                return Err(ffmpeg.exit_error(status));
            }
            if queue.is_finished() {
                if ffmpeg.upstream_error().is_some() || queue.pushed_samples() == 0 {
                    return Err(ffmpeg.exit_error(status));
                }
                break;
            }
        }
        stall.check()?;
        std::thread::sleep(Duration::from_millis(10));
    }
    Ok(())
}

/// Set by an output stream's error callback when the stream has stopped
/// playing, typically because its device was unplugged or the default
/// device changed. Without it the decoder would wait forever for a callback
/// to drain a full ring, and the session would sit in `Playing` in silence.
#[derive(Clone, Default)]
struct OutputFault(Arc<OnceLock<String>>);

impl OutputFault {
    /// Records `error` if it means the stream no longer plays. Glitches
    /// (xruns, refused realtime priority, an automatic reroute) are ignored.
    fn report(&self, error: &cpal::Error) {
        if output_error_stops_stream(error.kind()) {
            let _ = self.0.set(error.to_string());
        }
    }

    fn is_set(&self) -> bool {
        self.0.get().is_some()
    }

    /// `Err` once a fault was reported, so the caller takes the reconnect
    /// path and opens the (new) default device again.
    fn check(&self) -> Result<()> {
        match self.0.get() {
            Some(message) => Err(anyhow!("audio output stopped: {message}")),
            None => Ok(()),
        }
    }
}

/// How long an attempt may go without new audio before it is failed and the
/// reconnect path takes over. Counted from the hand-off to the decoder, so
/// the HTTP open (bounded by its own timeouts) does not use it up, and
/// restarted by every chunk of PCM that reaches the ring. The sibling apps
/// use the same 30 s.
const STALL_CEILING: Duration = Duration::from_secs(30);
/// How often a network read that is waiting for data looks at the ceiling.
const STALL_POLL: Duration = Duration::from_millis(100);

/// The stall ceiling of one attempt.
///
/// The HTTP read timeout only catches a server that sends nothing at all. A
/// server that trickles a byte now and then, or sends bytes that never
/// decode to audio, kept the session in `Buffering` or `Playing` in silence
/// forever, and so did ffmpeg when it produced no output. Progress is PCM
/// committed to the ring, so a device that stops taking audio without
/// reporting an error is caught as well.
#[derive(Clone)]
struct StallWatch(Arc<StallState>);

struct StallState {
    armed: Instant,
    ceiling: Duration,
    /// Milliseconds from `armed` to the last progress.
    last_progress_ms: AtomicU64,
}

impl StallWatch {
    /// Starts the ceiling now, at the hand-off.
    fn arm(ceiling: Duration) -> Self {
        Self(Arc::new(StallState {
            armed: Instant::now(),
            ceiling,
            last_progress_ms: AtomicU64::new(0),
        }))
    }

    /// Records that audio reached the ring, restarting the ceiling.
    fn progress(&self) {
        let now = u64::try_from(self.0.armed.elapsed().as_millis()).unwrap_or(u64::MAX);
        self.0.last_progress_ms.fetch_max(now, Ordering::Relaxed);
    }

    fn expired(&self) -> bool {
        let last = Duration::from_millis(self.0.last_progress_ms.load(Ordering::Relaxed));
        self.0.armed.elapsed().saturating_sub(last) >= self.0.ceiling
    }

    fn message(&self) -> String {
        format!(
            "stream stalled: no audio for {} s",
            self.0.ceiling.as_secs_f32()
        )
    }

    /// `Err` once the ceiling has passed without progress.
    fn check(&self) -> Result<()> {
        if self.expired() {
            Err(anyhow!(self.message()))
        } else {
            Ok(())
        }
    }

    /// [`Self::check`] for the `Read` side.
    fn check_io(&self) -> IoResult<()> {
        if self.expired() {
            Err(IoError::new(ErrorKind::TimedOut, self.message()))
        } else {
            Ok(())
        }
    }
}

/// Whether an output stream error means the stream has stopped or will not
/// follow the default device. WASAPI reports a default-device change as
/// `StreamInvalidated` and keeps the old endpoint; ALSA ends the stream on
/// `DeviceNotAvailable` and carries on after anything else.
fn output_error_stops_stream(kind: cpal::ErrorKind) -> bool {
    matches!(
        kind,
        cpal::ErrorKind::DeviceNotAvailable
            | cpal::ErrorKind::StreamInvalidated
            | cpal::ErrorKind::HostUnavailable
    )
}

/// A read error from symphonia ends playback normally only if the stream
/// itself ended. Anything else (a dropped connection) is a failure, so the
/// caller takes the reconnect path.
fn read_error(error: IoError) -> Result<()> {
    if error.kind() == ErrorKind::UnexpectedEof {
        Ok(())
    } else {
        Err(anyhow!("stream read failed: {error}"))
    }
}

/// The device the decoder feeds: its layout, and the fault its stream
/// reports.
struct OutputTarget<'a> {
    channels: usize,
    sample_rate: u32,
    fault: &'a OutputFault,
}

fn decode_loop(
    session: Session,
    format: &mut dyn FormatReader,
    decoder: &mut dyn AudioDecoder,
    mut pcm_tx: PcmProducer,
    track_id: u32,
    output: &OutputTarget<'_>,
    stall: &StallWatch,
) -> Result<()> {
    let mut resampler = Resampler::default();
    while session.is_active() && !output.fault.is_set() && !stall.expired() {
        let packet = match format.next_packet() {
            Ok(Some(packet)) => packet,
            Ok(None) => break,
            Err(SymphoniaError::IoError(error)) => return read_error(error),
            Err(error) => return Err(anyhow!("format read error: {error}")),
        };

        if packet.track_id != track_id {
            continue;
        }

        let decoded = match decoder.decode(&packet) {
            Ok(decoded) => decoded,
            Err(SymphoniaError::DecodeError(_)) => {
                DECODE_ERRORS.fetch_add(1, Ordering::Relaxed);
                continue;
            }
            Err(SymphoniaError::IoError(error)) => return read_error(error),
            Err(error) => return Err(anyhow!("decoder error: {error}")),
        };
        DECODED_PACKETS.fetch_add(1, Ordering::Relaxed);

        let input_channels = decoded.spec().channels().count();
        let input_rate = decoded.spec().rate();
        let mut samples = Vec::<f32>::with_capacity(decoded.samples_interleaved());
        decoded.copy_to_vec_interleaved(&mut samples);
        let remixed = remix_channels(&samples, input_channels, output.channels);
        // The device runs at its own rate. Played unconverted, a 44.1 kHz
        // stream on a 48 kHz device is 9% fast and sharp, and the callback
        // outruns the network so the ring keeps running dry.
        let resampled =
            resampler.process(&remixed, output.channels, input_rate, output.sample_rate)?;
        if !pcm_tx.push(&resampled, || {
            session.is_active() && !output.fault.is_set() && !stall.expired()
        }) {
            break;
        }
        if !resampled.is_empty() {
            stall.progress();
        }
    }

    output.fault.check()?;
    stall.check()
}

fn select_output_config(device: &cpal::Device) -> Result<cpal::StreamConfig> {
    let default_config = device.default_output_config()?;
    if default_config.sample_format() == cpal::SampleFormat::F32 {
        let mut config = default_config.config();
        config.buffer_size = BufferSize::Fixed(OUTPUT_BUFFER_FRAMES);
        return Ok(config);
    }

    let mut supported = device.supported_output_configs()?;
    if let Some(config) = supported.find(|cfg| cfg.sample_format() == cpal::SampleFormat::F32) {
        let mut config = config.with_max_sample_rate().config();
        config.buffer_size = BufferSize::Fixed(OUTPUT_BUFFER_FRAMES);
        return Ok(config);
    }

    Err(anyhow!("no f32 output stream config available"))
}

fn remix_channels(input: &[f32], input_channels: usize, output_channels: usize) -> Vec<f32> {
    if input_channels == 0 || output_channels == 0 {
        return Vec::new();
    }

    if input_channels == output_channels {
        return input.to_vec();
    }

    let mut remixed = Vec::with_capacity((input.len() / input_channels) * output_channels);
    for frame in input.chunks_exact(input_channels) {
        match (input_channels, output_channels) {
            (1, _) => {
                // Mono goes to the front left and right speakers, which are
                // channels 0 and 1 in every output layout.
                for channel in 0..output_channels {
                    remixed.push(if channel < 2 { frame[0] } else { 0.0 });
                }
            }
            (2, 1) => {
                // In f64: an f32 sum of two large finite samples overflows
                // to infinity, and halving first loses subnormal bits.
                remixed.push(((f64::from(frame[0]) + f64::from(frame[1])) * 0.5) as f32);
            }
            _ => {
                for channel in 0..output_channels {
                    remixed.push(*frame.get(channel).unwrap_or(&0.0));
                }
            }
        }
    }

    remixed
}

/// Lowest and highest stream sample rates the Symphonia path accepts.
///
/// The rate comes from the stream. Upsampling a 1 Hz stream to the device
/// rate would turn one packet into gigabytes of PCM, so rates outside the
/// range of real audio end the attempt instead.
const MIN_STREAM_RATE: u32 = 4_000;
const MAX_STREAM_RATE: u32 = 768_000;

/// Converts interleaved PCM from the stream's sample rate to the device's by
/// linear interpolation, carrying state across packets.
///
/// Positions are exact integers, so the output does not depend on how the
/// input was split into packets and does not drift: `n` input frames always
/// give `ceil((n - 1) * to / from)` output frames. Each output sample lies
/// between the two input samples it is interpolated from, so finite input
/// gives finite output.
#[derive(Default)]
struct Resampler {
    from: u32,
    to: u32,
    channels: usize,
    /// The last frame of the previous call, empty before the first.
    last: Vec<f32>,
    /// The next output frame's position in input frames, times `to`,
    /// counted from `last`. Always below `from` between calls.
    position: u64,
}

impl Resampler {
    fn process(&mut self, input: &[f32], channels: usize, from: u32, to: u32) -> Result<Vec<f32>> {
        if !(MIN_STREAM_RATE..=MAX_STREAM_RATE).contains(&from) {
            return Err(anyhow!("unsupported stream sample rate: {from} Hz"));
        }
        if to == 0 {
            return Err(anyhow!("output device reported a sample rate of 0 Hz"));
        }
        if (from, to, channels) != (self.from, self.to, self.channels) {
            // A new format starts a new signal.
            *self = Self {
                from,
                to,
                channels,
                ..Self::default()
            };
        }
        if channels == 0 {
            return Ok(Vec::new());
        }
        if from == to {
            return Ok(input.to_vec());
        }

        let frames = input.len() / channels;
        if frames == 0 {
            return Ok(Vec::new());
        }
        let carried = usize::from(!self.last.is_empty());
        // Frames addressable from `last`: index 0 is `last` when there is one.
        let available = frames + carried;
        let frame = |index: usize| -> &[f32] {
            if index < carried {
                &self.last
            } else {
                let start = (index - carried) * channels;
                &input[start..start + channels]
            }
        };

        let (from, to) = (u64::from(from), u64::from(to));
        let estimate = (frames as u64).saturating_mul(to) / from + 1;
        let mut output = Vec::with_capacity(
            usize::try_from(estimate)
                .unwrap_or(usize::MAX)
                .saturating_mul(channels),
        );
        let mut position = self.position;
        loop {
            let index = position / to;
            if index.saturating_add(1) >= available as u64 {
                break;
            }
            let index = index as usize;
            // f64 keeps the blend inside [a, b]: an f32 blend of two values
            // near f32::MAX can round past it to infinity.
            let weight = (position % to) as f64 / to as f64;
            let (a, b) = (frame(index), frame(index + 1));
            output.extend(
                a.iter()
                    .zip(b)
                    .map(|(&a, &b)| (f64::from(a) * (1.0 - weight) + f64::from(b) * weight) as f32),
            );
            position += from;
        }
        let last = frame(available - 1).to_vec();
        self.position = position - (available as u64 - 1) * to;
        self.last = last;
        Ok(output)
    }
}

struct ChannelSource {
    rx: Mutex<Receiver<IoResult<Bytes>>>,
    prebuffered_chunks: VecDeque<IoResult<Bytes>>,
    icy_interval: Option<usize>,
    bytes_until_meta: usize,
    current_chunk: Option<Bytes>,
    chunk_offset: usize,
    /// A network failure, repeated on every read once it has been seen.
    failure: Option<(ErrorKind, String)>,
    /// Fails reads once the attempt has gone too long without audio.
    stall: Option<StallWatch>,
}

impl ChannelSource {
    fn new(
        rx: Receiver<IoResult<Bytes>>,
        icy_interval: Option<usize>,
        prebuffered_chunks: VecDeque<IoResult<Bytes>>,
    ) -> Self {
        let icy_interval = icy_interval.filter(|&interval| interval > 0);
        let bytes_until_meta = icy_interval.unwrap_or(0);
        Self {
            rx: Mutex::new(rx),
            prebuffered_chunks,
            icy_interval,
            bytes_until_meta,
            current_chunk: None,
            chunk_offset: 0,
            failure: None,
            stall: None,
        }
    }

    /// Fails reads with `TimedOut` once `stall` expires, also while a read
    /// is waiting for the network. Without it a server that trickles bytes,
    /// or sends bytes that never decode, keeps the decoder reading forever.
    fn watch_stall(mut self, stall: StallWatch) -> Self {
        self.stall = Some(stall);
        self
    }

    /// The next network chunk, or `None` once the sender is gone.
    fn recv(&self) -> IoResult<Option<IoResult<Bytes>>> {
        let rx = self
            .rx
            .lock()
            .map_err(|_| IoError::other("receiver lock poisoned"))?;
        let Some(stall) = &self.stall else {
            return Ok(rx.recv().ok());
        };
        loop {
            stall.check_io()?;
            match rx.recv_timeout(STALL_POLL) {
                Ok(item) => return Ok(Some(item)),
                Err(RecvTimeoutError::Timeout) => continue,
                Err(RecvTimeoutError::Disconnected) => return Ok(None),
            }
        }
    }

    fn refill_chunk(&mut self) -> IoResult<bool> {
        loop {
            if let Some(chunk) = &self.current_chunk {
                if self.chunk_offset < chunk.len() {
                    return Ok(true);
                }
            }

            if let Some((kind, message)) = &self.failure {
                return Err(IoError::new(*kind, message.clone()));
            }

            let next = match self.stall.as_ref().map(StallWatch::check_io) {
                Some(Err(error)) => Some(Err(error)),
                _ => match self.prebuffered_chunks.pop_front() {
                    Some(item) => Some(item),
                    None => match self.recv() {
                        Ok(next) => next,
                        Err(error) => Some(Err(error)),
                    },
                },
            };

            match next {
                // An empty chunk is not the end of the stream; keep going.
                Some(Ok(bytes)) => {
                    self.current_chunk = Some(bytes);
                    self.chunk_offset = 0;
                }
                Some(Err(error)) => {
                    self.failure = Some((error.kind(), error.to_string()));
                    return Err(error);
                }
                None => return Ok(false),
            }
        }
    }

    fn read_raw(&mut self, out: &mut [u8]) -> IoResult<usize> {
        if out.is_empty() {
            return Ok(0);
        }

        if !self.refill_chunk()? {
            return Ok(0);
        }

        #[allow(
            clippy::expect_used,
            reason = "refill_chunk returns Ok(true) only after current_chunk is set"
        )]
        let chunk = self.current_chunk.as_ref().expect("chunk is available");
        let available = chunk.len().saturating_sub(self.chunk_offset);
        let to_copy = available.min(out.len());
        out[..to_copy].copy_from_slice(&chunk[self.chunk_offset..self.chunk_offset + to_copy]);
        self.chunk_offset += to_copy;
        Ok(to_copy)
    }

    fn read_raw_exact(&mut self, out: &mut [u8]) -> IoResult<()> {
        let mut filled = 0usize;
        while filled < out.len() {
            let n = self.read_raw(&mut out[filled..])?;
            if n == 0 {
                return Err(IoError::new(
                    ErrorKind::UnexpectedEof,
                    "stream ended while reading ICY metadata",
                ));
            }
            filled += n;
        }
        Ok(())
    }

    fn skip_raw_exact(&mut self, mut len: usize) -> IoResult<()> {
        let mut scratch = [0u8; 1024];
        while len > 0 {
            let target = len.min(scratch.len());
            self.read_raw_exact(&mut scratch[..target])?;
            len -= target;
        }
        Ok(())
    }

    /// Reads audio bytes into `out`, skipping metadata blocks. `written` is
    /// updated as bytes arrive, so a caller still gets them if a later part
    /// of the read fails.
    fn read_icy(&mut self, out: &mut [u8], interval: usize, written: &mut usize) -> IoResult<()> {
        // bytes_until_meta == 0 means a metadata block comes next, even when
        // the previous read stopped exactly at the boundary.
        while *written < out.len() {
            if self.bytes_until_meta == 0 {
                let mut length_byte = [0u8; 1];
                match self.read_raw_exact(&mut length_byte) {
                    Ok(()) => {
                        let metadata_len = usize::from(length_byte[0]) * 16;
                        if metadata_len > 0 {
                            self.skip_raw_exact(metadata_len)?;
                        }
                        self.bytes_until_meta = interval;
                    }
                    Err(err) if err.kind() == ErrorKind::UnexpectedEof => break,
                    Err(err) => return Err(err),
                }
                continue;
            }

            let can_read = (out.len() - *written).min(self.bytes_until_meta);
            let n = self.read_raw(&mut out[*written..*written + can_read])?;
            if n == 0 {
                break;
            }
            *written += n;
            self.bytes_until_meta -= n;
        }

        Ok(())
    }
}

impl Read for ChannelSource {
    fn read(&mut self, out: &mut [u8]) -> IoResult<usize> {
        if out.is_empty() {
            return Ok(0);
        }

        let Some(interval) = self.icy_interval else {
            return self.read_raw(out);
        };

        // A failure after some audio was read is reported by the next read:
        // network failures are sticky, and the end of the stream stays ended.
        let mut written = 0usize;
        match self.read_icy(out, interval, &mut written) {
            Err(error) if written == 0 => Err(error),
            _ => Ok(written),
        }
    }
}

impl Seek for ChannelSource {
    fn seek(&mut self, _pos: SeekFrom) -> IoResult<u64> {
        Err(IoError::new(
            ErrorKind::Unsupported,
            "live stream is not seekable",
        ))
    }
}

impl MediaSource for ChannelSource {
    fn is_seekable(&self) -> bool {
        false
    }

    fn byte_len(&self) -> Option<u64> {
        None
    }
}

fn prebuffer_stream(
    session: Session,
    rx: &Receiver<IoResult<Bytes>>,
    target_bytes: usize,
    max_wait: Duration,
) -> VecDeque<IoResult<Bytes>> {
    let mut total = 0usize;
    let mut chunks = VecDeque::new();
    let started = Instant::now();

    while session.is_active() && total < target_bytes && started.elapsed() < max_wait {
        let remaining = max_wait.saturating_sub(started.elapsed());
        let wait = remaining.min(Duration::from_millis(250));

        match rx.recv_timeout(wait) {
            Ok(Ok(chunk)) => {
                total += chunk.len();
                chunks.push_back(Ok(chunk));
            }
            Ok(Err(error)) => {
                // Nothing follows a failure; the reader reports it in order.
                chunks.push_back(Err(error));
                break;
            }
            Err(RecvTimeoutError::Timeout) => continue,
            Err(RecvTimeoutError::Disconnected) => break,
        }
    }

    chunks
}

/// Entry points for the `cargo fuzz` targets in `fuzz/`. Not part of the C ABI.
#[cfg(feature = "fuzzing")]
#[doc(hidden)]
#[allow(missing_docs, reason = "fuzz harness hooks, documented by the targets")]
pub mod fuzzing {
    use super::*;

    /// One session for the whole fuzz process, so `is_active` holds.
    fn session() -> Session {
        static SESSION: LazyLock<Option<Session>> = LazyLock::new(|| {
            PLAYING.store(false, Ordering::SeqCst);
            Session::begin()
        });
        SESSION.unwrap_or(Session {
            generation: GENERATION.load(Ordering::SeqCst),
        })
    }

    /// A closed channel holding `chunks`, the first `prebuffered` of them
    /// already taken off as a prebuffer.
    type QueuedChunks = (Receiver<IoResult<Bytes>>, VecDeque<IoResult<Bytes>>);

    fn channel_of(chunks: &[Vec<u8>], prebuffered: usize) -> QueuedChunks {
        let (tx, rx) = mpsc::sync_channel(chunks.len() + 1);
        let mut prebuffer = VecDeque::new();
        for (index, chunk) in chunks.iter().enumerate() {
            let chunk = Ok(Bytes::copy_from_slice(chunk));
            if index < prebuffered {
                prebuffer.push_back(chunk);
            } else {
                let _ = tx.send(chunk);
            }
        }
        (rx, prebuffer)
    }

    /// What a [`ChannelSource`] read loop returned.
    pub struct IcyRead {
        pub audio: Vec<u8>,
        /// The error that ended the loop, if it was not a clean `Ok(0)`.
        pub error: Option<ErrorKind>,
        /// Whether a read after the end returned the same end again.
        pub end_is_sticky: bool,
    }

    /// Reads `chunks` through [`ChannelSource`], cycling through
    /// `read_sizes` (each at least 1) for the buffer length.
    pub fn icy_read(
        chunks: &[Vec<u8>],
        prebuffered: usize,
        icy_interval: Option<usize>,
        read_sizes: &[usize],
    ) -> IcyRead {
        let (rx, prebuffer) = channel_of(chunks, prebuffered);
        let mut source = ChannelSource::new(rx, icy_interval, prebuffer);
        let mut audio = Vec::new();
        let mut sizes = read_sizes.iter().copied().cycle();
        let mut buffer = Vec::new();
        loop {
            let size = sizes.next().unwrap_or(4096).max(1);
            buffer.resize(size, 0);
            match source.read(&mut buffer) {
                Ok(0) => {
                    let again = matches!(source.read(&mut buffer), Ok(0));
                    return IcyRead {
                        audio,
                        error: None,
                        end_is_sticky: again,
                    };
                }
                Ok(n) => audio.extend_from_slice(&buffer[..n]),
                Err(error) => {
                    let again = match source.read(&mut buffer) {
                        Ok(0) => true,
                        Err(next) => next.kind() == error.kind(),
                        Ok(_) => false,
                    };
                    return IcyRead {
                        audio,
                        error: Some(error.kind()),
                        end_is_sticky: again,
                    };
                }
            }
        }
    }

    /// The device a fuzzed decode plays to.
    pub struct Device {
        pub channels: usize,
        pub sample_rate: u32,
        /// After this many samples the device is unplugged: the callback
        /// stops draining and the stream reports `DeviceNotAvailable`.
        pub unplug_after: Option<u64>,
    }

    /// What a fuzzed decode did.
    pub struct Decoded {
        /// Samples that reached the callback.
        pub samples: u64,
        /// Whether every sample the callback took was finite.
        pub finite: bool,
        /// `decode_loop`'s result, if the stream probed.
        pub result: Option<std::result::Result<(), String>>,
    }

    /// Probes and decodes `chunks` with the Symphonia path, draining the PCM
    /// ring on another thread.
    pub fn decode_stream(
        chunks: &[Vec<u8>],
        icy_interval: Option<usize>,
        content_type: Option<&str>,
        device: &Device,
    ) -> Decoded {
        let session = session();
        let (rx, prebuffer) = channel_of(chunks, 0);
        drop(prebuffer);
        let stall = StallWatch::arm(STALL_CEILING);
        let Ok(mut track) = open_symphonia_decoder(session, rx, content_type, icy_interval, &stall)
        else {
            return Decoded {
                samples: 0,
                finite: true,
                result: None,
            };
        };
        let (pcm_tx, mut pcm_rx) = pcm_queue_with_capacity(MAX_PCM_PUSH * 2);
        let fault = OutputFault::default();
        let stream_fault = fault.clone();
        let unplug_after = device.unplug_after;
        let drain = std::thread::spawn(move || {
            let mut output = vec![0.0f32; 4096];
            let mut total = 0u64;
            let mut finite = true;
            loop {
                if unplug_after.is_some_and(|limit| total >= limit) {
                    stream_fault.report(&cpal::Error::new(cpal::ErrorKind::DeviceNotAvailable));
                    // Keep the consumer alive, as a dead stream does.
                    return (total, finite, Some(pcm_rx));
                }
                let fill = pcm_rx.copy_into(&mut output, 1.0);
                let taken = usize::try_from(fill.samples).unwrap_or(usize::MAX);
                finite &= output[..taken].iter().all(|s| s.is_finite());
                total += fill.samples;
                if fill.drained {
                    return (total, finite, None);
                }
                if fill.samples == 0 {
                    std::thread::yield_now();
                }
            }
        });
        let result = decode_loop(
            session,
            &mut *track.format,
            &mut *track.decoder,
            pcm_tx,
            track.track_id,
            &OutputTarget {
                channels: device.channels,
                sample_rate: device.sample_rate,
                fault: &fault,
            },
            &stall,
        );
        let (samples, finite, _consumer) = drain.join().unwrap_or((0, true, None));
        Decoded {
            samples,
            finite,
            result: Some(result.map_err(|error| error.to_string())),
        }
    }

    /// Stream sample rates the Symphonia path accepts.
    pub const STREAM_RATES: std::ops::RangeInclusive<u32> = MIN_STREAM_RATE..=MAX_STREAM_RATE;

    /// [`super::Resampler`], for the property targets.
    #[derive(Default)]
    pub struct Resampler(super::Resampler);

    impl Resampler {
        /// `None` when a rate is out of range.
        pub fn process(
            &mut self,
            input: &[f32],
            channels: usize,
            from: u32,
            to: u32,
        ) -> Option<Vec<f32>> {
            self.0.process(input, channels, from, to).ok()
        }
    }

    /// Whether an output stream error of this kind stops playback.
    pub fn output_error_stops_stream(kind: cpal::ErrorKind) -> bool {
        super::output_error_stops_stream(kind)
    }

    /// A playback session without a playback thread, for the state machine
    /// target. That target runs in its own process, so nothing else shares
    /// the global state.
    #[derive(Clone, Copy)]
    pub struct FuzzSession(Session);

    /// [`Session::begin`].
    pub fn begin_session() -> Option<FuzzSession> {
        Session::begin().map(FuzzSession)
    }

    impl FuzzSession {
        /// Reports progress: `Starting`, `Buffering`, `Playing` or
        /// `Reconnecting` by `state % 4`.
        pub fn report(self, state: u8) {
            self.0.set_state(match state % 4 {
                0 => PlaybackState::Starting,
                1 => PlaybackState::Buffering,
                2 => PlaybackState::Playing,
                _ => PlaybackState::Reconnecting,
            });
        }

        /// Ends the session, as its playback thread does.
        pub fn finish(self, failed: bool) {
            self.0.finish(if failed {
                Err(anyhow!("session failed"))
            } else {
                Ok(())
            });
        }

        pub fn is_current(self) -> bool {
            self.0.is_current()
        }
    }

    /// A `cascadia_audio_start` call that is rejected before a session
    /// starts: a null pointer, or a URL that is not UTF-8.
    pub fn start_rejected(null: bool) -> i32 {
        if null {
            // SAFETY: a null URL is allowed and rejected.
            unsafe { cascadia_audio_start(std::ptr::null()) }
        } else {
            // SAFETY: a NUL-terminated string that outlives the call.
            unsafe { cascadia_audio_start(c"\xff".as_ptr()) }
        }
    }

    pub fn last_error() -> String {
        LAST_ERROR
            .lock()
            .map(|error| error.clone())
            .unwrap_or_default()
    }

    /// Parses the `icy-metaint` values of one response, in header order.
    pub fn parse_icy_metaint(values: &[&[u8]]) -> Option<usize> {
        super::parse_icy_metaint(values.iter().copied())
    }

    /// 0 Symphonia, 1 elementary AAC, 2 seekable MP4.
    pub fn classify(content_type: Option<&str>, url: &str, sniff: Option<&[u8]>) -> u8 {
        match classify_probed_audio(content_type, url, sniff) {
            ProbedAudio::Symphonia => 0,
            ProbedAudio::ElementaryAac => 1,
            ProbedAudio::SeekableMp4 => 2,
        }
    }

    pub fn redact_stream_url(url: &str) -> String {
        super::redact_stream_url(url)
    }

    /// A loopback request's byte range as `(start, end)`, or the status the
    /// server refuses it with (400, 404 or 405).
    pub type LoopbackRequest = Result<Option<(u64, Option<u64>)>, u16>;

    /// Parses a loopback request head addressed to `/{secret}`.
    pub fn loopback_request(head: &[u8], secret: &str) -> LoopbackRequest {
        loopback::parse_request_head(head, secret)
            .map(|range| range.map(|range| (range.start, range.end)))
            .map_err(|refusal| match refusal {
                loopback::Refusal::BadRequest => 400,
                loopback::Refusal::NotFound => 404,
                loopback::Refusal::MethodNotAllowed => 405,
            })
    }

    /// Parses a `Range` header value the loopback server would forward.
    pub fn loopback_range(value: &[u8]) -> Option<(u64, Option<u64>)> {
        loopback::parse_range(value).map(|range| (range.start, range.end))
    }

    pub const LOOPBACK_MAX_REQUEST_HEAD: usize = loopback::MAX_REQUEST_HEAD;

    /// Serves `chunks` as successive reads, without ever returning an
    /// empty read, which would mean the client closed.
    struct ChunkedReader<'a> {
        chunks: std::slice::Iter<'a, Vec<u8>>,
    }

    impl tokio::io::AsyncRead for ChunkedReader<'_> {
        fn poll_read(
            mut self: std::pin::Pin<&mut Self>,
            _cx: &mut std::task::Context<'_>,
            buf: &mut tokio::io::ReadBuf<'_>,
        ) -> std::task::Poll<IoResult<()>> {
            // Each read returns at most one chunk, as one TCP segment would.
            if let Some(chunk) = self.chunks.next() {
                let take = chunk.len().min(buf.remaining());
                buf.put_slice(&chunk[..take]);
            }
            std::task::Poll::Ready(Ok(()))
        }
    }

    /// Reads a request head the way the loopback server does, from a client
    /// that sends `chunks` (each non-empty, at most 1 KiB) and then closes.
    pub fn loopback_read_head(chunks: &[Vec<u8>]) -> Option<Vec<u8>> {
        let mut reader = ChunkedReader {
            chunks: chunks.iter(),
        };
        futures::executor::block_on(loopback::read_request_head(&mut reader))
    }

    pub fn redact_urls_in_text(text: &str) -> String {
        super::redact_urls_in_text(text)
    }

    pub fn redact_http_error(text: &str, url: &str, error_url: Option<&str>) -> String {
        super::redact_http_error(text, url, error_url)
    }

    pub fn f32le_decode(pieces: &[&[u8]]) -> Vec<f32> {
        let mut reader = F32leReader::default();
        let mut samples = Vec::new();
        for piece in pieces {
            samples.extend(reader.decode(piece));
        }
        samples
    }

    pub fn remix_channels(
        input: &[f32],
        input_channels: usize,
        output_channels: usize,
    ) -> Vec<f32> {
        super::remix_channels(input, input_channels, output_channels)
    }

    /// Stores `message` as the last error, as a failed session would.
    pub fn set_last_error(message: &str) {
        set_error(message);
    }

    /// Samples and chunks queued in `consumer`'s ring, as the telemetry
    /// reports them.
    pub fn queue_counters(consumer: &PcmConsumer) -> (u64, u64) {
        consumer.counters.queued()
    }

    pub fn fill_samples(fill: &CallbackFill) -> (u64, bool, bool) {
        (fill.samples, fill.gap, fill.drained)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::cell::{Cell, RefCell};
    use std::io::Write;
    use std::net::{TcpListener, TcpStream};
    use std::rc::Rc;

    const SINE_MP3: &[u8] = include_bytes!("../tests/fixtures/sine-1s.mp3");

    /// The playback state is process-global, so tests that read or write it
    /// take this lock instead of relying on `--test-threads=1`.
    static GLOBAL_STATE: Mutex<()> = Mutex::new(());

    fn lock_global_state() -> MutexGuard<'static, ()> {
        GLOBAL_STATE.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Starts a session without a playback thread. Call with the global state
    /// lock held, and `end_test_session` when done.
    fn begin_test_session() -> Session {
        PLAYING.store(false, Ordering::SeqCst);
        Session::begin().expect("no session is playing")
    }

    fn end_test_session() {
        PLAYING.store(false, Ordering::SeqCst);
        set_state(PlaybackState::Stopped);
        clear_error();
    }

    fn source_from_chunks(
        chunks: &[&[u8]],
        icy_interval: Option<usize>,
        prebuffered: usize,
    ) -> ChannelSource {
        let (tx, rx) = mpsc::sync_channel(chunks.len() + 1);
        let mut prebuffer = VecDeque::new();
        for (index, chunk) in chunks.iter().enumerate() {
            let chunk = Ok(Bytes::copy_from_slice(chunk));
            if index < prebuffered {
                prebuffer.push_back(chunk);
            } else {
                tx.send(chunk).expect("send chunk");
            }
        }
        drop(tx);
        ChannelSource::new(rx, icy_interval, prebuffer)
    }

    fn read_in_steps(source: &mut ChannelSource, step: usize) -> Vec<u8> {
        let mut output = Vec::new();
        let mut buffer = vec![0u8; step];
        loop {
            let n = source.read(&mut buffer).expect("read stream");
            if n == 0 {
                return output;
            }
            output.extend_from_slice(&buffer[..n]);
        }
    }

    /// Builds an ICY wire stream from `audio`: a metadata block after every
    /// `interval` audio bytes, with lengths cycling through 0, 1, 2 and 3
    /// blocks of 16 bytes.
    fn icy_wire(audio: &[u8], interval: usize) -> Vec<u8> {
        let mut wire = Vec::new();
        for (index, block) in audio.chunks(interval).enumerate() {
            wire.extend_from_slice(block);
            if block.len() == interval {
                let blocks = (index % 4) as u8;
                wire.push(blocks);
                wire.extend(std::iter::repeat_n(b'#', usize::from(blocks) * 16));
            }
        }
        wire
    }

    #[test]
    fn detects_aac_from_content_type() {
        assert!(is_likely_aac(
            Some("audio/aacp"),
            "https://example.com/stream",
            None
        ));
    }

    #[test]
    fn an_aac_extension_before_a_fragment_is_aac() {
        assert_eq!(
            classify_probed_audio(None, "https://example.com/live.aac#t=1", None),
            ProbedAudio::ElementaryAac
        );
        assert_eq!(
            classify_probed_audio(None, "https://example.com/live.AACP#x?y", None),
            ProbedAudio::ElementaryAac
        );
    }

    #[test]
    fn detects_aac_from_url_extension() {
        assert!(is_likely_aac(
            None,
            "https://example.com/live/channel.aac?token=abc",
            None
        ));
    }

    #[test]
    fn detects_aac_from_adts_sync_word() {
        assert!(is_likely_aac(
            None,
            "https://example.com/live",
            Some(&[0xFF, 0xF1, 0x50, 0x80])
        ));
    }

    #[test]
    fn does_not_misclassify_mp3_stream() {
        assert!(!is_likely_aac(
            Some("audio/mpeg"),
            "https://example.com/live.mp3",
            Some(&[0x49, 0x44, 0x33, 0x04])
        ));
    }

    #[test]
    fn redacts_stream_urls_to_scheme_host_and_port() {
        for (url, origin) in [
            (
                "https://example.com/live/channel.aac?token=abc",
                "https://example.com",
            ),
            (
                "https://user:s3cret@example.com:8000/stream",
                "https://example.com:8000",
            ),
            (
                "https://user:s3cret@example.com/live.mp3?token=abc&sig=def",
                "https://example.com",
            ),
            ("http://token@127.0.0.1:9/a", "http://127.0.0.1:9"),
            (
                "http://user:pw@[::1]:8080/live?token=abc",
                "http://[::1]:8080",
            ),
            // '@' in the path is not userinfo, and the path goes anyway.
            ("https://example.com/user@name?x=1", "https://example.com"),
            // Tokens in the path, the fragment, or after a backslash, which
            // URL parsers read as a slash.
            (
                "https://radio.example/listen/SECRETKEY/stream.mp3",
                "https://radio.example",
            ),
            ("http://radio.example#SECRET", "http://radio.example"),
            ("http://radio.example\\SECRET", "http://radio.example"),
            // Scheme and host case, and a default port, are normalised.
            (
                "HTTPS://Radio.Example:443/a?t=SECRET",
                "https://radio.example",
            ),
        ] {
            assert_eq!(redact_stream_url(url), origin, "{url}");
        }
        let once = redact_stream_url("https://user:pw@h/a?t=1");
        assert_eq!(redact_stream_url(&once), once);

        // Not an absolute URL: `user:pw@host` parses as scheme `user`, and
        // the old redaction returned it whole, password included.
        for url in [
            "user:pw@radio.example/a?t=SECRET",
            "radio.example/SECRET",
            "",
            "http://",
        ] {
            assert_eq!(redact_stream_url(url), HIDDEN_URL, "{url}");
        }

        let embedded = "request failed for stream URL: https://user:pw@h/a?token=abc: error sending request for url (https://user:pw@h/a?token=abc)";
        let redacted = redact_urls_in_text(embedded);
        assert_eq!(
            redacted,
            "request failed for stream URL: https://h: error sending request for url (https://h)"
        );
        assert!(!redacted.contains("pw"));
        assert!(!redacted.contains("token"));
    }

    #[test]
    fn redacts_urls_in_any_letter_case() {
        // `str::find("http://")` missed these.
        assert_eq!(
            redact_urls_in_text("failed: HTTP://user:pw@h/listen/SECRET?t=SECRET: closed"),
            "failed: http://h: closed"
        );
        assert_eq!(
            redact_urls_in_text("see (HtTpS://h/SECRET) or https://g/SECRET"),
            "see (https://h) or https://g"
        );
        assert_eq!(
            redact_urls_in_text("café https://h/é?t=1 ok"),
            "café https://h ok"
        );
    }

    #[test]
    fn sniffed_aac_reuses_the_open_stream_unless_it_is_mp4() {
        assert_eq!(
            classify_probed_audio(Some("audio/aacp"), "https://example.com/stream", None),
            ProbedAudio::ElementaryAac
        );
        assert_eq!(
            classify_probed_audio(
                None,
                "https://example.com/live",
                Some(&[0xFF, 0xF1, 0x50, 0x80])
            ),
            ProbedAudio::ElementaryAac
        );
        assert_eq!(
            classify_probed_audio(Some("audio/mpeg"), "https://example.com/live.mp3", None),
            ProbedAudio::Symphonia
        );
        assert_eq!(
            classify_probed_audio(Some("audio/mp4"), "https://example.com/stream", None),
            ProbedAudio::SeekableMp4
        );
        assert!(is_likely_aac(
            None,
            "https://example.com/live/channel.aac?token=abc",
            None
        ));
    }

    #[test]
    fn aac_feeder_strips_icy_metadata_and_unblocks_when_cancelled() {
        let _guard = lock_global_state();
        struct ResetPlayback;
        impl Drop for ResetPlayback {
            fn drop(&mut self) {
                end_test_session();
            }
        }
        let _reset = ResetPlayback;
        let session = begin_test_session();

        let audio = b"ABCDEFGH";
        let wire = icy_wire(audio, 4);
        let (tx, rx) = mpsc::sync_channel(4);
        tx.send(Ok(Bytes::from(wire))).expect("send");
        drop(tx);

        let (mut reader, writer) = std::io::pipe().expect("pipe");
        let cancel = Arc::new(AtomicBool::new(false));
        let feed_error = Arc::new(Mutex::new(None));
        let threads = spawn_aac_feeder(
            session,
            Arc::clone(&cancel),
            rx,
            Some(4),
            writer,
            Arc::clone(&feed_error),
        );
        let mut output = Vec::new();
        reader.read_to_end(&mut output).expect("read feeder output");
        for thread in threads {
            thread.join().expect("feeder thread").expect("feeder");
        }
        assert_eq!(output, audio);
        assert_eq!(*feed_error.lock().expect("feed_error"), None);

        let (_hold, rx) = mpsc::sync_channel::<IoResult<Bytes>>(1);
        let (mut reader, writer) = std::io::pipe().expect("pipe");
        let cancel = Arc::new(AtomicBool::new(false));
        let threads = spawn_aac_feeder(
            session,
            Arc::clone(&cancel),
            rx,
            None,
            writer,
            Arc::new(Mutex::new(None)),
        );
        let started = Instant::now();
        cancel.store(true, Ordering::SeqCst);
        for thread in threads {
            thread.join().expect("feeder thread").expect("feeder");
        }
        assert!(
            started.elapsed() < Duration::from_secs(2),
            "cancel took {:?}",
            started.elapsed()
        );
        let mut output = Vec::new();
        reader.read_to_end(&mut output).expect("read");
        assert!(output.is_empty());
    }

    #[test]
    fn remix_channels_handles_common_layouts() {
        assert_eq!(
            remix_channels(&[0.5, -0.25], 1, 2),
            vec![0.5, 0.5, -0.25, -0.25]
        );
        assert_eq!(remix_channels(&[0.8, -0.2, 0.1, 0.3], 2, 1), vec![0.3, 0.2]);
        assert_eq!(remix_channels(&[1.0, 0.5, 0.25], 3, 2), vec![1.0, 0.5]);
        assert!(remix_channels(&[1.0, 2.0], 0, 2).is_empty());
    }

    #[test]
    fn remix_channels_sends_mono_to_both_front_speakers() {
        assert_eq!(
            remix_channels(&[0.5], 1, 6),
            vec![0.5, 0.5, 0.0, 0.0, 0.0, 0.0]
        );
        assert_eq!(remix_channels(&[0.5], 1, 1), vec![0.5]);
    }

    #[test]
    fn channel_source_strips_icy_metadata() {
        let (tx, rx) = mpsc::sync_channel(4);
        tx.send(Ok(Bytes::from_static(b"ABCD")))
            .expect("send audio");
        tx.send(Ok(Bytes::from_static(b"\x01")))
            .expect("send metadata length");
        tx.send(Ok(Bytes::from(vec![b'x'; 16])))
            .expect("send metadata payload");
        tx.send(Ok(Bytes::from_static(b"EFGH")))
            .expect("send tail audio");
        drop(tx);

        let mut source = ChannelSource::new(rx, Some(4), VecDeque::new());
        let mut output = Vec::new();
        source.read_to_end(&mut output).expect("read stream");
        assert_eq!(output, b"ABCDEFGH");
    }

    #[test]
    fn channel_source_strips_icy_metadata_when_a_read_ends_on_the_boundary() {
        let mut wire = b"ABCD".to_vec();
        wire.push(1);
        wire.extend([b'x'; 16]);
        wire.extend(b"EFGH");

        let mut source = source_from_chunks(&[&wire], Some(4), 0);
        assert_eq!(read_in_steps(&mut source, 4), b"ABCDEFGH");
    }

    #[test]
    fn channel_source_icy_output_does_not_depend_on_chunk_or_read_sizes() {
        let audio: Vec<u8> = (0..300u32).map(|i| (i * 7 % 251) as u8).collect();
        for interval in [1usize, 2, 3, 4, 7, 16, 64, 299, 300, 301] {
            let wire = icy_wire(&audio, interval);
            for chunk_size in [1usize, 2, 3, 4, 5, 8, 13, 17, 64, wire.len()] {
                let chunks: Vec<&[u8]> = wire.chunks(chunk_size).collect();
                for read_size in (1usize..=33).chain([interval, interval + 1, 4096]) {
                    let prebuffered = read_size % 3;
                    let mut source = source_from_chunks(&chunks, Some(interval), prebuffered);
                    assert_eq!(
                        read_in_steps(&mut source, read_size),
                        audio,
                        "interval {interval}, chunk size {chunk_size}, read size {read_size}"
                    );
                }
            }
        }
    }

    #[test]
    fn channel_source_icy_output_is_clean_through_symphonia_reads() {
        // Real metaint values with TCP-sized chunks, read the way the
        // decoder reads them.
        let audio: Vec<u8> = (0..256 * 1024u32).map(|i| (i % 251) as u8).collect();
        for interval in [8192usize, 16000, 16384] {
            let wire = icy_wire(&audio, interval);
            let chunks: Vec<&[u8]> = wire.chunks(1460).collect();
            let source = source_from_chunks(&chunks, Some(interval), 0);
            let mut mss = MediaSourceStream::new(Box::new(source), Default::default());
            let mut output = Vec::new();
            mss.read_to_end(&mut output).expect("read stream");
            assert!(output == audio, "metaint {interval}: audio corrupted");
        }
    }

    #[test]
    fn icy_metaint_takes_only_one_to_fifteen_ascii_digits() {
        let one = |value: &[u8]| parse_icy_metaint([value]);
        // `str::parse::<usize>` took all of these.
        for value in [
            &b"+16"[..],
            b"0016000000000000",
            b"9999999999999999",
            b"18446744073709551615",
            "\u{a0}16".as_bytes(),
            b"\n16",
            b"16\r",
            b"\x0b16",
        ] {
            assert_eq!(one(value), None, "{:?}", String::from_utf8_lossy(value));
        }
        for value in [
            &b"-16"[..],
            b"0x10",
            b"1.6e1",
            b"16.0",
            b"0b10000",
            b"1 6",
            b"",
            b" \t ",
            "\u{661}\u{666}".as_bytes(),
            "\u{ff11}\u{ff16}".as_bytes(),
        ] {
            assert_eq!(one(value), None, "{:?}", String::from_utf8_lossy(value));
        }
        assert_eq!(one(b"16"), Some(16));
        assert_eq!(one(b"\t 16 \t"), Some(16));
        assert_eq!(one(b"0000000000016"), Some(16));
        assert_eq!(one(b"999999999999999"), Some(999_999_999_999_999));
    }

    #[test]
    fn repeated_icy_metaint_headers_must_agree() {
        assert_eq!(parse_icy_metaint([&b"16000"[..], b"16000"]), Some(16000));
        assert_eq!(parse_icy_metaint([&b"16000"[..], b" 016000"]), Some(16000));
        // The first header used to win.
        assert_eq!(parse_icy_metaint([&b"16000"[..], b"8192"]), None);
        assert_eq!(parse_icy_metaint([&b"16000"[..], b"+16000"]), None);
        assert_eq!(parse_icy_metaint([&b"0"[..], b"16000"]), None);
    }

    #[test]
    fn icy_metaint_zero_means_no_metadata() {
        let one = |value: &str| parse_icy_metaint([value.as_bytes()]);
        assert_eq!(one("0"), None);
        assert_eq!(one("16000"), Some(16000));
        assert_eq!(one(" 8192 "), Some(8192));
        assert_eq!(one("not a number"), None);
        assert_eq!(parse_icy_metaint(std::iter::empty()), None);

        let mut source = source_from_chunks(&[b"\x00\x00\x00AUDIO"], Some(0), 0);
        assert_eq!(read_in_steps(&mut source, 4096), b"\x00\x00\x00AUDIO");
    }

    #[test]
    fn channel_source_reports_network_failure_after_buffered_audio() {
        let (tx, rx) = mpsc::sync_channel(4);
        tx.send(Ok(Bytes::from_static(b"ABCD")))
            .expect("send audio");
        tx.send(Err(IoError::other("connection reset")))
            .expect("send failure");
        drop(tx);

        let mut source = ChannelSource::new(rx, None, VecDeque::new());
        let mut buffer = [0u8; 16];
        assert_eq!(source.read(&mut buffer).expect("buffered audio"), 4);
        for _ in 0..2 {
            let error = source.read(&mut buffer).expect_err("failure is sticky");
            assert_eq!(error.kind(), ErrorKind::Other);
        }
    }

    #[test]
    fn channel_source_skips_empty_chunks() {
        let mut source = source_from_chunks(&[b"AB", b"", b"CD"], None, 0);
        assert_eq!(read_in_steps(&mut source, 16), b"ABCD");
    }

    #[test]
    fn callback_fill_carries_samples_across_callbacks_and_pads_silence() {
        let _guard = lock_global_state();
        let (mut producer, mut consumer) = pcm_queue_with_capacity(4096);
        let samples: Vec<f32> = (0..3000).map(|i| i as f32).collect();
        assert!(producer.push(&samples, || true));
        drop(producer);

        let mut played = Vec::new();
        let mut output = vec![0.0f32; 512];
        let mut consumed_total = 0u64;
        for callback in 0..6 {
            let fill = consumer.copy_into(&mut output, 1.0);
            consumed_total += fill.samples;
            assert!(!fill.gap, "callback {callback}");
            assert_eq!(fill.drained, callback == 5, "callback {callback}");
            played.extend_from_slice(&output);
        }
        assert_eq!(consumed_total, 3000);
        assert!(played[3000..].iter().all(|&sample| sample == 0.0));
        assert_eq!(&played[..3000], &samples[..]);
    }

    #[test]
    fn underrun_writes_silence_without_counting_a_finished_stream() {
        let _guard = lock_global_state();
        let (producer, mut consumer) = pcm_queue_with_capacity(128);
        let mut output = vec![0.5f32; 32];
        let fill = consumer.copy_into(&mut output, 1.0);
        assert!(fill.gap);
        assert!(!fill.drained);
        assert_eq!(fill.samples, 0);
        assert!(output.iter().all(|&sample| sample == 0.0));

        drop(producer);
        output.fill(0.5);
        let fill = consumer.copy_into(&mut output, 1.0);
        assert!(!fill.gap);
        assert!(fill.drained);
        assert!(output.iter().all(|&sample| sample == 0.0));
    }

    #[test]
    fn producer_and_consumer_interleave_without_tearing() {
        let _guard = lock_global_state();
        let (mut producer, mut consumer) = pcm_queue_with_capacity(256);
        let total = 20_000usize;
        let producer_thread = std::thread::spawn(move || {
            let samples: Vec<f32> = (0..total).map(|i| i as f32).collect();
            for chunk in samples.chunks(64) {
                assert!(producer.push(chunk, || true));
            }
        });

        let mut got = Vec::with_capacity(total);
        let mut output = vec![0.0f32; 128];
        while got.len() < total {
            let fill = consumer.copy_into(&mut output, 1.0);
            if fill.samples == 0 {
                std::thread::yield_now();
                continue;
            }
            got.extend_from_slice(&output[..fill.samples as usize]);
        }
        producer_thread.join().expect("producer thread");
        let expected: Vec<f32> = (0..total).map(|i| i as f32).collect();
        assert_eq!(got, expected);
    }

    #[test]
    fn stop_discards_an_uncommitted_chunk_and_unblocks_the_producer() {
        let _guard = lock_global_state();
        let active = Arc::new(AtomicBool::new(true));
        let (mut producer, mut consumer) = pcm_queue_with_capacity(64);
        // Fill the ring, so the next push waits with nothing published.
        assert!(producer.push(&[0.5; 64], || true));
        let still_active = Arc::clone(&active);
        let started = Instant::now();
        let producer_thread = std::thread::spawn(move || {
            producer.push(&vec![1.0; 1000], || still_active.load(Ordering::Relaxed))
        });
        std::thread::sleep(Duration::from_millis(20));
        active.store(false, Ordering::Relaxed);
        let pushed = producer_thread.join().expect("producer thread");
        assert!(!pushed);
        assert!(
            started.elapsed() < Duration::from_secs(2),
            "producer stayed blocked after stop"
        );

        let mut output = vec![0.0f32; 128];
        let fill = consumer.copy_into(&mut output, 1.0);
        assert_eq!(fill.samples, 64);
        assert!(output[..64].iter().all(|&sample| sample == 0.5));
        assert!(output[64..].iter().all(|&sample| sample == 0.0));
    }

    /// Found by the `pcm_queue` fuzz target: a 77-sample push into the
    /// 2-sample ring `pcm_queue_with_capacity(0)` makes. The callback reads
    /// only published pieces, so a piece longer than the ring waited forever
    /// for room it was holding itself.
    #[test]
    fn a_chunk_longer_than_the_ring_still_reaches_the_callback() {
        let _guard = lock_global_state();
        let (mut producer, mut consumer) = pcm_queue_with_capacity(0);
        let counters = Arc::clone(&consumer.counters);
        let samples: Vec<f32> = (0..77).map(|i| i as f32).collect();
        let expected = samples.clone();
        let stop = Arc::new(AtomicBool::new(false));
        let producer_stop = Arc::clone(&stop);
        let producer_thread = std::thread::spawn(move || {
            producer.push(&samples, || !producer_stop.load(Ordering::Relaxed))
        });

        let started = Instant::now();
        let mut played = Vec::new();
        let mut output = [0.0f32; 3];
        loop {
            let fill = consumer.fill_output(&mut output, 1.0, 48_000, 2);
            played.extend_from_slice(&output[..fill.samples as usize]);
            if fill.drained {
                break;
            }
            if started.elapsed() > Duration::from_secs(5) {
                stop.store(true, Ordering::Relaxed);
                break;
            }
            std::thread::yield_now();
        }
        assert!(producer_thread.join().expect("producer thread"));
        assert_eq!(played, expected);
        assert_eq!(counters.queued(), (0, 0));
    }

    #[test]
    fn copy_into_applies_volume() {
        let _guard = lock_global_state();
        let (mut producer, mut consumer) = pcm_queue_with_capacity(32);
        assert!(producer.push(&[2.0, -2.0], || true));
        drop(producer);
        let mut output = [0.0; 2];
        let fill = consumer.copy_into(&mut output, 0.5);
        assert_eq!(fill.samples, 2);
        assert_eq!(output, [1.0, -1.0]);
    }

    #[test]
    fn f32le_reader_keeps_samples_split_across_reads() {
        let samples = [0.5f32, -0.5, 0.25, -0.25];
        let pcm: Vec<u8> = samples.iter().flat_map(|s| s.to_le_bytes()).collect();

        let mut reader = F32leReader::default();
        let mut decoded = reader.decode(&pcm[..6]);
        decoded.extend(reader.decode(&pcm[6..]));
        assert_eq!(decoded, samples);

        let mut reader = F32leReader::default();
        let decoded: Vec<f32> = pcm.iter().flat_map(|b| reader.decode(&[*b])).collect();
        assert_eq!(decoded, samples);
    }

    #[test]
    fn latency_uses_the_exact_sample_rate() {
        let _guard = lock_global_state();
        update_latency(11025, 11025, 1);
        assert_eq!(LATENCY_MS.load(Ordering::SeqCst), 1000);

        update_latency(800, 800, 1);
        assert_eq!(LATENCY_MS.load(Ordering::SeqCst), 1000);

        update_latency(800, 0, 2);
        assert_eq!(LATENCY_MS.load(Ordering::SeqCst), 0);
    }

    #[test]
    fn prebuffer_stream_collects_until_target() {
        let _guard = lock_global_state();
        let session = begin_test_session();
        let (tx, rx) = mpsc::sync_channel(4);
        tx.send(Ok(Bytes::from_static(b"abc"))).expect("send first");
        tx.send(Ok(Bytes::from_static(b"def")))
            .expect("send second");
        drop(tx);

        let chunks = prebuffer_stream(session, &rx, 5, Duration::from_millis(100));
        end_test_session();

        assert_eq!(chunks.len(), 2);
        let total: usize = chunks
            .iter()
            .map(|chunk| chunk.as_ref().map_or(0, Bytes::len))
            .sum();
        assert!(total >= 5);
    }

    /// Runs `hook` on the producer's thread each time a chunk's length is
    /// published, until the returned guard is dropped.
    fn on_length_published(hook: impl FnMut() + 'static) -> impl Drop {
        struct Clear;
        impl Drop for Clear {
            fn drop(&mut self) {
                ON_LENGTH_PUBLISHED.with_borrow_mut(|slot| *slot = None);
            }
        }
        ON_LENGTH_PUBLISHED.with_borrow_mut(|slot| *slot = Some(Box::new(hook)));
        Clear
    }

    /// Plays callbacks of `frame` samples until the producer has finished and
    /// the ring is empty, and returns every sample played.
    fn drain(consumer: &mut PcmConsumer, frame: usize) -> Vec<f32> {
        let mut played = Vec::new();
        let mut output = vec![0.0f32; frame];
        loop {
            let fill = consumer.fill_output(&mut output, 1.0, 48_000, 2);
            played.extend_from_slice(&output[..fill.samples as usize]);
            if fill.drained {
                return played;
            }
            if fill.samples == 0 {
                std::thread::yield_now();
            }
        }
    }

    /// The counter-publication race: the callback runs on the producer's
    /// thread at the instant the chunk's length becomes visible, before
    /// `push` returns. Everything it takes must already be counted as
    /// pushed, or the telemetry would see more played than queued.
    #[test]
    fn a_chunk_is_counted_before_the_callback_can_take_it() {
        let _guard = lock_global_state();
        let (mut producer, consumer) = pcm_queue_with_capacity(4096);
        let counters = Arc::clone(&consumer.counters);
        let consumer = Rc::new(RefCell::new(consumer));
        let seen = Rc::new(RefCell::new(Vec::new()));
        let _hook = {
            let consumer = Rc::clone(&consumer);
            let seen = Rc::clone(&seen);
            let counters = Arc::clone(&counters);
            on_length_published(move || {
                let counted = counters.queued();
                let mut output = [0.0f32; 4096];
                let fill = consumer
                    .borrow_mut()
                    .fill_output(&mut output, 1.0, 48_000, 2);
                seen.borrow_mut().push((counted, fill.samples, fill.chunks));
            })
        };

        assert!(producer.push(&[0.5; 1000], || true));

        assert_eq!(
            *seen.borrow(),
            [((1000, 1), 1000, 1)],
            "the callback took a chunk before it was counted"
        );
        assert_eq!(
            counters.queued(),
            (0, 0),
            "phantom buffered audio after a full drain"
        );
    }

    #[test]
    fn partial_reads_release_exactly_what_each_callback_took() {
        let _guard = lock_global_state();
        let (mut producer, mut consumer) = pcm_queue_with_capacity(4096);
        let counters = Arc::clone(&consumer.counters);
        let samples: Vec<f32> = (0..1500).map(|i| i as f32).collect();
        assert!(producer.push(&samples[..1000], || true));
        assert!(producer.push(&samples[1000..], || true));
        assert_eq!(counters.queued(), (1500, 2));

        // 300 samples a callback. The first chunk ends inside the fourth
        // callback and the second at the end of the fifth.
        let mut played = Vec::new();
        let mut output = [0.0f32; 300];
        for after in [(1200, 2), (900, 2), (600, 2), (300, 1), (0, 0)] {
            let fill = consumer.fill_output(&mut output, 1.0, 48_000, 2);
            assert_eq!(fill.samples, 300);
            played.extend_from_slice(&output);
            assert_eq!(counters.queued(), after);
        }
        assert_eq!(played, samples);
    }

    #[test]
    fn a_full_drain_leaves_nothing_buffered_or_queued() {
        let _guard = lock_global_state();
        // Split into three pieces by `push`.
        let total = MAX_PCM_PUSH * 2 + 1000;
        let (mut producer, mut consumer) = pcm_queue_with_capacity(total);
        let counters = Arc::clone(&consumer.counters);
        let samples: Vec<f32> = (0..total).map(|i| i as f32).collect();
        assert!(producer.push(&samples, || true));
        assert_eq!(counters.queued(), (total as u64, 3));
        drop(producer);

        assert_eq!(drain(&mut consumer, 960), samples);
        assert_eq!(counters.queued(), (0, 0));
        let fill = consumer.fill_output(&mut [0.0; 960], 1.0, 48_000, 2);
        assert!(fill.drained);
        assert_eq!(counters.queued(), (0, 0));
    }

    #[test]
    fn a_push_cancelled_on_a_full_length_ring_counts_nothing() {
        let _guard = lock_global_state();
        let (mut producer, mut consumer) = pcm_queue_with_capacity(LENGTH_RECORDS + 64);
        let counters = Arc::clone(&consumer.counters);
        for i in 0..LENGTH_RECORDS {
            assert!(producer.push(&[i as f32], || true));
        }
        let records = LENGTH_RECORDS as u64;
        assert_eq!(counters.queued(), (records, records));

        // The samples fit but the length record does not, so the push waits
        // for a record until the session stops.
        let mut calls = 0;
        let pushed = producer.push(&[-1.0; 8], || {
            calls += 1;
            calls < 4
        });
        assert!(!pushed);
        assert_eq!(
            counters.queued(),
            (records, records),
            "a cancelled push was counted"
        );

        drop(producer);
        let expected: Vec<f32> = (0..LENGTH_RECORDS).map(|i| i as f32).collect();
        assert_eq!(drain(&mut consumer, 512), expected);
        assert_eq!(counters.queued(), (0, 0));
    }

    #[test]
    fn concurrent_push_and_drain_wraps_both_rings_and_reconciles_the_counters() {
        let _guard = lock_global_state();
        // An odd capacity, and three times as many chunks as there are length
        // records, so both rings wrap many times at varying offsets.
        let (mut producer, mut consumer) = pcm_queue_with_capacity(257);
        let counters = Arc::clone(&consumer.counters);
        let sizes: Vec<usize> = (0..3 * LENGTH_RECORDS).map(|i| 1 + (i * 37) % 97).collect();
        let total: usize = sizes.iter().sum();
        let producer_thread = std::thread::spawn(move || {
            let mut next = 0usize;
            for size in sizes {
                let chunk: Vec<f32> = (next..next + size).map(|v| v as f32).collect();
                assert!(producer.push(&chunk, || true));
                next += size;
            }
        });

        let played = drain(&mut consumer, 128);
        producer_thread.join().expect("producer thread");

        let expected: Vec<f32> = (0..total).map(|v| v as f32).collect();
        assert_eq!(played, expected);
        // Everything pushed was played, so the totals must match exactly.
        assert_eq!(counters.queued(), (0, 0));
    }

    #[test]
    fn dropping_the_consumer_unblocks_the_producer_without_counting_its_chunk() {
        let _guard = lock_global_state();
        let (mut producer, consumer) = pcm_queue_with_capacity(64);
        let counters = Arc::clone(&consumer.counters);
        assert!(producer.push(&[1.0; 64], || true));
        assert_eq!(counters.queued(), (64, 1));

        let (waiting_tx, waiting_rx) = mpsc::channel();
        let producer_thread = std::thread::spawn(move || {
            let mut calls = 0;
            producer.push(&[2.0; 32], move || {
                calls += 1;
                // The second look means the first found the ring full.
                if calls == 2 {
                    let _ = waiting_tx.send(());
                }
                true
            })
        });
        waiting_rx.recv().expect("producer waits on the full ring");
        drop(consumer);

        assert!(!producer_thread.join().expect("producer thread"));
        assert_eq!(
            pushed_totals(&counters),
            (64, 1),
            "an abandoned push was counted"
        );
        assert_eq!(
            counters.queued(),
            (0, 0),
            "a dropped consumer still reports audio"
        );
    }

    #[test]
    fn stopping_mid_push_counts_only_the_pieces_already_published() {
        let _guard = lock_global_state();
        // Two pieces fit. The third finds the ring full and the session stops.
        let (mut producer, mut consumer) = pcm_queue_with_capacity(MAX_PCM_PUSH * 2 + 5);
        let counters = Arc::clone(&consumer.counters);
        let samples: Vec<f32> = (0..MAX_PCM_PUSH * 3).map(|i| i as f32).collect();
        let mut calls = 0;
        let pushed = producer.push(&samples, || {
            calls += 1;
            calls <= 8
        });
        assert!(!pushed);
        assert_eq!(counters.queued(), ((MAX_PCM_PUSH * 2) as u64, 2));

        drop(producer);
        assert_eq!(drain(&mut consumer, 960), samples[..MAX_PCM_PUSH * 2]);
        assert_eq!(counters.queued(), (0, 0));
    }

    fn pushed_totals(counters: &QueueCounters) -> (u64, u64) {
        (
            counters.pushed.samples.load(Ordering::SeqCst),
            counters.pushed.chunks.load(Ordering::SeqCst),
        )
    }

    /// The queued buffers `cascadia_audio_debug_counters` reports.
    fn reported_queued_buffers() -> u64 {
        let (mut decoded, mut errors, mut queued) = (0, 0, 0);
        // SAFETY: each pointer is to a live local.
        let written =
            unsafe { cascadia_audio_debug_counters(&mut decoded, &mut errors, &mut queued) };
        assert_eq!(written, 1);
        queued
    }

    /// A reconnect builds a new queue in the same session. Audio left in
    /// the old one, which will never play, must not be reported.
    #[test]
    fn telemetry_reports_only_the_sessions_newest_queue() {
        let _guard = lock_global_state();
        let session = begin_test_session();
        assert_eq!(active_queue_counts(), (0, 0));

        let (mut producer, consumer) = pcm_queue(session, 0);
        assert!(producer.push(&[1.0; 100], || true));
        assert_eq!(active_queue_counts(), (100, 1));
        assert_eq!(reported_queued_buffers(), 1);

        // The reconnect's queue takes over while the old one is still
        // being torn down.
        let (mut next_producer, mut next_consumer) = pcm_queue(session, 0);
        assert_eq!(active_queue_counts(), (0, 0), "the old queue leaked");
        assert!(next_producer.push(&[1.0; 30], || true));
        assert!(next_producer.push(&[1.0; 20], || true));
        assert_eq!(active_queue_counts(), (50, 2));
        assert_eq!(reported_queued_buffers(), 2);
        drop(consumer);
        drop(producer);
        assert_eq!(active_queue_counts(), (50, 2));

        drop(next_producer);
        assert_eq!(drain(&mut next_consumer, 64).len(), 50);
        assert_eq!(active_queue_counts(), (0, 0));
        assert_eq!(reported_queued_buffers(), 0);
        end_test_session();
    }

    #[test]
    fn a_dropped_consumer_reports_nothing_buffered() {
        let _guard = lock_global_state();
        let session = begin_test_session();
        let (mut producer, consumer) = pcm_queue(session, 0);
        assert!(producer.push(&[1.0; 100], || true));
        assert_eq!(active_queue_counts(), (100, 1));
        // The output stream is gone, so what is left will never play.
        drop(consumer);
        assert_eq!(active_queue_counts(), (0, 0));
        assert_eq!(reported_queued_buffers(), 0);
        end_test_session();
    }

    #[test]
    fn a_superseded_session_cannot_reach_the_new_sessions_telemetry() {
        let _guard = lock_global_state();
        let old = begin_test_session();
        let (mut old_producer, _old_consumer) = pcm_queue(old, 0);
        assert!(old_producer.push(&[1.0; 100], || true));
        end_test_session();

        let new = begin_test_session();
        assert_eq!(
            active_queue_counts(),
            (0, 0),
            "the new session inherited queued audio"
        );
        // An old producer already past its `active` check keeps counting,
        // but only into its own queue.
        assert!(old_producer.push(&[1.0; 100], || true));
        assert_eq!(active_queue_counts(), (0, 0));
        // An old session that builds a queue late cannot attach it.
        let (mut late_producer, _late_consumer) = pcm_queue(old, 0);
        assert!(late_producer.push(&[1.0; 10], || true));
        assert_eq!(active_queue_counts(), (0, 0));

        let (mut producer, _consumer) = pcm_queue(new, 0);
        assert!(producer.push(&[1.0; 7], || true));
        assert_eq!(active_queue_counts(), (7, 1));
        end_test_session();
    }

    #[test]
    fn stop_requested_depends_on_stopping_state() {
        let _guard = lock_global_state();
        let was_playing = PLAYING.swap(false, Ordering::SeqCst);
        let state_before = state();

        set_state(PlaybackState::Stopping);
        assert!(stop_requested());

        set_state(PlaybackState::Error);
        assert!(!stop_requested());

        PLAYING.store(was_playing, Ordering::SeqCst);
        set_state(state_before);
    }

    #[test]
    fn stop_does_not_overwrite_non_playing_state() {
        let _guard = lock_global_state();
        let was_playing = PLAYING.swap(false, Ordering::SeqCst);
        let state_before = state();

        set_state(PlaybackState::Error);
        assert_eq!(cascadia_audio_stop(), 1);
        assert!(matches!(state(), PlaybackState::Error));

        PLAYING.store(was_playing, Ordering::SeqCst);
        set_state(state_before);
    }

    #[test]
    fn superseded_session_cannot_touch_the_new_session() {
        let _guard = lock_global_state();
        let old = begin_test_session();
        assert_eq!(cascadia_audio_stop(), 1);
        let new = Session::begin().expect("restart after stop");

        assert!(!old.is_active());
        assert!(old.stop_requested());
        assert!(new.is_active());

        old.set_state(PlaybackState::Reconnecting);
        old.finish(Err(anyhow!("old session failed")));
        assert_eq!(state(), PlaybackState::Starting);
        assert_eq!(cascadia_audio_is_playing(), 1);
        assert!(LAST_ERROR.lock().expect("error lock").is_empty());

        new.finish(Ok(()));
        assert_eq!(state(), PlaybackState::Stopped);
        assert_eq!(cascadia_audio_is_playing(), 0);
        end_test_session();
    }

    /// Serves `body` once over HTTP with a `Content-Length` of
    /// `content_length`, then closes the connection. A length larger than the
    /// body is a connection dropped mid-stream.
    fn serve_once(body: &'static [u8], content_length: usize) -> String {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind test server");
        let address = listener.local_addr().expect("server address");
        std::thread::spawn(move || {
            let (mut socket, _): (TcpStream, _) = listener.accept().expect("accept");
            let mut request = [0u8; 4096];
            let _ = socket.read(&mut request);
            let header = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: audio/mpeg\r\nContent-Length: {content_length}\r\nConnection: close\r\n\r\n"
            );
            let _ = socket.write_all(header.as_bytes());
            let _ = socket.write_all(body);
            let _ = socket.flush();
        });
        format!("http://{address}/stream.mp3")
    }

    /// Runs the MP3/OGG pipeline up to the output device against `url`.
    /// Returns the decode result and the number of decoded buffers.
    fn decode_http_stream(session: Session, url: &str) -> (Result<()>, usize) {
        let stream = RUNTIME
            .block_on(open_http_stream(session, url))
            .expect("open stream");
        let (rx, producer) = spawn_producer(session, stream.first_chunk, stream.body);
        // The fixture is one second. The ring is sized so the decoder can
        // finish without a callback draining it.
        let (pcm_tx, mut pcm_rx) = pcm_queue(session, 48_000 * 2 * 8);
        let stall = StallWatch::arm(STALL_CEILING);
        let result = open_symphonia_decoder(
            session,
            rx,
            stream.content_type.as_deref(),
            stream.icy_interval,
            &stall,
        )
        .and_then(|mut track| {
            decode_loop(
                session,
                &mut *track.format,
                &mut *track.decoder,
                pcm_tx,
                track.track_id,
                &OutputTarget {
                    channels: 2,
                    sample_rate: 48_000,
                    fault: &OutputFault::default(),
                },
                &stall,
            )
        });
        let _ = RUNTIME.block_on(producer);
        (result, pcm_rx.committed_chunks())
    }

    #[test]
    fn decode_succeeds_when_the_stream_ends_normally() {
        let _guard = lock_global_state();
        let session = begin_test_session();
        let url = serve_once(SINE_MP3, SINE_MP3.len());
        let (result, buffers) = decode_http_stream(session, &url);
        end_test_session();

        result.expect("complete stream decodes");
        assert!(buffers > 20, "decoded only {buffers} buffers");
    }

    #[test]
    fn decode_fails_when_the_connection_drops_mid_stream() {
        let _guard = lock_global_state();
        let session = begin_test_session();
        // Promise twice the bytes that are sent, so the body ends early.
        let url = serve_once(SINE_MP3, SINE_MP3.len() * 2);
        let (result, buffers) = decode_http_stream(session, &url);
        end_test_session();

        let error = result.expect_err("a dropped connection is not the end of the stream");
        assert!(
            error.to_string().contains("stream read failed"),
            "unexpected error: {error}"
        );
        assert!(buffers > 20, "decoded only {buffers} buffers");
    }

    /// `stat` state character from `/proc`, or `None` when the pid has been
    /// reaped. A zombie is `Some('Z')` and still occupies a process slot.
    #[cfg(target_os = "linux")]
    fn process_state(pid: u32) -> Option<char> {
        let stat = std::fs::read_to_string(format!("/proc/{pid}/stat")).ok()?;
        let rest = stat.rsplit_once(')')?.1.trim_start();
        rest.chars().next()
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn ffmpeg_guard_drop_kills_and_reaps_the_child() {
        let mut child = Command::new("sleep")
            .arg("30")
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawn sleep");
        let pid = child.id();
        let mut stdout = child.stdout.take().expect("stdout");
        // Blocked until the pipe closes, so Drop has to kill the child before
        // it can join this thread.
        let reader = std::thread::spawn(move || -> Result<()> {
            let mut buffer = [0u8; 32];
            let _ = stdout.read(&mut buffer);
            Ok(())
        });

        let state_before = process_state(pid);
        assert!(
            matches!(state_before, Some(state) if state != 'Z'),
            "sleep should still be running before drop, state={state_before:?}"
        );

        let started = Instant::now();
        drop(FfmpegGuard {
            child,
            threads: vec![reader],
            cancel_feed: None,
            loopback: None,
            feed_error: None,
            exit_status: None,
        });
        let elapsed = started.elapsed();
        assert!(
            elapsed < Duration::from_secs(5),
            "dropping the guard took {elapsed:?}; the child was not killed"
        );
        assert_eq!(
            process_state(pid),
            None,
            "child {pid} should be gone and reaped"
        );
    }

    #[test]
    fn audio_session_panic_sets_error_and_clears_playing() {
        struct ResetPlayback;
        impl Drop for ResetPlayback {
            fn drop(&mut self) {
                INJECT_SESSION_PANIC.store(false, Ordering::SeqCst);
                end_test_session();
            }
        }

        let _guard = lock_global_state();
        let _reset = ResetPlayback;
        end_test_session();
        INJECT_SESSION_PANIC.store(true, Ordering::SeqCst);

        let url = std::ffi::CString::new("http://127.0.0.1/injected-panic").expect("url");
        // SAFETY: `url` is a CString that outlives this call.
        let started = unsafe { cascadia_audio_start(url.as_ptr()) };
        assert_eq!(started, 1);

        let deadline = Instant::now() + Duration::from_secs(2);
        while Instant::now() < deadline {
            if !PLAYING.load(Ordering::SeqCst) && state() == PlaybackState::Error {
                break;
            }
            std::thread::sleep(Duration::from_millis(10));
        }

        assert_eq!(state(), PlaybackState::Error);
        assert!(!PLAYING.load(Ordering::SeqCst));
        let message = LAST_ERROR.lock().expect("error lock").clone();
        assert!(
            message.contains("injected session panic"),
            "panic message was not recorded: {message}"
        );
    }

    /// Runs `run_with_reconnects` against an attempt that reaches
    /// `Playing` and then fails `failures` times before ending normally.
    /// Returns the result and how many attempts ran.
    fn reconnect_after_playing(failures: usize, stable_after: Duration) -> (Result<()>, usize) {
        let session = begin_test_session();
        let calls = Cell::new(0usize);
        let result = RUNTIME.block_on(run_with_reconnects(session, stable_after, || {
            calls.set(calls.get() + 1);
            let call = calls.get();
            async move {
                session.set_state(PlaybackState::Playing);
                if call <= failures {
                    Err(anyhow!("stream read failed: connection reset"))
                } else {
                    Ok(())
                }
            }
        }));
        end_test_session();
        (result, calls.get())
    }

    #[test]
    fn a_stream_that_played_gets_a_fresh_reconnect_budget() {
        let _guard = lock_global_state();
        // More drops than MAX_RECONNECT_ATTEMPTS over the session, each
        // after the stream had been playing: every one reconnects.
        let failures = MAX_RECONNECT_ATTEMPTS + 2;
        let (result, calls) = reconnect_after_playing(failures, Duration::ZERO);
        result.expect("each drop after stable playback reconnects");
        assert_eq!(calls, failures + 1);
    }

    #[test]
    fn reconnects_that_never_play_stably_still_give_up() {
        let _guard = lock_global_state();
        let (result, calls) = reconnect_after_playing(usize::MAX, Duration::from_secs(3600));
        let error = result.expect_err("consecutive failures are capped");
        assert!(
            error.to_string().contains("reconnect attempts"),
            "unexpected error: {error}"
        );
        assert_eq!(calls, MAX_RECONNECT_ATTEMPTS + 1);
    }

    #[test]
    fn time_spent_before_playing_does_not_count_as_stable_playback() {
        let _guard = lock_global_state();
        // Each attempt spends the whole window connecting and buffering,
        // reaches Playing, and drops at once: it never played stably, so
        // the consecutive-failure cap must still end the session.
        let stable_after = Duration::from_millis(100);
        let session = begin_test_session();
        let calls = Cell::new(0usize);
        let result = RUNTIME.block_on(run_with_reconnects(session, stable_after, || {
            calls.set(calls.get() + 1);
            let call = calls.get();
            async move {
                if call > MAX_RECONNECT_ATTEMPTS + 3 {
                    return Ok(());
                }
                session.set_state(PlaybackState::Buffering);
                tokio::time::sleep(stable_after * 2).await;
                session.set_state(PlaybackState::Playing);
                Err(anyhow!("stream read failed: connection reset"))
            }
        }));
        end_test_session();
        let error = result.expect_err("an attempt that never played stably is not a recovery");
        assert!(error.to_string().contains("reconnect attempts"), "{error}");
        assert_eq!(calls.get(), MAX_RECONNECT_ATTEMPTS + 1);
    }

    #[test]
    fn http_errors_omit_query_and_userinfo() {
        let _guard = lock_global_state();
        let session = begin_test_session();
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
        let address = listener.local_addr().expect("address");
        drop(listener);
        let url = format!("http://user:s3cret@{address}/live.mp3?token=supersecret");
        let err = match RUNTIME.block_on(open_http_stream(session, &url)) {
            Err(err) => err,
            Ok(_) => panic!("expected the refused connection to fail"),
        };
        end_test_session();

        let text = err.to_string();
        assert!(text.contains("request failed for stream URL"), "{text}");
        assert!(text.contains(&format!("http://{address}")), "{text}");
        assert!(!text.contains("live.mp3"), "{text}");
        assert!(!text.contains("s3cret"), "{text}");
        assert!(!text.contains("supersecret"), "{text}");
        assert!(!text.contains('?'), "{text}");
        let chained = format!("{err:#}");
        assert!(!chained.contains("s3cret"), "{chained}");
        assert!(!chained.contains("supersecret"), "{chained}");
    }

    #[test]
    fn redaction_keeps_a_parenthesis_in_the_query_from_leaking_the_token() {
        // reqwest quotes the URL as `(url)`, and `)` is legal in a query.
        let text = "error sending request for url (https://h/a?sig=ab)SECRET)";
        assert_eq!(
            redact_urls_in_text(text),
            "error sending request for url (https://h)"
        );
        let text = "error sending request for url (https://h/a?t=(x)SECRET): connection refused";
        assert_eq!(
            redact_urls_in_text(text),
            "error sending request for url (https://h): connection refused"
        );
        // A URL in prose still ends at its closing parenthesis.
        assert_eq!(
            redact_urls_in_text("see (https://h/a?t=1), then retry"),
            "see (https://h), then retry"
        );
    }

    #[test]
    fn http_errors_omit_a_token_with_parentheses_in_the_query() {
        let _guard = lock_global_state();
        let session = begin_test_session();
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
        let address = listener.local_addr().expect("address");
        drop(listener);
        // `))` defeats any boundary rule: only the request URL itself,
        // matched whole, finds where the token ends.
        let url = format!("http://{address}/live.mp3?sig=ab))SECRET)TAIL");
        let err = match RUNTIME.block_on(open_http_stream(session, &url)) {
            Err(err) => err,
            Ok(_) => panic!("expected the refused connection to fail"),
        };
        end_test_session();

        let text = format!("{err:#}");
        assert!(text.contains(&format!("http://{address}")), "{text}");
        assert!(!text.contains("live.mp3"), "{text}");
        assert!(!text.contains("SECRET"), "{text}");
        assert!(!text.contains("TAIL"), "{text}");
    }

    #[test]
    fn last_error_truncates_on_a_character_boundary() {
        let _guard = lock_global_state();
        set_error("stream failed: caf\u{e9}");
        let mut buffer = [0xAAu8; 20];
        // Room for 19 bytes: all of "stream failed: caf" and the first byte
        // of the two-byte "é".
        // SAFETY: `buffer` is valid for writes of its length.
        let copied = unsafe { cascadia_audio_last_error(buffer.as_mut_ptr(), buffer.len()) };
        end_test_session();

        let copied = usize::try_from(copied).expect("length");
        assert_eq!(&buffer[..copied], b"stream failed: caf");
        assert_eq!(buffer[copied], 0);
    }

    /// Redirects the first request to `location` and answers the second
    /// with 404.
    fn serve_redirect_then_404(location: &str) -> String {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind test server");
        let address = listener.local_addr().expect("server address");
        let location = location.replace("{address}", &address.to_string());
        std::thread::spawn(move || {
            let responses = [
                format!("HTTP/1.1 302 Found\r\nLocation: {location}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"),
                "HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n".to_owned(),
            ];
            for response in responses {
                let Ok((mut socket, _)) = listener.accept() else {
                    return;
                };
                let mut request = [0u8; 4096];
                let _ = socket.read(&mut request);
                let _ = socket.write_all(response.as_bytes());
                let _ = socket.flush();
            }
        });
        format!("http://{address}/live.mp3")
    }

    #[test]
    fn http_errors_omit_a_token_in_the_redirected_url() {
        let _guard = lock_global_state();
        let session = begin_test_session();
        // reqwest quotes the URL it ended on, not the one requested. A `)`
        // followed by `,` ends a URL for the general pass, so only matching
        // that URL whole keeps the rest of the token out.
        let url = serve_redirect_then_404("http://{address}/edge.mp3?sig=ab),SECRET");
        let err = match RUNTIME.block_on(open_http_stream(session, &url)) {
            Err(err) => err,
            Ok(_) => panic!("expected the redirected request to fail"),
        };
        end_test_session();

        let text = format!("{err:#}");
        assert!(text.contains("404"), "{text}");
        assert!(!text.contains("edge.mp3"), "{text}");
        assert!(!text.contains("SECRET"), "{text}");
        assert!(!text.contains("sig="), "{text}");
    }

    /// Accepts one connection, reads the request, and never responds.
    fn serve_accept_and_stall() -> (String, Receiver<()>) {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind test server");
        let address = listener.local_addr().expect("server address");
        let (ready_tx, ready_rx) = mpsc::channel();
        std::thread::spawn(move || {
            let (mut socket, _) = listener.accept().expect("accept");
            let _ = socket.set_read_timeout(Some(Duration::from_secs(30)));
            let mut request = [0u8; 4096];
            let mut signaled = false;
            loop {
                match socket.read(&mut request) {
                    Ok(0) | Err(_) => break,
                    Ok(_) => {
                        if !signaled {
                            signaled = true;
                            let _ = ready_tx.send(());
                        }
                    }
                }
            }
        });
        (
            format!("http://user:s3cret@{address}/live.mp3?token=supersecret"),
            ready_rx,
        )
    }

    #[test]
    fn stop_unblocks_a_server_that_accepts_and_never_replies() {
        let _guard = lock_global_state();
        struct ResetPlayback;
        impl Drop for ResetPlayback {
            fn drop(&mut self) {
                end_test_session();
            }
        }
        let _reset = ResetPlayback;
        end_test_session();

        let (url, accepted) = serve_accept_and_stall();
        let url = std::ffi::CString::new(url).expect("url");
        // SAFETY: `url` is a CString that outlives this call.
        let started = unsafe { cascadia_audio_start(url.as_ptr()) };
        assert_eq!(started, 1);
        accepted
            .recv_timeout(Duration::from_secs(2))
            .expect("server accepted the request");

        let started = Instant::now();
        assert_eq!(cascadia_audio_stop(), 1);
        while started.elapsed() < Duration::from_secs(3) {
            if state() == PlaybackState::Stopped && cascadia_audio_is_playing() == 0 {
                break;
            }
            std::thread::sleep(Duration::from_millis(10));
        }

        assert!(
            started.elapsed() < Duration::from_secs(3),
            "stop took {:?} with state {:?}",
            started.elapsed(),
            state()
        );
        assert_eq!(state(), PlaybackState::Stopped);
        assert_eq!(cascadia_audio_is_playing(), 0);
        let message = LAST_ERROR.lock().expect("error lock").clone();
        assert!(message.is_empty(), "{message}");
        assert!(!message.contains("supersecret"));
        assert!(!message.contains("s3cret"));
    }

    /// A small deterministic generator, so the property tests need no crate.
    struct XorShift(u64);

    impl XorShift {
        fn next(&mut self) -> u64 {
            self.0 ^= self.0 << 13;
            self.0 ^= self.0 >> 7;
            self.0 ^= self.0 << 17;
            self.0
        }

        fn below(&mut self, bound: u64) -> u64 {
            self.next() % bound
        }

        /// Finite floats of every magnitude, including the extremes.
        fn sample(&mut self) -> f32 {
            match self.below(8) {
                0 => f32::MAX,
                1 => -f32::MAX,
                2 => f32::MIN_POSITIVE,
                3 => 0.0,
                _ => loop {
                    let value = f32::from_bits(self.next() as u32);
                    if value.is_finite() {
                        break value;
                    }
                },
            }
        }
    }

    /// `ceil((frames - 1) * to / from)`: what `n` frames resample to.
    fn resampled_frames(frames: u64, from: u32, to: u32) -> u64 {
        if frames == 0 {
            return 0;
        }
        ((frames - 1) * u64::from(to)).div_ceil(u64::from(from))
    }

    const RATES: [u32; 8] = [
        8_000, 11_025, 22_050, 32_000, 44_100, 48_000, 96_000, 192_000,
    ];

    #[test]
    fn remixing_two_large_samples_to_mono_stays_finite() {
        assert_eq!(remix_channels(&[f32::MAX, f32::MAX], 2, 1), [f32::MAX]);
        assert_eq!(remix_channels(&[-f32::MAX, -f32::MAX], 2, 1), [-f32::MAX]);
    }

    #[test]
    fn remixing_finite_input_gives_finite_output_of_the_right_length() {
        let mut rng = XorShift(0x9e37_79b9_7f4a_7c15);
        for _ in 0..2_000 {
            let input_channels = 1 + rng.below(8) as usize;
            let output_channels = 1 + rng.below(8) as usize;
            let frames = rng.below(64) as usize;
            let input: Vec<f32> = (0..frames * input_channels).map(|_| rng.sample()).collect();
            let output = remix_channels(&input, input_channels, output_channels);
            assert_eq!(output.len(), frames * output_channels);
            assert!(
                output.iter().all(|s| s.is_finite()),
                "{input:?} -> {output:?}"
            );
        }
    }

    #[test]
    fn resampling_does_not_depend_on_packet_boundaries() {
        let mut rng = XorShift(0x2545_f491_4f6c_dd1d);
        for _ in 0..300 {
            let from = RATES[rng.below(8) as usize];
            let to = RATES[rng.below(8) as usize];
            let channels = 1 + rng.below(3) as usize;
            let frames = rng.below(3_000) as usize;
            let input: Vec<f32> = (0..frames * channels).map(|_| rng.sample()).collect();

            let whole = Resampler::default()
                .process(&input, channels, from, to)
                .expect("rates in range");
            let mut split = Vec::new();
            let mut resampler = Resampler::default();
            let mut rest = &input[..];
            while !rest.is_empty() {
                let take = (rng.below(700) as usize * channels).min(rest.len());
                let (piece, after) = rest.split_at(take);
                split.extend(resampler.process(piece, channels, from, to).expect("rates"));
                rest = after;
            }

            let bits = |samples: &[f32]| samples.iter().map(|s| s.to_bits()).collect::<Vec<_>>();
            assert_eq!(
                bits(&whole),
                bits(&split),
                "{from} -> {to}, {frames} frames"
            );
            if from != to {
                assert_eq!(
                    whole.len() as u64,
                    resampled_frames(frames as u64, from, to) * channels as u64,
                    "{from} -> {to}, {frames} frames"
                );
            }
        }
    }

    #[test]
    fn resampled_samples_stay_between_their_neighbours_and_finite() {
        let mut rng = XorShift(0xdead_beef_cafe_f00d);
        for _ in 0..300 {
            let from = RATES[rng.below(8) as usize];
            let to = RATES[rng.below(8) as usize];
            let frames = 2 + rng.below(500) as usize;
            let input: Vec<f32> = (0..frames).map(|_| rng.sample()).collect();
            let output = Resampler::default()
                .process(&input, 1, from, to)
                .expect("rates in range");
            for (k, &sample) in output.iter().enumerate() {
                let position = k as u64 * u64::from(from);
                let index = (position / u64::from(to)) as usize;
                // At equal rates the input passes through unchanged.
                let (a, b) = (input[index], *input.get(index + 1).unwrap_or(&input[index]));
                assert!(sample.is_finite(), "{a} and {b} gave {sample}");
                assert!(
                    sample >= a.min(b) && sample <= a.max(b),
                    "{a} and {b} gave {sample}"
                );
            }
        }
    }

    #[test]
    fn resampling_keeps_a_constant_signal_and_a_tone_round_trips() {
        let constant = vec![0.25f32; 4_410 * 2];
        let output = Resampler::default()
            .process(&constant, 2, 44_100, 48_000)
            .expect("rates in range");
        assert!(output.iter().all(|&s| s == 0.25));

        // 440 Hz is far below both Nyquist limits, so 44.1 -> 48 -> 44.1 kHz
        // comes back close to the original.
        let tone: Vec<f32> = (0..44_100)
            .map(|n| (2.0 * std::f64::consts::PI * 440.0 * f64::from(n) / 44_100.0).sin() as f32)
            .collect();
        let up = Resampler::default()
            .process(&tone, 1, 44_100, 48_000)
            .expect("rates in range");
        let back = Resampler::default()
            .process(&up, 1, 48_000, 44_100)
            .expect("rates in range");
        assert_eq!(back.len(), 44_099);
        let worst = tone
            .iter()
            .zip(&back)
            .map(|(a, b)| (a - b).abs())
            .fold(0.0f32, f32::max);
        assert!(worst < 2e-3, "round trip error {worst}");
    }

    #[test]
    fn resampling_does_not_drift_over_ten_minutes_of_packets() {
        // Ten minutes of 44.1 kHz in MP3-sized packets. Every packet ends on
        // a fractional output position, so an accumulating rounding error
        // would show up as a frame count off by more than nothing.
        let packet = vec![0.0f32; 1_152];
        let packets = 44_100 * 600 / 1_152;
        let mut resampler = Resampler::default();
        let mut produced = 0u64;
        for _ in 0..packets {
            produced += resampler
                .process(&packet, 1, 44_100, 48_000)
                .expect("rates in range")
                .len() as u64;
        }
        let frames = packets as u64 * 1_152;
        assert_eq!(produced, resampled_frames(frames, 44_100, 48_000));
        let seconds_out = produced as f64 / 48_000.0;
        let seconds_in = frames as f64 / 44_100.0;
        assert!((seconds_out - seconds_in).abs() < 1.0 / 44_100.0);
    }

    #[test]
    fn resampling_rejects_rates_outside_real_audio() {
        let input = [0.0f32; 4];
        assert!(Resampler::default().process(&input, 1, 1, 48_000).is_err());
        assert!(Resampler::default()
            .process(&input, 1, u32::MAX, 48_000)
            .is_err());
        assert!(Resampler::default().process(&input, 1, 44_100, 0).is_err());
        assert!(Resampler::default()
            .process(&input, 1, MIN_STREAM_RATE, MAX_STREAM_RATE)
            .is_ok());
    }

    #[test]
    fn a_second_of_stream_audio_fills_a_second_at_the_device_rate() {
        // The fixture is one second of 22.05 kHz mono, which Symphonia
        // decodes to 23 616 frames (1.07 s: the encoder delay and padding
        // are not trimmed). Unconverted, a 48 kHz device played that in
        // 0.49 s; converted it is 51 408 frames.
        let _guard = lock_global_state();
        let session = begin_test_session();
        let (tx, rx) = mpsc::sync_channel(2);
        tx.send(Ok(Bytes::from_static(SINE_MP3)))
            .expect("queue fixture");
        drop(tx);
        let stall = StallWatch::arm(STALL_CEILING);
        let mut track = open_symphonia_decoder(session, rx, Some("audio/mpeg"), None, &stall)
            .expect("probe fixture");
        let (pcm_tx, mut pcm_rx) = pcm_queue_with_capacity(1 << 20);
        let result = decode_loop(
            session,
            &mut *track.format,
            &mut *track.decoder,
            pcm_tx,
            track.track_id,
            &OutputTarget {
                channels: 2,
                sample_rate: 48_000,
                fault: &OutputFault::default(),
            },
            &stall,
        );
        end_test_session();
        result.expect("fixture decodes");

        let mut output = vec![0.0f32; 1 << 20];
        let frames = pcm_rx.copy_into(&mut output, 1.0).samples / 2;
        assert!(
            (51_000..=51_500).contains(&frames),
            "one second of audio became {frames} frames at 48 kHz"
        );
    }

    #[test]
    fn output_errors_that_stop_the_stream_are_faults() {
        for kind in [
            cpal::ErrorKind::DeviceNotAvailable,
            cpal::ErrorKind::StreamInvalidated,
            cpal::ErrorKind::HostUnavailable,
        ] {
            let fault = OutputFault::default();
            fault.report(&cpal::Error::new(kind));
            assert!(fault.is_set(), "{kind:?}");
            assert!(fault.check().is_err());
        }
        for kind in [
            cpal::ErrorKind::Xrun,
            cpal::ErrorKind::RealtimeDenied,
            cpal::ErrorKind::DeviceChanged,
            cpal::ErrorKind::BackendError,
        ] {
            let fault = OutputFault::default();
            fault.report(&cpal::Error::new(kind));
            assert!(!fault.is_set(), "{kind:?}");
            assert!(fault.check().is_ok());
        }
    }

    #[test]
    fn an_unplugged_device_ends_the_decode_loop() {
        // A dead output stream stops calling back, so the ring fills and the
        // decoder waits. Before the fault, it waited forever in `Playing`.
        let _guard = lock_global_state();
        let session = begin_test_session();
        let (tx, rx) = mpsc::sync_channel(2);
        tx.send(Ok(Bytes::from_static(SINE_MP3)))
            .expect("queue fixture");
        drop(tx);
        let stall = StallWatch::arm(STALL_CEILING);
        let mut track = open_symphonia_decoder(session, rx, Some("audio/mpeg"), None, &stall)
            .expect("probe fixture");
        let (pcm_tx, pcm_rx) = pcm_queue_with_capacity(4_096);
        let fault = OutputFault::default();
        let stream_fault = fault.clone();
        let (done_tx, done_rx) = mpsc::channel();
        let decoder = std::thread::spawn(move || {
            let result = decode_loop(
                session,
                &mut *track.format,
                &mut *track.decoder,
                pcm_tx,
                track.track_id,
                &OutputTarget {
                    channels: 2,
                    sample_rate: 48_000,
                    fault: &fault,
                },
                &stall,
            );
            let _ = done_tx.send(result.map_err(|error| error.to_string()));
        });

        std::thread::sleep(Duration::from_millis(100));
        assert!(
            done_rx.try_recv().is_err(),
            "decoder should be waiting on the full ring"
        );
        stream_fault.report(&cpal::Error::new(cpal::ErrorKind::DeviceNotAvailable));
        let result = done_rx.recv_timeout(Duration::from_secs(5));
        end_test_session();
        drop(pcm_rx);
        let error = result
            .expect("decoder gave up after the fault")
            .expect_err("a lost device is a failure, so the session reconnects");
        assert!(error.contains("audio output stopped"), "{error}");
        decoder.join().expect("decoder thread");
    }

    #[test]
    fn a_rejected_start_leaves_a_playing_session_alone() {
        let _guard = lock_global_state();
        let session = begin_test_session();
        session.set_state(PlaybackState::Playing);

        // SAFETY: a null URL is allowed and rejected.
        assert_eq!(unsafe { cascadia_audio_start(std::ptr::null()) }, 0);
        // SAFETY: a NUL-terminated string that outlives the call.
        assert_eq!(unsafe { cascadia_audio_start(c"\xff".as_ptr()) }, 0);
        let after = state();
        let error = LAST_ERROR.lock().expect("error lock").clone();
        end_test_session();

        assert_eq!(after, PlaybackState::Playing);
        assert!(error.is_empty(), "{error}");

        // With nothing playing, the rejection is still reported.
        // SAFETY: a null URL is allowed and rejected.
        assert_eq!(unsafe { cascadia_audio_start(std::ptr::null()) }, 0);
        assert_eq!(state(), PlaybackState::Error);
        assert_eq!(
            *LAST_ERROR.lock().expect("error lock"),
            "stream URL is null"
        );
        end_test_session();
    }

    #[test]
    fn a_stopped_session_cannot_report_progress() {
        let _guard = lock_global_state();
        let session = begin_test_session();
        assert_eq!(cascadia_audio_stop(), 1);
        for progress in [
            PlaybackState::Starting,
            PlaybackState::Buffering,
            PlaybackState::Playing,
            PlaybackState::Reconnecting,
        ] {
            session.set_state(progress);
            assert_eq!(state(), PlaybackState::Stopping, "{progress:?}");
        }
        session.finish(Ok(()));
        assert_eq!(state(), PlaybackState::Stopped);
        end_test_session();
    }

    #[test]
    fn a_stopped_session_preserves_a_rejected_start_error_while_winding_down() {
        let _guard = lock_global_state();
        let session = begin_test_session();
        let result = RUNTIME.block_on(run_with_reconnects(session, STABLE_PLAYBACK, || async {
            assert_eq!(cascadia_audio_stop(), 1);
            // A rejected start arrives while the stopped session is still
            // unwinding, moving the state from Stopping to Error.
            // SAFETY: null is allowed and rejected.
            assert_eq!(unsafe { cascadia_audio_start(std::ptr::null()) }, 0);
            Err(anyhow!("playback stopped"))
        }));
        session.finish(result);
        let final_state = state();
        let error = LAST_ERROR.lock().expect("error lock").clone();
        end_test_session();

        assert_eq!(final_state, PlaybackState::Error);
        assert_eq!(error, "stream URL is null");
    }

    const SINE_AAC: &[u8] = include_bytes!("../tests/fixtures/sine-1s.aac");
    const SINE_M4A_MOOV_AT_END: &[u8] = include_bytes!("../tests/fixtures/sine-1s-moov-at-end.m4a");
    const SINE_M4A_FASTSTART: &[u8] = include_bytes!("../tests/fixtures/sine-1s-faststart.m4a");
    /// Marks the query and userinfo of the test stream URLs, which must
    /// never reach ffmpeg's arguments or an error.
    const QUERY_MARK: &str = "QUERYMARK";
    const USERINFO_MARK: &str = "USERINFOMARK";

    /// A request a [`serve_ranges`] server received: its request line, and
    /// its `Range` and `Authorization` values.
    #[derive(Clone, Debug)]
    struct SeenRequest {
        line: String,
        range: Option<String>,
        authorization: Option<String>,
    }

    type SeenRequests = Arc<Mutex<Vec<SeenRequest>>>;

    fn read_head(socket: &mut TcpStream) -> String {
        let _ = socket.set_read_timeout(Some(Duration::from_secs(10)));
        let mut head = Vec::new();
        let mut byte = [0u8; 1];
        while !head.ends_with(b"\r\n\r\n") {
            match socket.read(&mut byte) {
                Ok(1) => head.push(byte[0]),
                _ => break,
            }
        }
        String::from_utf8_lossy(&head).into_owned()
    }

    fn header_value(head: &str, name: &str) -> Option<String> {
        head.lines().find_map(|line| {
            let (key, value) = line.split_once(':')?;
            key.trim()
                .eq_ignore_ascii_case(name)
                .then(|| value.trim().to_owned())
        })
    }

    /// A stream server on 127.0.0.1 that answers every request with `body`,
    /// or the single byte range asked for, until the test process ends.
    /// `status` replaces the response with an empty one when set.
    fn serve_ranges(
        body: Vec<u8>,
        content_type: &'static str,
        status: Option<&'static str>,
    ) -> (std::net::SocketAddr, SeenRequests) {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind test server");
        let address = listener.local_addr().expect("server address");
        let seen = SeenRequests::default();
        let seen_by_server = Arc::clone(&seen);
        let body = Arc::new(body);
        std::thread::spawn(move || {
            for socket in listener.incoming() {
                let Ok(mut socket) = socket else { return };
                let body = Arc::clone(&body);
                let seen = Arc::clone(&seen_by_server);
                std::thread::spawn(move || {
                    let head = read_head(&mut socket);
                    let range = header_value(&head, "range");
                    seen.lock().expect("seen lock").push(SeenRequest {
                        line: head.lines().next().unwrap_or_default().to_owned(),
                        range: range.clone(),
                        authorization: header_value(&head, "authorization"),
                    });
                    if let Some(status) = status {
                        let _ = socket.write_all(
                            format!("HTTP/1.1 {status}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
                                .as_bytes(),
                        );
                        return;
                    }
                    let start = range
                        .as_deref()
                        .and_then(|r| r.strip_prefix("bytes="))
                        .and_then(|r| r.strip_suffix('-'))
                        .and_then(|r| r.parse::<usize>().ok());
                    let response = match start {
                        Some(start) if start >= body.len() => format!(
                            "HTTP/1.1 416 Range Not Satisfiable\r\nContent-Range: bytes */{}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                            body.len()
                        ),
                        Some(start) => format!(
                            "HTTP/1.1 206 Partial Content\r\nContent-Type: {content_type}\r\nAccept-Ranges: bytes\r\nContent-Range: bytes {start}-{}/{}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                            body.len() - 1,
                            body.len(),
                            body.len() - start
                        ),
                        None => format!(
                            "HTTP/1.1 200 OK\r\nContent-Type: {content_type}\r\nAccept-Ranges: bytes\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                            body.len()
                        ),
                    };
                    let _ = socket.write_all(response.as_bytes());
                    if response.contains("Content-Type") {
                        let _ = socket.write_all(&body[start.unwrap_or(0)..]);
                    }
                    let _ = socket.flush();
                });
            }
        });
        (address, seen)
    }

    /// A stream URL with a password and a token, at `path` on `address`.
    fn marked_url(address: std::net::SocketAddr, path: &str) -> String {
        format!("http://listener:{USERINFO_MARK}@{address}{path}?token={QUERY_MARK}&sig=abc")
    }

    /// Sends one GET to `url` with `extra` header lines. Returns the status
    /// code, the head and the body.
    fn loopback_get(url: &str, method: &str, extra: &str) -> (u16, String, Vec<u8>) {
        let rest = url.strip_prefix("http://").expect("loopback URL");
        let (address, path) = rest.split_at(rest.find('/').expect("path"));
        let mut socket = TcpStream::connect(address).expect("connect to loopback");
        socket
            .set_read_timeout(Some(Duration::from_secs(20)))
            .expect("timeout");
        write!(
            socket,
            "{method} {path} HTTP/1.1\r\nHost: {address}\r\n{extra}Connection: close\r\n\r\n"
        )
        .expect("send request");
        let mut response = Vec::new();
        let _ = socket.read_to_end(&mut response);
        let split = response
            .windows(4)
            .position(|w| w == b"\r\n\r\n")
            .expect("response head")
            + 4;
        let head = String::from_utf8_lossy(&response[..split]).into_owned();
        let status = head
            .split(' ')
            .nth(1)
            .and_then(|code| code.parse().ok())
            .expect("status code");
        (status, head, response[split..].to_vec())
    }

    fn assert_unmarked(text: &str, upstream: std::net::SocketAddr) {
        // Messages name what leaked by index, not by value.
        let needles = [
            QUERY_MARK,
            "token=",
            "sig=",
            "?",
            USERINFO_MARK,
            "listener",
            "@",
        ];
        for (index, needle) in needles.into_iter().enumerate() {
            assert!(!text.contains(needle), "needle {index} leaked in {text:?}");
        }
        assert!(
            !text.contains(&upstream.to_string()),
            "the stream server leaked in {text:?}"
        );
        for option in [
            "-headers",
            "-user_agent",
            "-user-agent",
            "-cookies",
            "-auth",
        ] {
            assert!(!text.contains(option), "{option} in {text:?}");
        }
    }

    /// A stand-in for ffmpeg that writes its arguments, one per line, to a
    /// file and exits.
    #[cfg(unix)]
    struct FakeFfmpeg {
        dir: std::path::PathBuf,
        program: std::path::PathBuf,
        argv: std::path::PathBuf,
    }

    #[cfg(unix)]
    impl FakeFfmpeg {
        fn new(name: &str) -> Self {
            use std::os::unix::fs::PermissionsExt;
            let dir = std::env::temp_dir()
                .join(format!("cawm-fake-ffmpeg-{}-{name}", std::process::id()));
            let _ = std::fs::remove_dir_all(&dir);
            std::fs::create_dir_all(&dir).expect("fake ffmpeg dir");
            let program = dir.join("ffmpeg");
            let argv = dir.join("argv");
            std::fs::write(
                &program,
                format!("#!/bin/sh\nprintf '%s\\n' \"$@\" > '{}'\n", argv.display()),
            )
            .expect("write fake ffmpeg");
            std::fs::set_permissions(&program, std::fs::Permissions::from_mode(0o700))
                .expect("chmod fake ffmpeg");
            // Another test thread's fork can briefly hold the script open
            // for writing (ETXTBSY). Wait until it runs.
            for _ in 0..100 {
                match Command::new(&program).status() {
                    Err(err) if err.kind() == ErrorKind::ExecutableFileBusy => {
                        std::thread::sleep(Duration::from_millis(20));
                    }
                    _ => break,
                }
            }
            Self { dir, program, argv }
        }

        /// Spawns `source` as the engine would and returns the arguments
        /// the process received.
        fn record(&self, session: Session, source: AacSource) -> Vec<String> {
            let _ = std::fs::remove_file(&self.argv);
            let mut guard = spawn_ffmpeg_aac(session, self.program.as_os_str(), source, 48_000, 2)
                .expect("spawn fake ffmpeg");
            guard.child.wait().expect("fake ffmpeg exits");
            drop(guard);
            std::fs::read_to_string(&self.argv)
                .expect("recorded argv")
                .lines()
                .map(str::to_owned)
                .collect()
        }
    }

    #[cfg(unix)]
    impl Drop for FakeFfmpeg {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.dir);
        }
    }

    /// The arguments ffmpeg gets for `source`.
    #[cfg(unix)]
    fn ffmpeg_argv(fake: &FakeFfmpeg, session: Session, source: AacSource) -> Vec<String> {
        fake.record(session, source)
    }

    #[cfg(not(unix))]
    fn ffmpeg_argv(_fake: &(), _session: Session, source: AacSource) -> Vec<String> {
        ffmpeg_command(OsStr::new(FFMPEG), &source, 48_000, 2)
            .get_args()
            .map(|arg| arg.to_string_lossy().into_owned())
            .collect()
    }

    /// The input argument: what follows `-i`.
    fn ffmpeg_input(argv: &[String]) -> &str {
        let at = argv.iter().position(|arg| arg == "-i").expect("-i");
        &argv[at + 1]
    }

    #[test]
    fn ffmpeg_argv_never_holds_the_stream_url_on_any_route() {
        let _guard = lock_global_state();
        let session = begin_test_session();
        #[cfg(unix)]
        let fake = FakeFfmpeg::new("routes");
        #[cfg(not(unix))]
        let fake = ();

        let mut adts = SINE_AAC.to_vec();
        adts.truncate(512);
        let mp4 = SINE_M4A_FASTSTART.to_vec();
        // (path, content type, body, whether ffmpeg reads it over loopback)
        let cases: [(&str, &'static str, Vec<u8>, bool); 9] = [
            ("/live/channel.aac", "audio/aac", adts.clone(), false),
            (
                "/live/channel.AACP",
                "application/octet-stream",
                adts.clone(),
                false,
            ),
            ("/live/stream", "audio/aacp", adts.clone(), false),
            (
                "/live/stream",
                "application/octet-stream",
                adts.clone(),
                false,
            ),
            ("/podcast/episode.m4a", "audio/mp4", mp4.clone(), true),
            ("/podcast/episode.MP4", "video/mp4", mp4.clone(), true),
            ("/podcast/episode", "audio/mp4", mp4.clone(), true),
            (
                "/podcast/episode",
                "application/octet-stream",
                mp4.clone(),
                true,
            ),
            ("/live/channel.aac", "audio/mp4", mp4, true),
        ];
        for (path, content_type, body, loopback) in cases {
            let (address, seen) = serve_ranges(body, content_type, None);
            let url = marked_url(address, path);
            let route = RUNTIME
                .block_on(open_route(session, &url))
                .unwrap_or_else(|err| panic!("{path} {content_type}: {err:#}"));
            let StreamRoute::Ffmpeg { source, producer } = route else {
                panic!("{path} {content_type} should go to ffmpeg");
            };
            let loopback_url = match &source {
                AacSource::Loopback(server) => Some(server.local_url().to_owned()),
                AacSource::Pipe { .. } => None,
            };
            let argv = ffmpeg_argv(&fake, session, source);
            if let Some(producer) = producer {
                producer.abort();
                let _ = RUNTIME.block_on(producer);
            }

            let context = format!("{path} {content_type}: {argv:?}");
            assert_unmarked(&argv.join(" "), address);
            let input = ffmpeg_input(&argv);
            if loopback {
                let loopback_url = loopback_url.expect(&context);
                assert_eq!(input, loopback_url, "{context}");
                let path_hex = input
                    .strip_prefix("http://127.0.0.1:")
                    .and_then(|rest| rest.split_once('/'))
                    .map(|(_, path)| path)
                    .expect(&context);
                assert_eq!(path_hex.len(), 64, "{context}");
                assert!(path_hex.bytes().all(|b| b.is_ascii_hexdigit()), "{context}");
            } else {
                assert!(loopback_url.is_none(), "{context}");
                assert_eq!(input, "pipe:0", "{context}");
            }
            // The engine, not ffmpeg, sent the token, and only to the server.
            let seen = seen.lock().expect("seen lock").clone();
            // An MP4 extension skips the probe, and the fake ffmpeg fetches
            // nothing, so only probed routes have a request to check.
            let probed = !is_mp4_url(&url);
            if probed {
                assert!(
                    seen.first()
                        .is_some_and(|request| request.line.contains(QUERY_MARK)),
                    "{context}: {seen:?}"
                );
            }
        }

        // MP3 never starts ffmpeg.
        let (address, _) = serve_ranges(SINE_MP3.to_vec(), "audio/mpeg", None);
        let route = RUNTIME
            .block_on(open_route(session, &marked_url(address, "/live.mp3")))
            .expect("open mp3");
        assert!(matches!(route, StreamRoute::Symphonia(_)));
        drop(route);
        end_test_session();
    }

    #[test]
    fn classifies_mp4_by_extension_content_type_or_first_box() {
        for (content_type, url, sniff) in [
            (
                Some("audio/mp4"),
                "https://h/stream",
                &b"\0\0\0\x1cftypM4A "[..],
            ),
            (None, "https://h/episode.m4a?token=x", &b"\xff\xf1"[..]),
            (
                Some("application/octet-stream"),
                "https://h/s",
                &b"\0\0\0\x1cftypM4A "[..],
            ),
            (None, "https://h/s", &b"\0\0\0\x10moof"[..]),
            (Some("audio/aacp"), "https://h/s", &b"\0\0\0\x18styp"[..]),
        ] {
            assert_eq!(
                classify_probed_audio(content_type, url, Some(sniff)),
                ProbedAudio::SeekableMp4,
                "{content_type:?} {url}"
            );
        }
        assert_eq!(
            classify_probed_audio(None, "https://h/channel.aac?x=.m4a", Some(b"\xff\xf1")),
            ProbedAudio::ElementaryAac
        );
        assert!(is_mp4_url("https://h/a.M4A#frag"));
        assert!(!is_mp4_url("https://h/a.aac?file=b.m4a"));
        assert!(!sniffs_as_mp4(Some(b"\0\0\0\x1cfty")));
    }

    #[test]
    fn classifies_content_type_from_media_type_not_parameters() {
        // Elementary AAC with RFC 6381 codecs=mp4a.* parameters must stay on
        // the piped elementary AAC route rather than reopening over loopback.
        for content_type in [
            r#"audio/aac; codecs="mp4a.40.2""#,
            "audio/aacp; codecs=mp4a.40.5",
            "audio/mp4a-latm",
        ] {
            assert_eq!(
                classify_probed_audio(Some(content_type), "https://h/live", Some(b"\xff\xf1")),
                ProbedAudio::ElementaryAac,
                "{content_type}"
            );
        }

        // MP3 streams whose Content-Type parameters mention mp4 or aac must
        // stay on Symphonia.
        for content_type in [
            r#"audio/mpeg; name="mp4-radio""#,
            r#"audio/mpeg; name="aac-radio""#,
        ] {
            assert_eq!(
                classify_probed_audio(Some(content_type), "https://h/live", Some(b"ID3\x04")),
                ProbedAudio::Symphonia,
                "{content_type}"
            );
        }

        // MP4/M4A container MIME types must route to SeekableMp4 even without
        // an extension or full box header in the first chunk.
        for content_type in [
            "video/mp4",
            "application/mp4",
            "VIDEO/MP4; codecs=mp4a.40.2",
            "audio/m4a",
            "audio/x-m4a",
            "AUDIO/X-M4A; codecs=mp4a.40.2",
        ] {
            assert_eq!(
                classify_probed_audio(Some(content_type), "https://h/stream", Some(b"\0\0\0\x1c")),
                ProbedAudio::SeekableMp4,
                "{content_type}"
            );
            assert_eq!(
                classify_probed_audio(Some(content_type), "https://h/stream", None),
                ProbedAudio::SeekableMp4,
                "{content_type} without sniff bytes"
            );
        }
    }

    /// Runs the real ffmpeg on `source` and returns its f32 samples at 48 kHz
    /// stereo, or `None` when ffmpeg is not installed.
    fn decode_with_real_ffmpeg(
        session: Session,
        source: AacSource,
    ) -> Option<(Vec<f32>, FfmpegGuard)> {
        if Command::new(FFMPEG)
            .arg("-version")
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status()
            .is_err()
        {
            eprintln!("ffmpeg is not installed; skipping");
            return None;
        }
        let mut guard =
            spawn_ffmpeg_aac(session, OsStr::new(FFMPEG), source, 48_000, 2).expect("spawn ffmpeg");
        let mut stdout = guard.child.stdout.take().expect("stdout");
        let mut stderr = guard.child.stderr.take().expect("stderr");
        let errors = std::thread::spawn(move || {
            let mut text = String::new();
            let _ = stderr.read_to_string(&mut text);
            text
        });
        let mut pcm = Vec::new();
        stdout.read_to_end(&mut pcm).expect("read ffmpeg output");
        let status = guard.child.wait().expect("ffmpeg exits");
        let errors = errors.join().expect("stderr thread");
        assert!(status.success(), "ffmpeg failed: {status}: {errors}");
        let samples = F32leReader::default().decode(&pcm);
        Some((samples, guard))
    }

    fn assert_about_one_second(samples: &[f32]) {
        // One second at 48 kHz stereo, plus or minus the AAC priming frames.
        assert_frames(samples, 44_000..=52_000);
    }

    fn assert_frames(samples: &[f32], expected: std::ops::RangeInclusive<usize>) {
        let frames = samples.len() / 2;
        assert!(expected.contains(&frames), "decoded {frames} frames");
        let peak = samples.iter().fold(0f32, |peak, s| peak.max(s.abs()));
        assert!(peak > 0.1, "decoded silence (peak {peak})");
    }

    /// Wraps the box list of `m4a` so `moov` sits behind `padding` bytes of
    /// `free`, far past what one read of the head returns.
    fn with_free_box_before_moov(m4a: &[u8], padding: usize) -> Vec<u8> {
        let mut offset = 0;
        while offset + 8 <= m4a.len() {
            let size =
                u32::from_be_bytes(m4a[offset..offset + 4].try_into().expect("size")) as usize;
            if &m4a[offset + 4..offset + 8] == b"moov" {
                let mut out = m4a[..offset].to_vec();
                let free_size = u32::try_from(padding + 8).expect("padding fits");
                out.extend_from_slice(&free_size.to_be_bytes());
                out.extend_from_slice(b"free");
                out.resize(out.len() + padding, 0);
                out.extend_from_slice(&m4a[offset..]);
                return out;
            }
            offset += size;
        }
        panic!("fixture has no moov box");
    }

    #[test]
    fn mp4_with_its_index_at_the_end_plays_through_the_loopback_server() {
        let _guard = lock_global_state();
        let session = begin_test_session();
        let body = with_free_box_before_moov(SINE_M4A_MOOV_AT_END, 2 * 1024 * 1024);
        let (address, seen) = serve_ranges(body, "audio/mp4", None);
        let url = marked_url(address, "/podcast/episode.m4a");
        let Ok(StreamRoute::Ffmpeg { source, .. }) = RUNTIME.block_on(open_route(session, &url))
        else {
            panic!("an .m4a URL goes to ffmpeg");
        };
        let AacSource::Loopback(server) = &source else {
            panic!("MP4 goes through the loopback server");
        };
        let local_url = server.local_url().to_owned();
        let Some((samples, guard)) = decode_with_real_ffmpeg(session, source) else {
            end_test_session();
            return;
        };
        drop(guard);
        assert_about_one_second(&samples);

        let seen = seen.lock().expect("seen lock").clone();
        // ffmpeg seeked past the padding to the index, through the server.
        assert!(
            seen.iter().any(|request| request
                .range
                .as_deref()
                .and_then(|r| r.strip_prefix("bytes="))
                .and_then(|r| r
                    .trim_end_matches('-')
                    .split('-')
                    .next()?
                    .parse::<usize>()
                    .ok())
                .is_some_and(|start| start > 1024 * 1024)),
            "{seen:?}"
        );
        // The first request, then at least the seek.
        assert!(seen.len() >= 2, "{seen:?}");
        for request in &seen {
            assert!(
                request.line.starts_with("GET /podcast/episode.m4a?token="),
                "{request:?}"
            );
            assert!(request.line.contains(QUERY_MARK), "{request:?}");
            assert!(
                request
                    .authorization
                    .as_deref()
                    .is_some_and(|value| value.starts_with("Basic ")),
                "{request:?}"
            );
        }

        // Dropping the guard closed the port.
        let address = local_url
            .strip_prefix("http://")
            .and_then(|rest| rest.split('/').next())
            .expect("loopback address")
            .to_owned();
        let started = Instant::now();
        while TcpStream::connect(&address).is_ok() {
            assert!(
                started.elapsed() < Duration::from_secs(5),
                "the loopback port is still open"
            );
            std::thread::sleep(Duration::from_millis(20));
        }
        end_test_session();
    }

    #[test]
    fn a_probed_audio_mp4_stream_plays_through_the_loopback_server() {
        let _guard = lock_global_state();
        let session = begin_test_session();
        let (address, seen) = serve_ranges(SINE_M4A_FASTSTART.to_vec(), "audio/mp4", None);
        let url = marked_url(address, "/stream");
        let Ok(StreamRoute::Ffmpeg { source, .. }) = RUNTIME.block_on(open_route(session, &url))
        else {
            panic!("audio/mp4 goes to ffmpeg");
        };
        assert!(matches!(source, AacSource::Loopback(_)));
        if let Some((samples, _guard)) = decode_with_real_ffmpeg(session, source) {
            assert_about_one_second(&samples);
            // The probe, then ffmpeg's own request.
            assert!(seen.lock().expect("seen lock").len() >= 2);
        }
        end_test_session();
    }

    #[test]
    fn an_aac_url_is_piped_to_ffmpeg() {
        let _guard = lock_global_state();
        let session = begin_test_session();
        // ADTS frames concatenate. `-fflags nobuffer` drops what ffmpeg
        // reads while probing a pipe, about two seconds, so one second
        // would decode to nothing.
        let (address, seen) = serve_ranges(SINE_AAC.repeat(10), "audio/aac", None);
        let url = marked_url(address, "/live/channel.aac");
        let Ok(StreamRoute::Ffmpeg { source, producer }) =
            RUNTIME.block_on(open_route(session, &url))
        else {
            panic!("an .aac URL goes to ffmpeg");
        };
        assert!(matches!(source, AacSource::Pipe { .. }));
        let decoded = decode_with_real_ffmpeg(session, source);
        if let Some(producer) = producer {
            let _ = RUNTIME.block_on(producer);
        }
        if let Some((samples, _guard)) = decoded {
            assert_frames(&samples, 48_000 * 3..=48_000 * 11);
        }
        // One connection, opened by the engine.
        assert_eq!(seen.lock().expect("seen lock").len(), 1);
        end_test_session();
    }

    #[test]
    fn the_loopback_server_serves_only_its_path_and_forwards_ranges() {
        let _guard = lock_global_state();
        let session = begin_test_session();
        let body: Vec<u8> = (0..=255u8).cycle().take(10_000).collect();
        let (address, seen) = serve_ranges(body.clone(), "audio/mp4", None);
        let server =
            LoopbackServer::start(session, &marked_url(address, "/a.m4a")).expect("start server");
        let url = server.local_url().to_owned();
        let (base, path_hex) = url.rsplit_once('/').expect("path");

        let (status, _, _) = loopback_get(&format!("{base}/"), "GET", "");
        assert_eq!(status, 404);
        let mut wrong = path_hex.to_owned();
        wrong.replace_range(..1, if path_hex.starts_with('0') { "1" } else { "0" });
        let (status, _, _) = loopback_get(&format!("{base}/{wrong}"), "GET", "");
        assert_eq!(status, 404);
        let (status, _, _) = loopback_get(&format!("{url}?{QUERY_MARK}"), "GET", "");
        assert_eq!(status, 404);
        let (status, _, _) = loopback_get(&url, "POST", "");
        assert_eq!(status, 405);
        assert!(
            seen.lock().expect("seen lock").is_empty(),
            "a refused request reached the stream server"
        );

        let (status, head, served) = loopback_get(&url, "GET", "");
        assert_eq!(status, 200, "{head}");
        assert_eq!(served, body);
        let (status, head, served) = loopback_get(&url, "GET", "Range: bytes=9000-\r\n");
        assert_eq!(status, 206, "{head}");
        assert!(
            head.contains("content-range: bytes 9000-9999/10000"),
            "{head}"
        );
        assert_eq!(served, &body[9000..]);
        let (status, head, served) = loopback_get(&url, "GET", "Range: bytes=10000-\r\n");
        assert_eq!(status, 416, "{head}");
        assert!(served.is_empty());
        assert_unmarked(&head, address);

        let seen = seen.lock().expect("seen lock").clone();
        let ranges: Vec<_> = seen.iter().map(|r| r.range.clone()).collect();
        assert_eq!(
            ranges,
            [
                None,
                Some("bytes=9000-".to_owned()),
                Some("bytes=10000-".to_owned())
            ]
        );
        assert_eq!(server.upstream_error(), None);
        drop(server);
        end_test_session();
    }

    #[test]
    fn loopback_upstream_errors_are_redacted_and_reported_with_the_ffmpeg_exit() {
        let _guard = lock_global_state();
        let session = begin_test_session();
        let (address, _) = serve_ranges(Vec::new(), "audio/mp4", Some("403 Forbidden"));
        let server = LoopbackServer::start(session, &marked_url(address, "/live.m4a"))
            .expect("start server");
        let (status, head, _) = loopback_get(server.local_url(), "GET", "");
        assert_eq!(status, 502, "{head}");
        assert_unmarked(&head, address);

        let upstream = server.upstream_error().expect("upstream error recorded");
        assert!(upstream.contains("403"), "{upstream}");
        assert!(
            upstream.contains(&format!("http://{address}")),
            "{upstream}"
        );
        assert!(!upstream.contains("live.m4a"), "{upstream}");
        for needle in [QUERY_MARK, USERINFO_MARK, "sig="] {
            assert!(!upstream.contains(needle), "{upstream}");
        }

        #[cfg(unix)]
        {
            let fake = FakeFfmpeg::new("upstream-error");
            let mut guard = spawn_ffmpeg_aac(
                session,
                fake.program.as_os_str(),
                AacSource::Loopback(server),
                48_000,
                2,
            )
            .expect("spawn fake ffmpeg");
            let status = guard.child.wait().expect("fake ffmpeg exits");
            let message = format!("{:#}", guard.exit_error(status));
            drop(guard);
            assert!(
                message.starts_with("ffmpeg exited unexpectedly"),
                "{message}"
            );
            assert!(message.contains("403"), "{message}");
            set_error(&message);
            let reported = LAST_ERROR.lock().expect("error lock").clone();
            for needle in [QUERY_MARK, USERINFO_MARK, "sig="] {
                assert!(!reported.contains(needle), "{reported}");
            }
        }
        end_test_session();
    }

    /// Serves `copies` of `SINE_MP3` as a live stream (no length), then sends one zero
    /// byte every `trickle`, or nothing at all with `None`. Reports when the
    /// client closed the connection.
    fn serve_mp3_then_stall(
        copies: usize,
        trickle: Option<Duration>,
    ) -> (String, Receiver<Instant>) {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind test server");
        let address = listener.local_addr().expect("server address");
        let (closed_tx, closed_rx) = mpsc::channel();
        std::thread::spawn(move || {
            let (mut socket, _) = listener.accept().expect("accept");
            let mut request = [0u8; 4096];
            let _ = socket.read(&mut request);
            let header = "HTTP/1.1 200 OK\r\nContent-Type: audio/mpeg\r\nConnection: close\r\n\r\n";
            let _ = socket.write_all(header.as_bytes());
            for _ in 0..copies {
                let _ = socket.write_all(SINE_MP3);
            }
            let _ = socket.flush();
            match trickle {
                Some(every) => {
                    // A write fails once the client has closed and reset.
                    let started = Instant::now();
                    while started.elapsed() < Duration::from_secs(30) {
                        std::thread::sleep(every);
                        if socket.write_all(&[0]).is_err() {
                            break;
                        }
                    }
                }
                None => {
                    let _ = socket.set_read_timeout(Some(Duration::from_secs(30)));
                    // The client sends nothing more, so a read returns only
                    // when it closes.
                    let _ = socket.read(&mut request);
                }
            }
            let _ = closed_tx.send(Instant::now());
        });
        (format!("http://{address}/live.mp3"), closed_rx)
    }

    /// Plays `url` through the Symphonia path as `stream_and_play_once`
    /// does, minus the device, with a stall ceiling of `ceiling`. Returns
    /// the result when it ends, or `None` if it is still running after 10 s.
    fn play_until_stalled(session: Session, url: &str, ceiling: Duration) -> Option<Result<()>> {
        let stream = RUNTIME
            .block_on(open_http_stream(session, url))
            .expect("open stream");
        let (rx, producer) = spawn_producer(session, stream.first_chunk, stream.body);
        let (done_tx, done_rx) = mpsc::channel();
        std::thread::spawn(move || {
            let stall = StallWatch::arm(ceiling);
            // Room for the whole fixture, so only the network can stall.
            let (pcm_tx, _pcm_rx) = pcm_queue(session, 48_000 * 2 * 20);
            let result = RUNTIME.block_on(play_then_close(producer, || {
                let mut track = open_symphonia_decoder(
                    session,
                    rx,
                    stream.content_type.as_deref(),
                    None,
                    &stall,
                )?;
                decode_loop(
                    session,
                    &mut *track.format,
                    &mut *track.decoder,
                    pcm_tx,
                    track.track_id,
                    &OutputTarget {
                        channels: 2,
                        sample_rate: 48_000,
                        fault: &OutputFault::default(),
                    },
                    &stall,
                )
            }));
            let _ = done_tx.send(result);
        });
        done_rx.recv_timeout(Duration::from_secs(10)).ok()
    }

    #[test]
    fn a_trickling_stream_fails_once_the_stall_ceiling_passes() {
        let _guard = lock_global_state();
        let session = begin_test_session();
        // A byte every 50 ms resets any read timeout, and never decodes.
        // 16 copies (68 KiB) fill the 64 KiB prebuffer, so the probe
        // starts at once and the stall comes while playing. With none, it
        // comes during the 3 s prebuffer, before the probe.
        for copies in [16, 0] {
            let (url, closed) = serve_mp3_then_stall(copies, Some(Duration::from_millis(50)));
            let started = Instant::now();
            let result = play_until_stalled(session, &url, Duration::from_millis(500));
            let elapsed = started.elapsed();

            let result = result.expect("a trickling stream played on in silence");
            let error = result.expect_err("a stalled stream is a failure, so it reconnects");
            assert!(
                format!("{error:#}").contains("stream stalled"),
                "{copies}: {error:#}"
            );
            assert!(
                elapsed < Duration::from_secs(8),
                "{copies}: took {elapsed:?}"
            );
            closed
                .recv_timeout(Duration::from_secs(5))
                .expect("the stalled connection was closed");
        }
        end_test_session();
    }

    #[test]
    fn a_stalled_attempt_closes_its_connection_at_once() {
        let _guard = lock_global_state();
        let session = begin_test_session();
        // Nothing after the fixture: the producer waits on the body until the
        // 20 s read timeout unless the attempt closes it.
        let (url, closed) = serve_mp3_then_stall(16, None);
        let result = play_until_stalled(session, &url, Duration::from_millis(300));
        let ended = Instant::now();
        let closed_at = closed.recv_timeout(Duration::from_secs(25));
        cascadia_audio_stop();
        end_test_session();

        let result = result.expect("the attempt ended");
        let error = result.expect_err("a stalled stream is a failure");
        assert!(format!("{error:#}").contains("stream stalled"), "{error:#}");
        let closed_at = closed_at.expect("the connection was closed");
        assert!(
            closed_at.saturating_duration_since(ended) < Duration::from_secs(2),
            "the old connection stayed open {:?} after the attempt ended",
            closed_at.saturating_duration_since(ended)
        );
    }

    #[test]
    fn audio_restarts_the_stall_ceiling() {
        let stall = StallWatch::arm(Duration::from_millis(200));
        for _ in 0..5 {
            std::thread::sleep(Duration::from_millis(80));
            stall.progress();
            assert!(stall.check().is_ok());
        }
        std::thread::sleep(Duration::from_millis(250));
        let error = stall
            .check()
            .expect_err("no audio for longer than the ceiling");
        assert!(error.to_string().contains("stream stalled"), "{error}");
        // A stall is sticky in the reader too.
        let (_tx, rx) = mpsc::sync_channel::<IoResult<Bytes>>(1);
        let mut source = ChannelSource::new(rx, None, VecDeque::new()).watch_stall(stall);
        let mut buffer = [0u8; 16];
        for _ in 0..2 {
            let error = source.read(&mut buffer).expect_err("stalled read");
            assert_eq!(error.kind(), ErrorKind::TimedOut);
        }
    }

    #[cfg(unix)]
    #[test]
    fn ffmpeg_that_never_writes_audio_fails_the_prebuffer_wait() {
        use std::os::unix::fs::PermissionsExt;
        let _guard = lock_global_state();
        let session = begin_test_session();
        let dir = std::env::temp_dir().join(format!("cawm-silent-ffmpeg-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).expect("fake ffmpeg dir");
        let program = dir.join("ffmpeg");
        // Run with ffmpeg's arguments it sleeps, writing nothing. Run bare
        // it exits, which the wait for ETXTBSY below relies on.
        std::fs::write(
            &program,
            "#!/bin/sh\n[ \"$1\" = -hide_banner ] && exec sleep 30\nexit 0\n",
        )
        .expect("write fake ffmpeg");
        std::fs::set_permissions(&program, std::fs::Permissions::from_mode(0o700))
            .expect("chmod fake ffmpeg");
        // Another test thread's fork can briefly hold the script open for
        // writing (ETXTBSY). Wait until it runs.
        for _ in 0..100 {
            match Command::new(&program).status() {
                Err(err) if err.kind() == ErrorKind::ExecutableFileBusy => {
                    std::thread::sleep(Duration::from_millis(20));
                }
                _ => break,
            }
        }
        // The stream stays open and sends nothing, as a trickle looks to
        // ffmpeg between bytes.
        let (_tx, rx) = mpsc::sync_channel::<IoResult<Bytes>>(1);
        let mut ffmpeg = spawn_ffmpeg_aac(
            session,
            program.as_os_str(),
            AacSource::Pipe {
                rx,
                icy_interval: None,
            },
            48_000,
            2,
        )
        .expect("spawn fake ffmpeg");

        let (done_tx, done_rx) = mpsc::channel();
        let waiter = std::thread::spawn(move || {
            let stall = StallWatch::arm(Duration::from_millis(300));
            let result = wait_for_ffmpeg_prebuffer(
                session,
                &mut ffmpeg,
                &stall,
                &QueueCounters::default(),
                u64::MAX,
                u64::MAX,
            );
            let _ = done_tx.send(result.map_err(|error| error.to_string()));
            ffmpeg
        });
        let result = done_rx.recv_timeout(Duration::from_secs(5));
        cascadia_audio_stop();
        drop(waiter.join());
        end_test_session();
        let _ = std::fs::remove_dir_all(&dir);

        let result = result.expect("the prebuffer wait never gave up on a silent ffmpeg");
        let error = result.expect_err("a silent ffmpeg is a failure");
        assert!(error.contains("stream stalled"), "{error}");
    }

    #[test]
    fn short_mp4_finishing_before_prebuffer_target_succeeds_without_error() {
        if Command::new(FFMPEG)
            .arg("-version")
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status()
            .is_err()
        {
            eprintln!("ffmpeg is not installed; skipping");
            return;
        }
        let _guard = lock_global_state();
        let session = begin_test_session();
        let (address, _) = serve_ranges(SINE_M4A_FASTSTART.to_vec(), "audio/mp4", None);
        let url = marked_url(address, "/podcast/short.m4a");
        let Ok(StreamRoute::Ffmpeg { source, .. }) = RUNTIME.block_on(open_route(session, &url))
        else {
            panic!("an .m4a URL goes to ffmpeg");
        };

        let sample_rate = 48_000u32;
        let channels = 2usize;
        let prebuffer_samples = (sample_rate as usize) * channels * 4;
        let prebuffer_frames = 96usize;
        let (pcm_tx, mut pcm_rx) = pcm_queue(session, prebuffer_samples);
        let queue = Arc::clone(&pcm_tx.counters);

        let mut ffmpeg =
            spawn_ffmpeg_aac(session, OsStr::new(FFMPEG), source, sample_rate, channels)
                .expect("spawn ffmpeg");
        let stall = StallWatch::arm(STALL_CEILING);
        let producer_stall = stall.clone();
        let mut child_stdout = BufReader::new(ffmpeg.child.stdout.take().expect("stdout"));
        let mut child_stderr = BufReader::new(ffmpeg.child.stderr.take().expect("stderr"));
        let stdout_thread = std::thread::spawn(move || -> Result<()> {
            let mut pcm_tx = pcm_tx;
            let mut buffer = [0u8; 65536];
            let mut reader = F32leReader::default();
            while session.is_active() {
                let n = match child_stdout.read(&mut buffer) {
                    Ok(0) | Err(_) => break,
                    Ok(n) => n,
                };
                let samples = reader.decode(&buffer[..n]);
                if !samples.is_empty() {
                    if !pcm_tx.push(&samples, || {
                        session.is_active() && !producer_stall.expired()
                    }) {
                        break;
                    }
                    producer_stall.progress();
                }
            }
            Ok(())
        });
        let stderr_thread = std::thread::spawn(move || -> Result<()> {
            let mut buffer = [0u8; 2048];
            while let Ok(n) = child_stderr.read(&mut buffer) {
                if n == 0 {
                    break;
                }
            }
            Ok(())
        });
        ffmpeg.threads.push(stdout_thread);
        ffmpeg.threads.push(stderr_thread);

        let prebuffer_result = wait_for_ffmpeg_prebuffer(
            session,
            &mut ffmpeg,
            &stall,
            &queue,
            prebuffer_samples as u64,
            prebuffer_frames as u64,
        );
        let exit_result = wait_for_ffmpeg_exit(
            session,
            &mut ffmpeg,
            &OutputFault::default(),
            &stall,
            &queue,
        );
        drop(ffmpeg);
        let played = drain(&mut pcm_rx, 4096);
        end_test_session();

        prebuffer_result.expect("a short finite MP4 finishing cleanly must not fail prebuffering");
        exit_result.expect("a clean ffmpeg exit after decoding audio must not fail playback");
        assert_about_one_second(&played);
    }

    #[cfg(unix)]
    #[test]
    fn ffmpeg_exit_distinguishes_clean_eof_empty_output_and_pipe_feed_errors() {
        use std::os::unix::fs::PermissionsExt;
        let _guard = lock_global_state();
        let session = begin_test_session();
        let dir = std::env::temp_dir().join(format!("cawm-exit-ffmpeg-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).expect("fake ffmpeg dir");
        let program = dir.join("ffmpeg");
        // Drains stdin and exits 0 (so piped feeder reaches EOF or its error).
        std::fs::write(&program, "#!/bin/sh\ncat >/dev/null\nexit 0\n").expect("write fake ffmpeg");
        std::fs::set_permissions(&program, std::fs::Permissions::from_mode(0o700))
            .expect("chmod fake ffmpeg");
        for _ in 0..100 {
            match Command::new(&program).stdin(Stdio::null()).status() {
                Err(err) if err.kind() == ErrorKind::ExecutableFileBusy => {
                    std::thread::sleep(Duration::from_millis(20));
                }
                _ => break,
            }
        }

        let stall = StallWatch::arm(STALL_CEILING);
        let fault = OutputFault::default();

        // 1. Clean exit 0 with audio pushed succeeds.
        let (tx, rx) = mpsc::sync_channel(4);
        tx.send(Ok(Bytes::from_static(b"ADTS"))).expect("send");
        drop(tx);
        let mut ffmpeg = spawn_ffmpeg_aac(
            session,
            program.as_os_str(),
            AacSource::Pipe {
                rx,
                icy_interval: None,
            },
            48_000,
            2,
        )
        .expect("spawn fake ffmpeg");
        let (mut pcm_tx, _pcm_rx) = pcm_queue(session, 1024);
        let queue = Arc::clone(&pcm_tx.counters);
        assert!(pcm_tx.push(&[0.25, -0.25, 0.5, -0.5], || true));
        drop(pcm_tx);
        let clean = wait_for_ffmpeg_exit(session, &mut ffmpeg, &fault, &stall, &queue);
        drop(ffmpeg);
        clean.expect("clean exit 0 after audio must succeed");

        // 2. Clean exit 0 with zero audio produced is still an error.
        let (_tx, rx) = mpsc::sync_channel::<IoResult<Bytes>>(1);
        drop(_tx);
        let mut ffmpeg = spawn_ffmpeg_aac(
            session,
            program.as_os_str(),
            AacSource::Pipe {
                rx,
                icy_interval: None,
            },
            48_000,
            2,
        )
        .expect("spawn fake ffmpeg");
        let (pcm_tx, _pcm_rx) = pcm_queue(session, 1024);
        let queue = Arc::clone(&pcm_tx.counters);
        drop(pcm_tx);
        let empty = wait_for_ffmpeg_exit(session, &mut ffmpeg, &fault, &stall, &queue);
        drop(ffmpeg);
        let err = empty.expect_err("exit 0 without producing audio must fail");
        assert!(
            err.to_string().contains("ffmpeg exited unexpectedly"),
            "{err}"
        );

        // 3. A mid-stream network error on piped AAC is reported even when
        // ffmpeg sees stdin EOF and exits 0 after producing audio.
        let (tx, rx) = mpsc::sync_channel(4);
        tx.send(Ok(Bytes::from_static(b"ADTS"))).expect("send");
        tx.send(Err(IoError::other("stream read failed: connection reset")))
            .expect("send error");
        drop(tx);
        let mut ffmpeg = spawn_ffmpeg_aac(
            session,
            program.as_os_str(),
            AacSource::Pipe {
                rx,
                icy_interval: None,
            },
            48_000,
            2,
        )
        .expect("spawn fake ffmpeg");
        let (mut pcm_tx, _pcm_rx) = pcm_queue(session, 1024);
        let queue = Arc::clone(&pcm_tx.counters);
        assert!(pcm_tx.push(&[0.25, -0.25], || true));
        drop(pcm_tx);
        let dropped = wait_for_ffmpeg_exit(session, &mut ffmpeg, &fault, &stall, &queue);
        drop(ffmpeg);
        end_test_session();
        let _ = std::fs::remove_dir_all(&dir);

        let err = dropped.expect_err("a dropped pipe feed must fail so reconnects trigger");
        assert!(
            err.to_string()
                .contains("stream read failed: connection reset"),
            "missing pipe feed error: {err}"
        );
    }
}
