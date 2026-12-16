# cascadia-audio-win-mvp

Proof of concept: live SHOUTcast/Icecast radio stream decoded in Rust
(cpal backend + FFmpeg for AAC/HE-AAC) and played in an Avalonia desktop app
via P/Invoke. No Media Foundation. No NAudio. No Windows.Media.Playback.

## What this proves
- Symphonia + cpal can decode and play a live HTTP audio stream with a single
  Rust engine on Linux and Windows
- ICY metadata stripping works without corrupting MP3/AAC frame sync
- A flat C ABI from a Rust cdylib is consumable from C# via [LibraryImport]
  with no COM, no managed wrapper libraries
- tokio runtime + cpal audio callback coexist without deadlock

## Prerequisites
- Rust stable
- .NET 10 SDK
- FFmpeg CLI installed and on `PATH` (required for AAC/HE-AAC decoding)
- Linux audio build deps (Fedora): `sudo dnf install pkgconf-pkg-config alsa-lib-devel ffmpeg`
- Linux audio build deps (Ubuntu): `sudo apt-get install -y pkg-config libasound2-dev ffmpeg`

## Build (Linux)
```bash
cd rust
cargo build --release

cd ../avalonia/CascadiaAudioMvp
dotnet build -c Release
dotnet run -c Release
```

MSBuild in the Avalonia project runs the Rust build automatically before app
build and copies the native library into the app output folder.

## Build (Windows)
```powershell
cd rust
cargo build --release --target x86_64-pc-windows-msvc

cd ..\avalonia\CascadiaAudioMvp
dotnet build -c Release
dotnet run -c Release
```

## Test workflow (local + CI)
Run Rust unit and integration smoke tests:
```bash
cd rust
cargo test
```

Run Avalonia host/service tests:
```bash
dotnet test avalonia/CascadiaAudioMvp.Tests/CascadiaAudioMvp.Tests.csproj -c Release
```

CI executes the same commands in `.github/workflows/tests.yml`.

## Fuzzing
`rust/fuzz` holds `cargo fuzz` targets for the code that reads what a
stream server sends: ICY metadata stripping, the Symphonia probe and decode
path (any device layout and rate, with the device unplugged partway),
header sniffing (with the strict `icy-metaint` rule), URL redaction in
error messages (exactly the origin survives), the loopback server's
request parsing, the PCM ring, ffmpeg PCM
framing and channel remixing, sample-rate conversion, the playback state
machine, and the C ABI error copy. They call the crate through the
`fuzzing` feature. CI does not run them.
```bash
cd rust
cargo +nightly fuzz list
cargo +nightly fuzz run -O -j 4 icy_stream -- -max_total_time=300
```

## Initial coverage targets
- Rust: cover helper and stream-buffering logic (`remix_channels`,
  `ChannelSource`, `prebuffer_stream`) plus C ABI smoke checks.
- .NET: cover managed host service interactions (`AudioService`) without UI
  automation.

## How ffmpeg gets AAC
A process's command line is visible to other processes: to every local user
on Linux, and to the same user and administrators on Windows. Stream URLs
can carry tokens, so ffmpeg never gets the stream URL, a header or a user
agent as an argument.
- Elementary AAC (`.aac`, `.aacp`, ADTS, `audio/aac*`): the engine opens the
  stream and pipes the body to ffmpeg's stdin (`-i pipe:0`).
- MP4 (`.m4a`, `.mp4`, `audio/mp4`, or a first `ftyp`/`styp`/`moov`/`moof`
  box): ffmpeg has to seek, which a pipe cannot do. The engine serves the
  stream on `127.0.0.1`, on a random port under a random 256-bit path, and
  fetches each of ffmpeg's requests, byte range included, from the real URL.
  ffmpeg's command line shows only that loopback URL. A local process that
  reads it can fetch the same audio until the session stops, when the server
  closes; it never sees the token. Symphonia's MP4 reader was not used
  because its AAC decoder is LC only and refuses HE-AAC, which ffmpeg is
  here for.

## Known failure mode to watch for
The AAC path now uses FFmpeg so it can handle HE-AAC and ADTS framing, but
stream startup still benefits from pre-buffering. If playback stalls on first
launch, wait a moment for the initial audio buffer to accumulate before judging
it a failure.

## Playback state and telemetry
- Native state machine: `Stopped`, `Starting`, `Buffering`, `Playing`,
  `Reconnecting`, `Stopping`, `Error`
- Automatic reconnect retries for transient stream failures
- Native telemetry counters include decode stats plus underrun count, estimated
  buffered latency, and reconnect attempts
- Stall ceiling: once a stream is handed to the decoder, an attempt that
  puts no new audio in the output ring for 30 s fails and takes the
  reconnect path. This catches a server that trickles bytes (which never
  trips the 20 s read timeout), a stream that never decodes, ffmpeg that
  writes nothing, and a device that stops taking audio without an error.
- Error messages and the last error carry only the scheme, host and port of
  a stream URL. Userinfo, path, query and fragment can hold tokens, so they
  are dropped. Text that is not an absolute URL is replaced whole.
- `icy-metaint` must be 1 to 15 ASCII digits (spaces or tabs around them),
  and repeated headers must agree. Otherwise the stream is read without
  metadata stripping. The engine skips ICY metadata blocks and does not
  parse titles, so it never opens a second connection for them.

## Known limitations (deferred to full engine)
- No pause, only stop
- No seek
- No volume control UI (Rust side has AtomicU32 volume, not wired to UI)
- No MediaSession / SMTC integration (system transport controls)
- No background playback

## Relationship to cascadia-audio-mvp (Android)
The ChannelSource ICY stripping code and Symphonia pipeline are identical.
The only platform delta is OboeSink (Android) vs cpal host backend
(WASAPI/ALSA/Pulse/PipeWire depending on platform).
Both MVPs validate the same core engine. If both play audio, the
platform-agnostic core is ready to extract into the cascadia-audio crate.

## Next
If audio plays on both Android and Windows: extract shared core into
`cascadiacollections/cascadia-audio` workspace crate, add AudioHandle
state machine, wire UniFFI for Kotlin/Swift and P/Invoke C ABI as
separate crate features.
