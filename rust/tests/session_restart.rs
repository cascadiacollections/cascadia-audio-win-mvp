//! Stopping a stream and starting another straight away must not leave the
//! first session running in the background, where it used to reconnect,
//! overwrite the new session's state and finally stop it with its own error.

use std::ffi::CString;
use std::net::{Shutdown, TcpListener, TcpStream};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use cascadia_audio_win_mvp::{
    cascadia_audio_debug_telemetry, cascadia_audio_is_playing, cascadia_audio_last_error,
    cascadia_audio_start, cascadia_audio_state, cascadia_audio_stop,
};

const STATE_STARTING: i32 = 1;

fn last_error() -> String {
    let mut buffer = vec![0u8; 512];
    // SAFETY: `buffer` is a writable 512-byte allocation for this call.
    let len = unsafe { cascadia_audio_last_error(buffer.as_mut_ptr(), buffer.len()) };
    String::from_utf8_lossy(&buffer[..len as usize]).into_owned()
}

fn reconnects() -> u64 {
    let (mut underruns, mut latency_ms, mut reconnects) = (0, 0, 0);
    // SAFETY: each pointer is a local `u64` that outlives the call.
    unsafe { cascadia_audio_debug_telemetry(&mut underruns, &mut latency_ms, &mut reconnects) };
    reconnects
}

/// A port with nothing listening on it, so connecting fails straight away.
fn refused_url() -> String {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
    let port = listener.local_addr().expect("address").port();
    drop(listener);
    format!("http://127.0.0.1:{port}/old-session")
}

/// A server that accepts connections and never answers, so a session against
/// it stays in `Starting`. Returns its URL and the accepted connections.
fn hanging_server() -> (String, Arc<Mutex<Vec<TcpStream>>>) {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
    let port = listener.local_addr().expect("address").port();
    let connections = Arc::new(Mutex::new(Vec::new()));
    let accepted = Arc::clone(&connections);
    std::thread::spawn(move || {
        for socket in listener.incoming().flatten() {
            accepted.lock().expect("connections").push(socket);
        }
    });
    (format!("http://127.0.0.1:{port}/new-session"), connections)
}

#[test]
fn restart_after_stop_is_not_disturbed_by_the_old_session() {
    let old_url = CString::new(refused_url()).expect("url");
    let (new_url, connections) = hanging_server();
    let new_url = CString::new(new_url).expect("url");

    // SAFETY: `old_url` is a CString that outlives this call.
    let started = unsafe { cascadia_audio_start(old_url.as_ptr()) };
    assert_eq!(started, 1);
    // The old session fails to connect and sleeps before its first retry.
    std::thread::sleep(Duration::from_millis(300));
    assert_eq!(cascadia_audio_stop(), 1);
    // SAFETY: `new_url` is a CString that outlives this call.
    let started = unsafe { cascadia_audio_start(new_url.as_ptr()) };
    assert_eq!(started, 1);

    // Unfixed, the old session wakes after 1 s, retries for about 6 s and
    // then stops playback with its own error.
    let started = Instant::now();
    while started.elapsed() < Duration::from_secs(7) {
        std::thread::sleep(Duration::from_millis(100));
        let error = last_error();
        assert_eq!(
            cascadia_audio_is_playing(),
            1,
            "new session stopped: {error}"
        );
        assert_eq!(cascadia_audio_state(), STATE_STARTING, "error: {error}");
        assert_eq!(reconnects(), 0);
        assert!(!error.contains("old-session"), "old session error: {error}");
    }

    // Stop the new session and fail its pending request so it winds down.
    assert_eq!(cascadia_audio_stop(), 1);
    for socket in connections.lock().expect("connections").iter() {
        let _ = socket.shutdown(Shutdown::Both);
    }
    let stopped = Instant::now();
    while cascadia_audio_state() != 0 && stopped.elapsed() < Duration::from_secs(5) {
        std::thread::sleep(Duration::from_millis(50));
    }
    assert_eq!(cascadia_audio_state(), 0, "error: {}", last_error());
    assert!(last_error().is_empty(), "error: {}", last_error());
}
