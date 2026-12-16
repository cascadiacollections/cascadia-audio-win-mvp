//! The playback state machine the hosts poll, driven by any interleaving of
//! the C ABI calls and the session thread's reports.
//!
//! Invariants checked after every step against a small model:
//! - `cascadia_audio_is_playing` is 1 exactly while the latest session
//!   has not been stopped or finished.
//! - Once stopped, a session shows `Stopping` until it finishes: a late
//!   progress report cannot bring back `Playing`.
//! - A superseded session changes nothing.
//! - A rejected start (null or non-UTF-8 URL) never touches a playing
//!   session's state or error, and is reported when nothing plays.
//! - `Error` always comes with a message.

#![no_main]

use arbitrary::Arbitrary;
use cascadia_audio_win_mvp::fuzzing::{begin_session, last_error, start_rejected, FuzzSession};
use cascadia_audio_win_mvp::{
    cascadia_audio_is_playing, cascadia_audio_state, cascadia_audio_stop,
};
use libfuzzer_sys::fuzz_target;

const STOPPED: i32 = 0;
const STOPPING: i32 = 5;
const ERROR: i32 = 6;

#[derive(Arbitrary, Debug)]
enum Op {
    Begin,
    Report { session: u8, state: u8 },
    Finish { session: u8, failed: bool },
    Stop,
    RejectedStart { null: bool },
}

fuzz_target!(|ops: Vec<Op>| {
    // Each input starts from a stopped engine. A session left over from
    // the previous input is superseded by the first `Begin`.
    cascadia_audio_stop();
    let mut sessions: Vec<FuzzSession> = Vec::new();
    // Model: whether the latest session is live (begun, not stopped or
    // finished), and whether it has been stopped but not finished.
    let mut live = false;
    let mut stopping = false;
    for op in ops.into_iter().take(256) {
        let state_before = cascadia_audio_state();
        let error_before = last_error();
        match op {
            Op::Begin => match begin_session() {
                Some(session) => {
                    assert!(!live, "a second session began while one played");
                    sessions.push(session);
                    live = true;
                    stopping = false;
                    assert_eq!(cascadia_audio_state(), 1);
                    assert!(last_error().is_empty());
                }
                None => assert!(live, "begin refused while nothing played"),
            },
            Op::Report { session, state } => {
                let Some(&target) = sessions.get(usize::from(session) % sessions.len().max(1))
                else {
                    continue;
                };
                target.report(state);
                let latest = target.is_current();
                if !(latest && live) {
                    assert_eq!(
                        cascadia_audio_state(),
                        state_before,
                        "inactive session reported"
                    );
                }
            }
            Op::Finish { session, failed } => {
                let Some(&target) = sessions.get(usize::from(session) % sessions.len().max(1))
                else {
                    continue;
                };
                let latest = target.is_current();
                target.finish(failed);
                if latest {
                    live = false;
                    stopping = false;
                    let state = cascadia_audio_state();
                    if failed {
                        assert_eq!(state, ERROR);
                    } else {
                        assert!(state == STOPPED || (state == ERROR && state_before == ERROR));
                    }
                } else {
                    assert_eq!(
                        cascadia_audio_state(),
                        state_before,
                        "superseded session finished"
                    );
                    assert_eq!(last_error(), error_before);
                }
            }
            Op::Stop => {
                cascadia_audio_stop();
                if live {
                    live = false;
                    stopping = true;
                    assert_eq!(cascadia_audio_state(), STOPPING);
                } else {
                    assert_eq!(cascadia_audio_state(), state_before);
                }
            }
            Op::RejectedStart { null } => {
                assert_eq!(start_rejected(null), 0);
                if live {
                    assert_eq!(
                        cascadia_audio_state(),
                        state_before,
                        "rejected start changed state"
                    );
                    assert_eq!(last_error(), error_before, "rejected start changed error");
                } else {
                    // Reported even while a stopped session winds down;
                    // the host's latest call failed.
                    assert_eq!(cascadia_audio_state(), ERROR);
                    stopping = false;
                }
            }
        }

        assert_eq!(cascadia_audio_is_playing() == 1, live);
        if stopping {
            assert_eq!(
                cascadia_audio_state(),
                STOPPING,
                "stopped session came back"
            );
        }
        if live {
            assert_ne!(cascadia_audio_state(), STOPPING);
        }
        if cascadia_audio_state() == ERROR {
            assert!(!last_error().is_empty(), "Error without a message");
        }
    }
});
