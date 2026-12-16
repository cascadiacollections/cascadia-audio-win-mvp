//! `cascadia_audio_last_error` copies the last error into a caller's buffer
//! as NUL-terminated UTF-8, truncated to fit. The host decodes it as UTF-8,
//! so a truncated copy must still be valid UTF-8 and a prefix of the message.

#![no_main]

use arbitrary::{Arbitrary, Unstructured};
use cascadia_audio_win_mvp::cascadia_audio_last_error;
use cascadia_audio_win_mvp::fuzzing::set_last_error;
use libfuzzer_sys::fuzz_target;

fn run(u: &mut Unstructured<'_>) -> arbitrary::Result<()> {
    let buffer_len = usize::from(u8::arbitrary(u)?);
    let message: &str = <&str>::arbitrary(u)?;
    set_last_error(message);

    // Read the full stored (redacted) message first.
    let mut full = vec![0xAAu8; 4 * message.len() + 64];
    // SAFETY: `full` is valid for writes of its length.
    let full_len = unsafe { cascadia_audio_last_error(full.as_mut_ptr(), full.len()) };
    let full_len = usize::try_from(full_len).expect("length is not negative");
    let stored = std::str::from_utf8(&full[..full_len]).expect("full copy is UTF-8");

    let mut buffer = vec![0xAAu8; buffer_len];
    // SAFETY: `buffer` is valid for writes of `buffer_len` bytes.
    let copied = unsafe { cascadia_audio_last_error(buffer.as_mut_ptr(), buffer_len) };
    let copied = usize::try_from(copied).expect("length is not negative");
    if buffer_len == 0 {
        assert_eq!(copied, 0);
        return Ok(());
    }
    assert!(copied < buffer_len);
    assert_eq!(buffer[copied], 0, "missing terminator");
    let text = std::str::from_utf8(&buffer[..copied]).expect("truncated copy is UTF-8");
    assert!(stored.starts_with(text));
    Ok(())
}

fuzz_target!(|data: &[u8]| {
    let _ = run(&mut Unstructured::new(data));
});
