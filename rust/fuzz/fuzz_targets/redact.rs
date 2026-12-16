//! Stream URL redaction. Tokens in the query string and userinfo must never
//! reach an error message or the UI, wherever the URL sits in the text and
//! whatever characters the token uses.
//!
//! URLs are built with the `url` crate, as reqwest serialises them. Secrets
//! carry `Z`-delimited markers; `Z` is stripped from every other part.
//! `redact_http_error` gets the URL reqwest quotes, as `http_failure` does.

#![no_main]

use arbitrary::{Arbitrary, Unstructured};
use cascadia_audio_win_mvp::fuzzing::{redact_http_error, redact_stream_url, redact_urls_in_text};
use libfuzzer_sys::fuzz_target;
use url::Url;

const MARKERS: [&str; 3] = ["ZQZ", "ZPZ", "ZUZ"];

fn clean(s: &str) -> String {
    s.replace('Z', "")
}

#[derive(Arbitrary, Debug)]
struct Parts<'a> {
    https: bool,
    host: u8,
    port: Option<u16>,
    username: Option<&'a str>,
    password: Option<&'a str>,
    path: &'a str,
    query: Option<(&'a str, &'a str)>,
}

fn build(parts: &Parts<'_>) -> Option<Url> {
    let hosts = [
        "radio.example",
        "127.0.0.1",
        "[::1]",
        "xn--bcher-kva.example",
    ];
    let scheme = if parts.https { "https" } else { "http" };
    let host = hosts[usize::from(parts.host) % hosts.len()];
    let mut url = Url::parse(&format!("{scheme}://{host}/")).ok()?;
    url.set_port(parts.port).ok()?;
    url.set_path(&clean(parts.path));
    if let Some(user) = parts.username {
        url.set_username(&format!("{}ZUZ", clean(user))).ok()?;
    }
    if let Some(password) = parts.password {
        url.set_password(Some(&format!("{}ZPZ", clean(password))))
            .ok()?;
    }
    if let Some((before, after)) = parts.query {
        url.set_query(Some(&format!("{}ZQZ{}", clean(before), clean(after))));
    }
    Some(url)
}

fn assert_clean(text: &str, context: &str) {
    for marker in MARKERS {
        assert!(
            !text.contains(marker),
            "{context} leaked {marker}: {text:?}"
        );
    }
}

#[derive(Arbitrary, Debug)]
struct Input<'a> {
    request: Parts<'a>,
    redirect: Option<Parts<'a>>,
    suffix: u8,
}

fn run(u: &mut Unstructured<'_>) -> arbitrary::Result<()> {
    let input = Input::arbitrary(u)?;
    let Some(request) = build(&input.request) else {
        return Ok(());
    };
    let request = request.as_str();

    assert_clean(&redact_stream_url(request), "redact_stream_url");

    // reqwest's Display: `<kind> for url (<url>)`, then our wrappers.
    let suffixes = [
        "",
        ": connection refused",
        ")",
        ", retrying",
        "; giving up",
        "\n",
    ];
    let suffix = suffixes[usize::from(input.suffix) % suffixes.len()];
    let quoted = format!("error sending request for url ({request}){suffix}");
    assert_clean(&redact_http_error(&quoted, request, None), "request URL");
    assert_clean(
        &redact_http_error(&quoted, request, Some(request)),
        "request URL quoted by reqwest",
    );

    // reqwest quotes the final URL, which after a redirect is not the one
    // requested.
    if let Some(redirect) = input.redirect.as_ref().and_then(build) {
        let quoted =
            format!("HTTP status client error (404 Not Found) for url ({redirect}){suffix}");
        assert_clean(
            &redact_http_error(&quoted, request, Some(redirect.as_str())),
            "redirect URL",
        );
    }

    // The general pass, with no URL to match whole, has to guess where a
    // URL ends. `)` and `'` are legal in some URL parts and also end a URL
    // in prose, so it is only held to URLs without them.
    if !request.contains([')', '\'']) {
        let prose = format!("stream failed: {request}: timed out");
        assert_clean(&redact_urls_in_text(&prose), "prose");
        let quoted = format!("error sending request for url ({request})");
        assert_clean(&redact_urls_in_text(&quoted), "quoted");
    }
    Ok(())
}

fuzz_target!(|data: &[u8]| {
    let _ = run(&mut Unstructured::new(data));
});
