use ptymini::{PtyCore, SpawnOptions, Utf8Decoder};
use std::time::Duration;

#[test]
fn terminate_escalates_and_reaps_trapping_child() {
    let argv = vec!["sh".into(), "-c".into(), "trap '' HUP INT TERM; echo ready; sleep 30".into()];
    let pty = PtyCore::spawn(&argv, SpawnOptions::default()).unwrap();
    loop {
        let (b, end, _, alive) = pty.read_from(0, None);
        if String::from_utf8_lossy(&b).contains("ready") { break; }
        assert!(alive && pty.wait_change(Some(end), Some(Duration::from_secs(5))));
    }
    assert!(!pty.terminate(false));
    assert!(pty.alive());
    assert!(pty.terminate(true));
    assert!(!pty.alive() && pty.exit_code().is_some());
}

#[test]
fn read_from_paging_overflow_alive_and_wait_change() {
    let argv = vec!["sh".into(), "-c".into(), "printf abcdef; read _; printf ghij".into()];
    let pty = PtyCore::spawn(&argv, SpawnOptions { buffer_bytes: 8, cooked: false, ..Default::default() }).unwrap();
    assert!(pty.wait_change(Some(5), Some(Duration::from_secs(5))));
    assert_eq!(pty.read_from(0, None), (b"abcdef".to_vec(), 6, 0, true));
    assert_eq!(pty.read_from(99, None), (vec![], 99, 0, true));
    assert!(!pty.wait_change(Some(99), Some(Duration::from_millis(40))));
    assert!(!pty.wait_change(None, Some(Duration::from_millis(20))));
    pty.write(b"\n").unwrap();
    assert_eq!(pty.wait(Some(Duration::from_secs(5))), Some(0));
    assert_eq!((pty.start(), pty.end()), (2, 10));
    assert_eq!(pty.read_from(0, None), (b"cdefghij".to_vec(), 10, 2, false));
    assert_eq!(pty.read_from(2, Some(3)), (b"cde".to_vec(), 5, 0, false));
    assert_eq!(pty.read_from(5, None), (b"fghij".to_vec(), 10, 0, false));
    assert_eq!(pty.read_from(10, None), (vec![], 10, 0, false));
}

#[test]
fn utf8_decoder_handles_splits_invalid_and_flush() {
    let mut d = Utf8Decoder::new();
    for (chunk, want) in [
        (&b"a\xc3"[..], "a"), (b"\xa9\xe2", "é"), (b"\x82", ""), (b"\xac\xf0\x9f", "€"), (b"\xa6\x80", "🦀"), (b"\x80x\xff\xe2\x82", "\u{FFFD}x\u{FFFD}"),
        (b"\xac\xe2\x82", "€"), (b"!", "\u{FFFD}!"), (b"hi\xc3", "hi"),
    ] { assert_eq!(d.push(chunk), want); }
    assert_eq!((d.flush(), d.flush(), d.push(b"\xa9ok")), ("\u{FFFD}".into(), "".into(), "\u{FFFD}ok".into()));
}
