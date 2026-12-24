use ptymini::PtyCore;

#[test]
fn terminate_escalates_and_reaps_trapping_child() {
    let argv = vec!["sh".into(), "-c".into(), "trap '' HUP INT TERM; echo ready; sleep 30".into()];
    let pty = PtyCore::spawn(&argv, None, None, 24, 80, 65_536).unwrap();
    while !String::from_utf8_lossy(&pty.read_from(0, None).0).contains("ready") { assert!(pty.wait_change(None, Some(5.0))); }
    assert!(!pty.terminate(false));
    assert!(pty.alive());
    assert!(pty.terminate(true));
    assert!(!pty.alive() && pty.exit_code().is_some());
}
