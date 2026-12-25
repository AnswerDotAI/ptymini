
import re, sys, pytest

from ptymini.bg import Session, close_bgterm, list_sessions, poll, read, start_bgterm, write_stdin


def test_functional_write_stdin_collects_output_between_calls():
    cmd = [sys.executable, "-u", "-c", "import time; print('ready', flush=True); time.sleep(0.5); print('later', flush=True)"]
    sid = start_bgterm(cmd)
    try:
        assert sid in list_sessions()
        first = poll(sid, 2000)
        assert "ready" in first.text

        second = poll(sid, 2000)
        assert "later" in second.text
        assert second.dropped_bytes == 0
    finally: close_bgterm(sid)


def test_buffered_output_paging_and_overflow():
    cmd = [sys.executable, "-c", "import sys; sys.stdout.write('x' * 4096)"]
    with Session.start(cmd, max_buffer_bytes=2048) as sess:
        assert sess.wait(2000) == 0
        first = write_stdin(sess.sid, max_output_bytes=1024)
        second = read(sess.sid, max_output_bytes=None)
        assert first.bytes_returned == second.bytes_returned == 1024
        assert first.remaining_bytes == 1024 and second.remaining_bytes == 0
        assert first.dropped_bytes == 2048 and second.dropped_bytes == 0


def test_functional_session_accepts_input_and_returns_echoed_output():
    cmd = [
        sys.executable,
        "-u",
        "-c",
        "print('ready', flush=True)\n"
        "import sys\n"
        "for line in sys.stdin:\n"
        "    sys.stdout.write(f'ACK:{line}')\n"
        "    sys.stdout.flush()\n"]
    sid = start_bgterm(cmd)
    try:
        ready = poll(sid, 500)
        assert "ready" in ready.text
        with pytest.raises(ValueError): write_stdin(sid, "invalid\n", max_output_bytes=-1)
        with pytest.raises(re.error): write_stdin(sid, "badregex\n", until="[")
        reply = write_stdin(sid, "hello\n", 2000, until=r"(?m)^ACK:hello$")
        assert reply.text == "ACK:hello\n"
        big = "x" * 2000
        assert write_stdin(sid, big + "\n", 2000, until=r"(?m)^ACK:x{2000}$").text == f"ACK:{big}\n"
    finally: close_bgterm(sid)


def test_object_wrapper_delegates_to_sid_api(tmp_path):
    cmd = [sys.executable, "-u", "-c", "import os; print(os.getcwd(), os.environ['TERM'], 'ready', flush=True); input(); raise SystemExit(3)"]
    with Session.start(cmd, cwd=tmp_path) as sess:
        ready = sess.poll(500, until="ready")
        assert str(tmp_path.resolve()) in ready.text and "dumb" in ready.text
        assert sess.sid in list_sessions()
        assert sess.running
        sess.write_stdin("stop\n")
        assert sess.wait(3000) == 3
        other = Session.open(sess.sid)
    assert not other.running and other.exit_code is None
