r"""Synchronous, cursor-paged PTY sessions for scripts, kernel tools, and LLM agents.

`ptymini.bg` calls the Rust PTY core directly with the GIL released and requires no asyncio event loop. Sessions live in-process and end when the Python process exits. Import `ptymini.bg` explicitly (`ptymini` does not re-export it at top level).

```python
from ptymini.bg import close_bgterm, start_bgterm, write_stdin

sid = start_bgterm("python3 -q")
res = write_stdin(sid, "print(6 * 7)\n", wait_ms=500, until=r"42")
print(res.text)
close_bgterm(sid)
```

`write_stdin` and `poll` share three bounded wait parameters: `wait_ms` caps waiting for new output (or for an `until` regex match against unread text produced since the previous read), and `settle_ms` continues collecting until output pauses (up to `settle_ms` past the `wait_ms` deadline). Process exit ends any wait immediately. Unknown or unwritable sessions raise `BgtermError`, negative `max_output_bytes` or non-positive `max_buffer_bytes` raise `ValueError`, and PTY spawn failures raise `OSError`.
"""
# - order: 2
# - title: Background terminal sessions

from __future__ import annotations

__all__ = ['DEFAULT_MAX_BUFFER_BYTES', 'DEFAULT_MAX_OUTPUT_BYTES', 'Cmd', 'start_bgterm', 'write_stdin', 'poll', 'read',
           'wait', 'list_sessions', 'terminate', 'kill', 'close_bgterm', 'Session', 'PollResult', 'BgtermError']

import itertools, os, re, signal, threading, time
from fastcore.basics import BasicRepr, store_attr
from ._core import PtyCore

DEFAULT_MAX_BUFFER_BYTES = 1_000_000
DEFAULT_MAX_OUTPUT_BYTES = 65_536
Cmd = str | list[str]


class _BgSession:
    "Sync cursor facade over one Rust `PtyCore`."
    def __init__(self, s:PtyCore, encoding:str, errors:str):
        self.s, self.encoding, self.errors, self.cursor, self._closed = s, encoding, errors, 0, False

    @classmethod
    def start(cls, cmd:Cmd=None, cwd=None, env=None, shell=None, encoding='utf-8', errors='replace',
        max_buffer_bytes=DEFAULT_MAX_BUFFER_BYTES, term='dumb'):
        if cmd is None: cmd = os.environ.get('SHELL', '/bin/sh')
        if shell is None: shell = isinstance(cmd, str)
        if shell and isinstance(cmd, str): cmd = ['/bin/sh', '-c', cmd]
        elif isinstance(cmd, str): cmd = [cmd]
        env = dict(os.environ if env is None else env, TERM=term)
        return cls(PtyCore(list(cmd), cwd=cwd, env=env, buffer_bytes=max_buffer_bytes), encoding, errors)

    @property
    def running(self): return self.s.alive
    @property
    def exit_code(self): return self.s.exit_code

    def _read(self, max_output_bytes):
        if max_output_bytes is not None and max_output_bytes < 0: raise ValueError('max_output_bytes must be >= 0')
        r = self.s
        payload, end_offset, dropped = r.read_from(self.cursor, max_output_bytes)
        start_offset = end_offset - len(payload)
        self.cursor = end_offset
        return PollResult(payload.decode(self.encoding, errors=self.errors), payload, start_offset, end_offset,
            r.start, r.end, len(payload), max(0, r.end - end_offset), dropped, self.s.alive, self.s.exit_code)

    def _peek(self):
        payload, _, _ = self.s.read_from(self.cursor, None)
        return payload.decode(self.encoding, errors=self.errors)

    def read(self, max_output_bytes=DEFAULT_MAX_OUTPUT_BYTES): return self._read(max_output_bytes)

    def write_stdin(self, chars='', wait_ms=0, max_output_bytes=DEFAULT_MAX_OUTPUT_BYTES, until=None, settle_ms=0):
        if chars:
            data = chars if isinstance(chars, bytes) else chars.encode(self.encoding)
            try: self.s.write(data)
            except OSError as e: raise BgtermError('session PTY is no longer writable') from e
        s, deadline = self.s, time.monotonic() + wait_ms / 1000
        if until is not None:
            while not re.search(until, self._peek()) and time.monotonic() < deadline:
                seen = s.end
                s.wait_change(seen, max(0.0, deadline - time.monotonic()))
                if s.end == seen: break
        elif wait_ms > 0 and self.cursor >= s.end and s.alive: s.wait_change(self.cursor, wait_ms / 1000)
        if settle_ms:
            hard = deadline + settle_ms / 1000
            while time.monotonic() < hard:
                seen = s.end
                if not s.wait_change(seen, min(settle_ms / 1000, hard - time.monotonic())) or s.end == seen: break
        return self._read(max_output_bytes)

    def poll(self, wait_ms=0, max_output_bytes=DEFAULT_MAX_OUTPUT_BYTES, until=None, settle_ms=0):
        return self.write_stdin('', wait_ms, max_output_bytes, until, settle_ms)

    def wait(self, timeout_ms=None): return self.s.wait(timeout=None if timeout_ms is None else max(timeout_ms, 0) / 1000)

    def terminate(self):
        if self.running:
            try: self.s.kill(signal.SIGTERM)
            except ProcessLookupError: pass

    def kill(self):
        if self.running:
            try: self.s.kill(signal.SIGKILL)
            except ProcessLookupError: pass

    def close(self, terminate=True, kill_after_ms=1000):
        if self._closed: return
        self._closed = True
        if terminate and self.running:
            self.terminate()
            if self.wait(kill_after_ms) is None and self.running:
                self.kill()
                self.wait(kill_after_ms)

_REGISTRY_LOCK = threading.Lock()
_SESSIONS = {}
_NEXT_SID = itertools.count(1)


def _lookup(sid:int)->_BgSession:
    try: return _SESSIONS[int(sid)]
    except KeyError as e: raise BgtermError(f"unknown bgterm session id {sid!r}") from e


"""## Starting and driving sessions

`start_bgterm` spawns a child process and returns an integer session ID (`sid`). `write_stdin`, `poll`, and `read` advance the session cursor and return a `PollResult`.
"""


def start_bgterm(
    cmd:Cmd=None,          # Command argv, or a string command line; None spawns `$SHELL`
    cwd:str=None,          # Working directory for the child
    env:dict=None,         # Child environment; None inherits this process's; `term` replaces its `TERM`
    shell:bool=None,       # Run a string `cmd` via `/bin/sh -c`? None: yes when `cmd` is a string
    encoding:str='utf-8',  # Decoding for `PollResult.text`
    errors:str='replace',  # Decode error handling
    max_buffer_bytes:int=DEFAULT_MAX_BUFFER_BYTES,  # Ring bound: how much unread output is retained
    term:str='dumb',       # The child's `TERM`; `'dumb'` turns off colours and line editing in most programs
)->int:                    # Integer session ID for subsequent calls
    "Start a PTY-backed session and return its integer session ID."
    session = _BgSession.start(cmd, cwd, env, shell, encoding, errors, max_buffer_bytes, term)
    with _REGISTRY_LOCK:
        sid = next(_NEXT_SID)
        _SESSIONS[sid] = session
    return sid


def write_stdin(
    sid:int,             # Session ID from `start_bgterm`
    chars:str|bytes='',  # Input to write; str encodes with the session's encoding, bytes pass through
    wait_ms:int=0,       # Max ms to wait for output when none is unread (with `until`: for the match)
    max_output_bytes:int=DEFAULT_MAX_OUTPUT_BYTES,  # Page size cap on returned bytes; None returns everything unread
    until:str=None,      # Regex; return as soon as this call's accumulated unread text matches
    settle_ms:int=0,     # Keep collecting until output stops for this long (at most `settle_ms` past the deadline)
)->PollResult:
    "Write to a session PTY, wait as `poll` does, and return unread output."
    return _lookup(sid).write_stdin(chars, wait_ms, max_output_bytes, until, settle_ms)


def poll(
    sid:int,             # Session ID from `start_bgterm`
    wait_ms:int=0,       # Max ms to wait for output when none is unread (with `until`: for the match)
    max_output_bytes:int=DEFAULT_MAX_OUTPUT_BYTES,  # Page size cap on returned bytes; None returns everything unread
    until:str=None,      # Regex; return as soon as this call's accumulated unread text matches
    settle_ms:int=0,     # Keep collecting until output stops for this long (at most `settle_ms` past the deadline)
)->PollResult:
    "Wait for unread session output (or an `until` match, or settling), then return it without writing input."
    return _lookup(sid).poll(wait_ms, max_output_bytes, until, settle_ms)


def read(
    sid:int,  # Session ID from `start_bgterm`
    max_output_bytes:int=DEFAULT_MAX_OUTPUT_BYTES,  # Page size cap on returned bytes; None returns everything unread
)->PollResult:
    "Return unread session output immediately."
    return _lookup(sid).read(max_output_bytes)


def wait(
    sid:int,              # Session ID from `start_bgterm`
    timeout_ms:int=None,  # Max ms to wait; None waits indefinitely
)->int | None:            # Exit code (negative for signal), or `None` on timeout
    "Wait for a session to exit and return its exit code."
    return _lookup(sid).wait(timeout_ms)


"""## Lifecycle and cleanup"""


def list_sessions()->tuple[int, ...]:
    "List active in-process bgterm session IDs in ascending order."
    with _REGISTRY_LOCK: return tuple(sorted(_SESSIONS))


def terminate(
    sid:int,  # Session ID from `start_bgterm`
)->None:
    "Send `SIGTERM` to the session child process (no-op if already exited)."
    _lookup(sid).terminate()


def kill(
    sid:int,  # Session ID from `start_bgterm`
)->None:
    "Send `SIGKILL` to the session child process (no-op if already exited)."
    _lookup(sid).kill()


def close_bgterm(
    sid:int,                # Session ID from `start_bgterm`
    terminate:bool=True,    # Ask the child to exit (`SIGTERM`, then `SIGKILL`) before closing?
    kill_after_ms:int=1000, # Ms to wait after each signal before escalating
)->None:
    "Close a session and remove it from the in-process registry (no-op if already closed)."
    with _REGISTRY_LOCK: session = _SESSIONS.pop(int(sid), None)
    if session is None: return
    session.close(terminate, kill_after_ms)


"""## Object wrapper and results"""


class Session:
    r"""Context-manager wrapper around the `sid`-based bgterm API.

    ```python
    with Session.start(["/bin/sh"]) as sess:
        out = sess.write_stdin("echo ready\n", wait_ms=500, until="ready")
        assert out.running
    ```
    """

    def __init__(self,
        sid:int,                 # Session ID from `start_bgterm`
        close_on_exit:bool=True, # Close the session when a `with` block exits?
    ):
        self.sid = int(sid)
        self.close_on_exit = close_on_exit
        self._closed = False

    @classmethod
    def start(cls,
        cmd:Cmd=None,          # Command argv, or a string command line; None spawns `$SHELL`
        cwd:str=None,          # Working directory for the child
        env:dict=None,         # Child environment; None inherits this process's; `term` replaces its `TERM`
        shell:bool=None,       # Run a string `cmd` via `/bin/sh -c`? None: yes when `cmd` is a string
        encoding:str='utf-8',  # Decoding for `PollResult.text`
        errors:str='replace',  # Decode error handling
        max_buffer_bytes:int=DEFAULT_MAX_BUFFER_BYTES,  # Ring bound: how much unread output is retained
        close_on_exit:bool=True,  # Close the session when a `with` block exits?
        term:str='dumb',       # The child's `TERM`; `'dumb'` turns off colours and line editing in most programs
    )->Session:
        "Start a PTY-backed session and wrap it in `Session`."
        return cls(start_bgterm(cmd, cwd, env, shell, encoding, errors, max_buffer_bytes, term), close_on_exit)

    @classmethod
    def open(cls,
        sid:int,                  # Existing session ID to wrap
        close_on_exit:bool=False, # Close the session when a `with` block exits?
    )->Session:
        "Wrap an existing session ID (verifying it is registered)."
        _lookup(sid)
        return cls(sid, close_on_exit)

    def __enter__(self)->Session: return self

    def __exit__(self, exc_type, exc, tb):
        if self.close_on_exit: self.close()
        return False

    @property
    def running(self)->bool:
        "Return whether the wrapped session is still running (`False` once closed)."
        if self._closed: return False
        return _lookup(self.sid).running

    @property
    def exit_code(self)->int | None:
        "Return the wrapped session's exit code (`None` while running or once closed)."
        if self._closed: return None
        return _lookup(self.sid).exit_code

    def write_stdin(self,
        chars:str|bytes='',   # Input to write; str encodes with the session's encoding, bytes pass through
        wait_ms:int=0,        # Max ms to wait for output when none is unread (with `until`: for the match)
        max_output_bytes:int=DEFAULT_MAX_OUTPUT_BYTES,  # Page size cap on returned bytes; None returns everything unread
        until:str=None,       # Regex; return as soon as this call's accumulated unread text matches
        settle_ms:int=0,      # Keep collecting until output stops for this long (at most `settle_ms` past the deadline)
    )->PollResult:
        "Write to this session PTY, wait as `poll` does, and return unread output."
        return write_stdin(self.sid, chars, wait_ms, max_output_bytes, until, settle_ms)

    def poll(self,
        wait_ms:int=0,        # Max ms to wait for output when none is unread (with `until`: for the match)
        max_output_bytes:int=DEFAULT_MAX_OUTPUT_BYTES,  # Page size cap on returned bytes; None returns everything unread
        until:str=None,       # Regex; return as soon as this call's accumulated unread text matches
        settle_ms:int=0,      # Keep collecting until output stops for this long (at most `settle_ms` past the deadline)
    )->PollResult:
        "Wait for unread output from this session, then return it."
        return poll(self.sid, wait_ms, max_output_bytes, until, settle_ms)

    def read(self,
        max_output_bytes:int=DEFAULT_MAX_OUTPUT_BYTES,  # Page size cap on returned bytes; None returns everything unread
    )->PollResult:
        "Return unread output from this session immediately."
        return read(self.sid, max_output_bytes)

    def wait(self,
        timeout_ms:int=None,  # Max ms to wait; None waits indefinitely
    )->int | None:            # Exit code (negative for signal), or `None` on timeout
        "Wait for this session to exit and return its exit code."
        return wait(self.sid, timeout_ms)

    def terminate(self)->None:
        "Send `SIGTERM` to this session child process."
        terminate(self.sid)

    def kill(self)->None:
        "Send `SIGKILL` to this session child process."
        kill(self.sid)

    def close(self,
        terminate:bool=True,    # Ask the child to exit (`SIGTERM`, then `SIGKILL`) before closing?
        kill_after_ms:int=1000, # Ms to wait after each signal before escalating
    )->None:
        "Close this session and make repeated closes a no-op."
        if self._closed: return
        close_bgterm(self.sid, terminate, kill_after_ms)
        self._closed = True


class PollResult(BasicRepr):
    "Unread output, cursor offsets, drop counts, and process status returned by `write_stdin`, `poll`, or `read`."
    def __init__(self,
        text:str, # `data` decoded with the session's encoding
        data:bytes, # The unread bytes returned by this call
        start_offset:int, # Absolute offset of the first returned byte
        end_offset:int, # Absolute offset just past the last returned byte (the new cursor)
        buffer_start_offset:int, # Absolute offset of the oldest byte the ring retains
        buffer_end_offset:int, # Total bytes the session has ever output
        bytes_returned:int, # Length of `data`
        remaining_bytes:int, # Unread bytes still in the ring after this page
        dropped_bytes:int, # Unread bytes lost to ring trimming before this read
        running:bool, # Was the child still alive at read time?
        exit_code:int|None, # Exit code once dead (negative: terminating signal number)
    ): store_attr()

    @property
    def truncated(self)->bool:
        "True when output was paged (`remaining_bytes > 0`) or older unread bytes were dropped (`dropped_bytes > 0`)."
        return self.remaining_bytes > 0 or self.dropped_bytes > 0


class BgtermError(RuntimeError):
    "Raised when a bgterm session cannot be started, found, or controlled."
