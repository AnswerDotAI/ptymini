r"""Synchronous, cursor-paged PTY sessions for scripts, kernel tools, and LLM agents.

`ptymini.bg` calls the Rust PTY core directly with the GIL released and requires no asyncio event loop. Sessions live in-process and end when the Python process exits. Import `ptymini.bg` explicitly (`ptymini` does not re-export it at top level).

```{python}
sid = start_bgterm("python3 -q")
res = write_stdin(sid, "print(6 * 7)\n", wait_ms=2000, until=r"42")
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
    def __init__(self, core, encoding, errors):
        self.core, self.encoding, self.errors, self.cursor = core, encoding, errors, 0

    def write(self, chars):
        data = chars if isinstance(chars, bytes) else chars.encode(self.encoding)
        try: self.core.write(data)
        except OSError as e: raise BgtermError('session PTY is no longer writable') from e

    def collect(self, wait_ms, pattern, settle_ms):
        core = self.core
        deadline = time.monotonic() + wait_ms / 1000
        if pattern is None:
            if wait_ms > 0: core.wait_change(self.cursor, wait_ms / 1000)
        else:
            while core.alive and time.monotonic() < deadline:
                data, seen, _ = core.read_from(self.cursor, None)
                if pattern.search(data.decode(self.encoding, self.errors)): break
                if not core.wait_change(seen, deadline - time.monotonic()): break
        if settle_ms:
            quiet = settle_ms / 1000
            while core.alive and (left := deadline + quiet - time.monotonic()) > 0:
                if not core.wait_change(None, min(quiet, left)): break

    def read(self, limit):
        core = self.core
        running = core.alive  # Sample before reading: a stopped child has already appended all its output.
        data, self.cursor, dropped = core.read_from(self.cursor, limit)
        n, start, end = len(data), core.start, core.end
        return PollResult(data.decode(self.encoding, self.errors), data, self.cursor-n, self.cursor,
            start, end, n, end-self.cursor, dropped, running, None if running else core.exit_code)

    def wait(self, timeout_ms): return self.core.wait(timeout=None if timeout_ms is None else max(timeout_ms, 0) / 1000)

    def signal(self, sig):
        try: self.core.kill(sig)
        except ProcessLookupError: pass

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
    if cmd is None: cmd = os.environ.get('SHELL', '/bin/sh')
    if isinstance(cmd, str): cmd = ['/bin/sh', '-c', cmd] if shell is None or shell else [cmd]
    env = dict(os.environ if env is None else env, TERM=term)
    core = PtyCore(list(cmd), cwd=cwd, env=env, cols=4096, buffer_bytes=max_buffer_bytes, cooked=False)
    session = _BgSession(core, encoding, errors)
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
    session = _lookup(sid)
    if max_output_bytes is not None and max_output_bytes < 0: raise ValueError('max_output_bytes must be >= 0')
    pattern = re.compile(until) if until is not None else None
    if chars: session.write(chars)
    if wait_ms or settle_ms: session.collect(wait_ms, pattern, settle_ms)
    return session.read(max_output_bytes)


def poll(
    sid:int,             # Session ID from `start_bgterm`
    wait_ms:int=0,       # Max ms to wait for output when none is unread (with `until`: for the match)
    max_output_bytes:int=DEFAULT_MAX_OUTPUT_BYTES,  # Page size cap on returned bytes; None returns everything unread
    until:str=None,      # Regex; return as soon as this call's accumulated unread text matches
    settle_ms:int=0,     # Keep collecting until output stops for this long (at most `settle_ms` past the deadline)
)->PollResult:
    "Wait for unread session output (or an `until` match, or settling), then return it without writing input."
    return write_stdin(sid, "", wait_ms, max_output_bytes, until, settle_ms)


def read(
    sid:int,  # Session ID from `start_bgterm`
    max_output_bytes:int=DEFAULT_MAX_OUTPUT_BYTES,  # Page size cap on returned bytes; None returns everything unread
)->PollResult:
    "Return unread session output immediately."
    return write_stdin(sid, max_output_bytes=max_output_bytes)


def wait(sid:int, timeout_ms:int=None)->int | None:
    "Wait up to `timeout_ms` (or indefinitely) for a session to exit; returns exit code (negative for signal) or `None` on timeout."
    return _lookup(sid).wait(timeout_ms)


"""## Lifecycle and cleanup"""


def list_sessions()->tuple[int, ...]:
    "List active in-process bgterm session IDs in ascending order."
    with _REGISTRY_LOCK: return tuple(sorted(_SESSIONS))


def terminate(sid:int)->None:
    "Send `SIGTERM` to the session child process (no-op if already exited)."
    _lookup(sid).signal(signal.SIGTERM)


def kill(sid:int)->None:
    "Send `SIGKILL` to the session child process (no-op if already exited)."
    _lookup(sid).signal(signal.SIGKILL)


def close_bgterm(
    sid:int,                # Session ID from `start_bgterm`
    terminate:bool=True,    # Ask the child to exit (`SIGTERM`, then `SIGKILL`) before closing?
    kill_after_ms:int=1000, # Ms to wait after each signal before escalating
)->None:
    "Close a session and remove it from the in-process registry (no-op if already closed)."
    with _REGISTRY_LOCK: session = _SESSIONS.pop(int(sid), None)
    if session is None or not terminate: return
    for sig in signal.SIGTERM, signal.SIGKILL:
        session.signal(sig)
        if session.wait(kill_after_ms) is not None: break


"""## Object wrapper and results"""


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


class Session:
    r"""Context-manager wrapper around the `sid`-based bgterm API.

    ```{python}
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
        return bool((session := _SESSIONS.get(self.sid)) and session.core.alive)

    @property
    def exit_code(self)->int | None:
        "Return the wrapped session's exit code (`None` while running or once closed)."
        if session := _SESSIONS.get(self.sid): return session.core.exit_code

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

    def wait(self, timeout_ms:int=None)->int | None:
        "Wait up to `timeout_ms` (or indefinitely) for this session to exit; returns exit code (negative for signal) or `None` on timeout."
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
        close_bgterm(self.sid, terminate, kill_after_ms)
