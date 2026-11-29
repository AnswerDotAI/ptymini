r"""Asyncio PTY sessions, offset-tracked output rings, and named session registries.

`PtySession` wraps a Rust PTY reader thread (`ptymini._core.PtyCore`) and bounded byte `Ring` behind an asyncio API, scheduling change notifications on the running loop via `call_soon_threadsafe`. One session supports both streaming consumers (`attach`, which replays scrollback and yields live bytes) and offset-paged cursor consumers (`read_from` and `wait_change`). Import `ptymini.core` explicitly (`ptymini` does not re-export it at top level).

```python
import asyncio
from ptymini.core import PtySession

async with PtySession(["python3", "-i"]) as sess:
    sess.write(b"2 + 2\n")
    async for chunk in sess.attach():
        if b"4" in chunk: break
```

`PtySession` and `PtyRegistry` are async context managers that force-terminate their child processes on exit. Non-positive buffer sizes raise `ValueError`, PTY spawn or I/O failures raise `OSError`, signaling an exited child with `kill` raises `ProcessLookupError`, and deleting an unknown registry name raises `KeyError`.
"""
# - order: 1
# - title: Asyncio sessions

from __future__ import annotations

import asyncio, itertools, logging, os, shutil, signal, time
from collections.abc import AsyncIterator, Iterable
from pathlib import Path
from tempfile import mkdtemp
from ._core import PtyCore

log = logging.getLogger('ptymini')
DEFAULT_ARGV = [os.environ.get('SHELL') or 'bash', '-i']

__all__ = ['log', 'DEFAULT_ARGV', 'PtySession', 'Gap', 'Ring', 'PtyRegistry', 'cull_loop']


class PtySession:
    """Asyncio PTY session over a bounded `Ring` buffer.

    Use as an async context manager to force-terminate the child on exit. Multiple readers can call `attach` or `read_from` on the same session independently without advancing each other.
    """

    def __init__(self,
        argv:list[str],              # Command and arguments to spawn on the PTY
        cwd:str=None,                # Working directory for the child process
        env:dict=None,               # Child environment; None inherits this process's environment
        rows:int=24,                 # Initial terminal height in rows
        cols:int=80,                 # Initial terminal width in columns
        buffer_bytes:int=1_000_000,  # Maximum recent output bytes retained in the ring
        name:str=None,               # Optional handle assigned by `PtyRegistry`
    ):
        self.name = name
        self._loop = asyncio.get_running_loop()
        self._evt, self._eof_evt = asyncio.Event(), asyncio.Event()
        self.core = PtyCore(list(argv), cwd=cwd, env=env, rows=rows, cols=cols, buffer_bytes=buffer_bytes)
        self.core.set_callback(self._on_change)

    def _on_change(self): self._loop.call_soon_threadsafe(self._notify)

    def _notify(self):
        evt, self._evt = self._evt, asyncio.Event()
        evt.set()
        if not self.core.alive: self._eof_evt.set()

    async def attach(self,
        gaps:bool=False,       # Yield `Gap(n)` markers when output was trimmed before the stream read it?
        from_start:bool=True,  # Start at the oldest retained byte (replay); False starts at the live edge
    )->AsyncIterator[bytes | Gap]:
        """Stream session output as an async iterator, ending at EOF.

        Each call tracks its own offset in the ring. Stopping iteration leaves the session and other readers untouched.
        """
        off = self.core.start if from_start else self.core.end
        while True:
            alive = self.alive  # read before the ring: the reader marks the session dead only after its last append
            data, off, dropped = self.read_from(off)
            if dropped and gaps: yield Gap(dropped)
            if data: yield data
            elif not alive: return
            else: await self.wait_change(seen_end=off)

    def read_from(self,
        offset:int,              # Absolute byte offset to read from
        max_bytes_out:int=None,  # Max bytes to return; None returns all retained bytes from `offset`
    )->tuple[bytes, int, int]:   # `(data, next_offset, dropped_bytes)`
        "Read output starting at absolute `offset` without affecting other readers."
        return self.core.read_from(offset, max_bytes_out)

    async def wait_change(self,
        seen_end:int=None,   # Wake when `ring.end` passes this (None uses the value at call time)
        timeout:float=None,  # Max seconds to wait; None waits indefinitely
    )->bool:                 # True when new output or EOF arrived, False on timeout
        "Wait until the ring grows past `seen_end`, or EOF."
        if seen_end is None: seen_end = self.core.end
        deadline = None if timeout is None else time.monotonic() + timeout
        while self.alive and self.core.end == seen_end:
            t = None if deadline is None else max(0, deadline - time.monotonic())
            try: await asyncio.wait_for(self._evt.wait(), t)
            except asyncio.TimeoutError: return False
        return True

    def write(self,
        data:bytes,  # Raw bytes to write to the PTY input
    )->None:
        "Write raw bytes to the PTY input."
        self.core.write(data)

    def resize(self,
        rows:int,  # New terminal height in rows
        cols:int,  # New terminal width in columns
    )->None:
        "Resize the PTY window and notify the child process."
        self.core.resize(rows, cols)

    async def terminate(self,
        force:bool=False,  # Send `SIGKILL` if graceful signals do not stop the child?
    )->bool:               # True once the child process has exited
        "Send `SIGHUP`, `SIGCONT`, `SIGINT`, and `SIGTERM` in turn, escalating to `SIGKILL` when `force=True`."
        return await asyncio.to_thread(self.core.terminate, force)

    def kill(self,
        sig:int=signal.SIGTERM,  # Signal number to send to the child process
    )->None:
        "Send a signal directly to the child process."
        self.core.kill(sig)

    async def wait(self)->int:  # Exit code, or negative signal number if terminated by signal
        "Wait until the child exits and return its exit status."
        await self._eof_evt.wait()
        return self.exit_code

    def model(self)->dict:
        "Return a dict with `name`, `alive`, and `last_activity`."
        return dict(name=self.name, alive=self.alive, last_activity=self.last_activity)

    @property
    def ring(self)->PtyCore:
        "Ring view of the session (`read_from`, `start`, and `end`)."
        return self.core

    @property
    def alive(self)->bool:
        "True while the child process is still running."
        return self.core.alive

    @property
    def exit_code(self)->int | None:
        "Child exit code once exited (negative for terminating signal), or `None` while running."
        return self.core.exit_code

    @property
    def last_activity(self)->float:
        "Unix timestamp of the last read or write on the PTY."
        return self.core.last_activity

    @last_activity.setter
    def last_activity(self, v:float): self.core.last_activity = v

    async def __aenter__(self)->PtySession: return self
    async def __aexit__(self, *exc): await self.terminate(force=True)


class Gap(int):
    "Count of bytes lost to ring trimming between two yields of an `attach(gaps=True)` stream."


from ._core import Ring


class PtyRegistry:
    """Named-session registry with get-or-create semantics, shell setup injection, and idle culling.

    ```python
    async with PtyRegistry(argv=["/bin/bash"], cull_timeout=600) as reg:
        sess = await reg.create("shell-1")
        task = asyncio.create_task(cull_loop(reg, interval=60))
    ```
    """

    def __init__(self,
        argv:list[str]=None,  # Default spawn command; `create` calls may override it
        cull_timeout:float=0, # Seconds of inactivity before a session is eligible for culling (0 disables)
    ):
        self.argv = argv or DEFAULT_ARGV
        self.cull_timeout, self.terms = cull_timeout, {}

    def _next_name(self): return next(str(i) for i in itertools.count(1) if str(i) not in self.terms)

    async def create(self,
        name:str=None,           # Existing name returns that session; None auto-numbers starting at `"1"`
        argv:list[str]=None,     # Spawn command; uses the registry default if None
        cwd:str=None,            # Working directory for the child process
        env:dict=None,           # Replaces the inherited environment when provided
        appendenv:dict=None,     # Overlays keys onto the base environment
        rc:str=None,             # Shell setup script written to a private temp dir; substitutes `{rcfile}` and `{rcdir}` in `argv` and env values
        rows:int=24,             # Initial terminal height in rows
        cols:int=80,             # Initial terminal width in columns
    )->PtySession:               # Existing or newly spawned session
        """Return session `name` if it exists, or spawn and register a new one.

        When `rc` is given, it is written as `.zshrc` inside a private directory removed automatically when the session exits. Pass `--rcfile {rcfile}` for Bash or `ZDOTDIR={rcdir}` for Zsh.
        """
        if name and name in self.terms: return self.terms[name]
        name = name or self._next_name()
        argv = list(argv or self.argv)
        rcdir = None
        if rc is not None:
            rcdir = mkdtemp(prefix='ptymini-rc-')
            rcfile = str(Path(rcdir)/'.zshrc')  # one name serves bash (--rcfile {rcfile}) and zsh (ZDOTDIR={rcdir})
            Path(rcfile).write_text(rc)
            subst = lambda s: s.replace('{rcfile}', rcfile).replace('{rcdir}', rcdir)
            argv = [subst(a) for a in argv]
            if env: env = {k: subst(v) for k, v in env.items()}
            if appendenv: appendenv = {k: subst(v) for k, v in appendenv.items()}
        full_env = dict(os.environ if env is None else env) | (appendenv or {})  # `env` replaces the inherited environment; `appendenv` overlays the base
        try: t = PtySession(argv, cwd=cwd, env=full_env, rows=rows, cols=cols, name=name)
        except BaseException:
            if rcdir: shutil.rmtree(rcdir, ignore_errors=True)
            raise
        if rcdir: t.core.set_cleanup_dir(rcdir)
        self.terms[name] = t
        return t

    def get(self,
        name:str,  # Registered session name
    )->PtySession | None:
        "Return the session registered under `name`, or `None` if absent."
        return self.terms.get(name)

    def values(self)->Iterable[PtySession]:
        "Return active `PtySession` instances in the registry."
        return self.terms.values()

    async def delete(self,
        name:str,  # Registered session name to remove and terminate
    )->None:
        "Remove session `name` from the registry and force-terminate it."
        t = self.terms.pop(name)
        await t.terminate(force=True)

    def cull_ready(self)->list[str]:
        "Return names of sessions past `cull_timeout` seconds of inactivity (empty when culling is disabled)."
        if not self.cull_timeout: return []
        now = time.time()
        return [n for n, t in self.terms.items() if now - t.last_activity > self.cull_timeout]

    async def cull(self)->None:
        "Delete and force-terminate every session reported by `cull_ready`."
        for n in self.cull_ready():
            log.info('culling inactive session %s', n)
            await self.delete(n)

    async def shutdown(self)->None:
        "Force-terminate and remove every session in the registry."
        await asyncio.gather(*[self.delete(n) for n in list(self.terms)], return_exceptions=True)

    def __len__(self)->int: return len(self.terms)
    async def __aenter__(self)->PtyRegistry: return self
    async def __aexit__(self, *exc): await self.shutdown()


async def cull_loop(
    reg:PtyRegistry,     # Registry to sweep for inactive sessions
    interval:float=300,  # Seconds between sweeps
)->None:
    "Periodically call `reg.cull()` every `interval` seconds; run as a background asyncio task."
    while True:
        await asyncio.sleep(interval)
        await reg.cull()
