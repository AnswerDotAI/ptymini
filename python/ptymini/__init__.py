"""Asyncio pty sessions: spawn, write, multi-client attach with replay, and a named registry

Modules:

- `ptymini.core`: Asyncio PTY sessions, offset-tracked output rings, and named session registries.
- `ptymini.bg`: Synchronous, cursor-paged PTY sessions for scripts, kernel tools, and LLM agents."""

from ._core import __version__
