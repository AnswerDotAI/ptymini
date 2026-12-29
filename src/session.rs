//! One pty process: reads land in a `Ring`, waiters wake on change, EOF reaps the exit status.
//!
//! The core is sync and runtime-free. A dedicated reader thread pulls bytes from the pty master into the ring under a mutex; a condvar serves blocking waiters (`wait_change`, `wait`), and an optional callback hook lets an async embedding (Python asyncio, a tokio adaptor) hear about changes without the core knowing anything about event loops.

use std::collections::HashMap;
use std::fs::File;
use std::io::{Read, Write};
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};
use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
use std::os::unix::process::{CommandExt, ExitStatusExt};
use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::sync::{Arc, Condvar, Mutex, MutexGuard};
use std::thread;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use std::{fs, io};

use tempfile::TempDir;

use crate::ring::Ring;

fn now() -> f64 { SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_secs_f64() }

struct State { ring: Ring, alive: bool, exit_code: Option<i32>, last_activity: f64 }

type Callback = Arc<dyn Fn() + Send + Sync>;

struct Inner { state: Mutex<State>, cond: Condvar, callback: Mutex<Option<Callback>>, master: File, pid: i32 }

impl Inner {
    fn state(&self) -> MutexGuard<'_, State> { self.state.lock().unwrap() }

    /// Change the state, then wake waiters and call the hook.
    fn update(&self, change: impl FnOnce(&mut State)) {
        change(&mut self.state());
        self.cond.notify_all();
        // Release the callback's lock before calling it. It may wait for the GIL, whose holder may be setting the callback.
        let cb = self.callback.lock().unwrap().clone();
        if let Some(cb) = cb { cb(); }
    }

    /// Append output to the ring until EOF, then reap `child` and delete its shell setup.
    fn read(&self, mut child: Child, rcdir: Option<TempDir>) {
        let mut buf = vec![0u8; 65536];
        loop {
            match (&self.master).read(&mut buf) {
                Ok(n) if n > 0 => self.update(|st| {
                    st.ring.append(&buf[..n]);
                    st.last_activity = now();
                }),
                Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
                _ => break, // 0 at EOF (macOS), EIO once the child is gone (Linux)
            }
        }
        let exit_code = child.wait().ok().map(|s| s.code().unwrap_or_else(|| -s.signal().unwrap_or(0)));
        self.update(|st| {
            st.alive = false;
            st.exit_code = exit_code;
        });
        drop(rcdir);
    }
}

fn check(result: libc::c_int) -> io::Result<()> { if result < 0 { Err(io::Error::last_os_error()) } else { Ok(()) } }

pub struct PtyCore { inner: Arc<Inner> }

/// Only explicit environment values and arguments expand `{rcdir}` and `{rcfile}`.
#[derive(Default)]
pub struct SpawnOptions<'a> {
    pub cwd: Option<&'a Path>,
    /// Replace the inherited environment when provided.
    pub env: Option<&'a HashMap<String, String>>,
    /// Overlay these variables on the inherited or replacement environment.
    pub appendenv: Option<&'a HashMap<String, String>>,
    /// Shell startup script for Bash's --rcfile or Zsh's ZDOTDIR.
    pub rc: Option<&'a str>,
}

impl SpawnOptions<'_> {
    fn command(self, argv: &[String]) -> io::Result<(Command, Option<TempDir>)> {
        let first = argv.first().ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "argv must not be empty"))?;
        let rcdir = if let Some(rc) = self.rc {
            let dir = tempfile::Builder::new().permissions(fs::Permissions::from_mode(0o700)).tempdir()?;
            fs::OpenOptions::new().write(true).create_new(true).mode(0o600).open(dir.path().join(".zshrc"))?.write_all(rc.as_bytes())?;
            Some(dir)
        } else { None };
        let subst = |s: &str| match &rcdir {
            None => s.to_owned(), Some(dir) => s.replace("{rcfile}", "{rcdir}/.zshrc").replace("{rcdir}", &dir.path().to_string_lossy())
        };
        let mut cmd = Command::new(subst(first));
        cmd.args(argv[1..].iter().map(|arg| subst(arg)));
        if let Some(c) = self.cwd { cmd.current_dir(c); }
        if self.env.is_some() { cmd.env_clear(); }
        for vars in [self.env, self.appendenv].into_iter().flatten() { for (key, value) in vars { cmd.env(key, subst(value)); } }
        Ok((cmd, rcdir))
    }
}

impl PtyCore {
    pub fn spawn(argv: &[String], cwd: Option<&Path>, env: Option<&HashMap<String, String>>, rows: u16, cols: u16, buffer_bytes: usize) -> io::Result<PtyCore> {
        Self::spawn_opts(argv, SpawnOptions { cwd, env, ..Default::default() }, rows, cols, buffer_bytes, true)
    }

    pub fn spawn_opts(argv: &[String], options: SpawnOptions<'_>, rows: u16, cols: u16, buffer_bytes: usize, cooked: bool) -> io::Result<PtyCore> {
        let (mut cmd, rcdir) = options.command(argv)?;
        let (master, slave) = openpty(rows, cols, cooked)?;
        cmd.stdin(Stdio::from(slave.try_clone()?));
        cmd.stdout(Stdio::from(slave.try_clone()?));
        cmd.stderr(Stdio::from(slave));
        unsafe { cmd.pre_exec(|| { check(libc::setsid())?; check(libc::ioctl(0, libc::TIOCSCTTY as _, 0)) }); }
        let child = cmd.spawn()?;
        drop(cmd); // close the parent's slave fds, so EOF can arrive on the master
        let inner = Arc::new(Inner { state: Mutex::new(State { ring: Ring::new(buffer_bytes), alive: true, exit_code: None, last_activity: now() }),
            cond: Condvar::new(), callback: Mutex::new(None), master, pid: child.id() as i32 });
        let reader = inner.clone();
        thread::Builder::new().name("ptymini-reader".into()).spawn(move || reader.read(child, rcdir))?;
        Ok(PtyCore { inner })
    }

    /// Replace the change hook, called (from the reader thread) after every ring append and once at EOF.
    pub fn set_callback(&self, cb: Callback) { *self.inner.callback.lock().unwrap() = Some(cb); }

    pub fn write(&self, data: &[u8]) -> io::Result<()> { self.inner.state().last_activity = now(); (&self.inner.master).write_all(data) }

    pub fn resize(&self, rows: u16, cols: u16) -> io::Result<()> {
        let ws = libc::winsize { ws_row: rows, ws_col: cols, ws_xpixel: 0, ws_ypixel: 0 };
        check(unsafe { libc::ioctl(self.inner.master.as_raw_fd(), libc::TIOCSWINSZ as _, &ws) })
    }

    /// Signal the child. ESRCH when it is already reaped, matching kill(2).
    pub fn kill(&self, sig: i32) -> io::Result<()> { self.signal(sig, false) }

    fn signal(&self, sig: i32, group: bool) -> io::Result<()> {
        let st = self.inner.state();
        if !st.alive { return Err(io::Error::from_raw_os_error(libc::ESRCH)); }
        let target = if group { -self.inner.pid } else { self.inner.pid };
        check(unsafe { libc::kill(target, sig) })
    }

    /// Escalate SIGHUP/SIGCONT/SIGINT/SIGTERM, then SIGKILL if `force`.
    /// Returns true only once EOF is observed and the child is reaped (`!alive()`).
    pub fn terminate(&self, force: bool) -> bool {
        let exits = |d| self.wait_while(Some(d), |st| st.alive).is_some();
        for sig in [libc::SIGHUP, libc::SIGCONT, libc::SIGINT, libc::SIGTERM] { let _ = self.kill(sig); if exits(Duration::from_millis(100)) { return true; } }
        // The child leads its own process group.
        if force { let _ = self.signal(libc::SIGKILL, true); }
        force && exits(Duration::from_millis(500))
    }

    /// Read output from absolute `offset`: `(data, new_offset, dropped, alive)` from one lock acquisition.
    pub fn read_from(&self, offset: u64, max_bytes_out: Option<usize>) -> (Vec<u8>, u64, u64, bool) {
        let st = self.inner.state();
        let (data, new_off, dropped) = st.ring.read_from(offset, max_bytes_out);
        (data, new_off, dropped, st.alive)
    }

    pub fn start(&self) -> u64 { self.inner.state().ring.start }
    pub fn end(&self) -> u64 { self.inner.state().ring.end }
    pub fn alive(&self) -> bool { self.inner.state().alive }
    pub fn exit_code(&self) -> Option<i32> { self.inner.state().exit_code }
    pub fn last_activity(&self) -> f64 { self.inner.state().last_activity }
    pub fn set_last_activity(&self, v: f64) { self.inner.state().last_activity = v; }

    /// Block while `waiting` holds for the state. None if it still holds after `timeout`.
    fn wait_while(&self, timeout: Option<Duration>, mut waiting: impl FnMut(&State) -> bool) -> Option<MutexGuard<'_, State>> {
        let Inner { state, cond, .. } = &*self.inner;
        let st = state.lock().unwrap();
        let Some(dur) = timeout else { return Some(cond.wait_while(st, |st| waiting(st)).unwrap()) };
        if dur.is_zero() { return (!waiting(&st)).then_some(st); }
        let (st, result) = cond.wait_timeout_while(st, dur, |st| waiting(st)).unwrap();
        (!result.timed_out()).then_some(st)
    }

    /// Block until `ring.end` passes `seen_end` (default: its value now) or EOF; false on timeout. The sync twin of the Python bridge's `wait_change`.
    pub fn wait_change(&self, mut seen_end: Option<u64>, timeout: Option<Duration>) -> bool {
        self.wait_while(timeout, |st| st.alive && st.ring.end <= *seen_end.get_or_insert(st.ring.end)).is_some()
    }

    /// Block until the pty dies or `timeout` elapses; the exit code (negative: terminating signal number), or None on timeout or when the child could not be reaped.
    pub fn wait(&self, timeout: Option<Duration>) -> Option<i32> { self.wait_while(timeout, |st| st.alive)?.exit_code }
}

fn openpty(rows: u16, cols: u16, cooked: bool) -> io::Result<(File, OwnedFd)> {
    let mut master: libc::c_int = 0;
    let mut slave: libc::c_int = 0;
    let mut ws = libc::winsize { ws_row: rows, ws_col: cols, ws_xpixel: 0, ws_ypixel: 0 };
    check(unsafe { libc::openpty(&mut master, &mut slave, std::ptr::null_mut(), std::ptr::null_mut(), &mut ws) })?;
    let (master, slave) = unsafe { (File::from_raw_fd(master), OwnedFd::from_raw_fd(slave)) };
    if !cooked { set_uncooked(slave.as_raw_fd())?; }
    Ok((master, slave))
}

fn set_uncooked(fd: libc::c_int) -> io::Result<()> {
    let mut t: libc::termios = unsafe { std::mem::zeroed() };
    check(unsafe { libc::tcgetattr(fd, &mut t) })?;
    t.c_lflag &= !(libc::ECHO | libc::ICANON);
    t.c_iflag &= !(libc::IMAXBEL | libc::IXON);
    t.c_oflag &= !libc::ONLCR;
    t.c_cc[libc::VMIN] = 1;
    t.c_cc[libc::VTIME] = 0;
    check(unsafe { libc::tcsetattr(fd, libc::TCSANOW, &t) })
}
