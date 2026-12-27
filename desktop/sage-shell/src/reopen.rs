//! Hardened macOS single-instance IPC confined to a private `0700` runtime
//! directory (`$SAGE_HOME/run/shell-instance.sock` with exclusive `flock`)
//! instead of world-writable `/tmp`. Both client and listener verify peer UID
//! (`getpeereid`) and peer executable path (`LOCAL_PEERPID` + `proc_pidpath`).
use sha2::{Digest, Sha256};
use std::ffi::OsStr;
use std::fs::{DirBuilder, File, OpenOptions};
use std::io::{self, Read, Write};
use std::os::fd::AsRawFd;
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::{DirBuilderExt, FileTypeExt, MetadataExt, OpenOptionsExt, PermissionsExt};
use std::os::unix::net::{UnixListener, UnixStream};
use std::path::{Path, PathBuf};
use std::time::Duration;
use tauri::Manager;

const MAX_REOPEN_PAYLOAD_BYTES: u64 = 4096;
const MAX_UNIX_SUN_PATH_BYTES: usize = 96;

/// Keeps the exclusive macOS single-instance lock file and socket path alive
/// for the lifetime of the primary process.
pub struct InstanceGuard {
    _lock_file: File,
    socket_path: PathBuf,
}

impl Drop for InstanceGuard {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.socket_path);
    }
}

// The single-instance listener runs on a worker. Resolve the window on the
// main thread so a queued request cannot activate an already closed window.
pub fn focus_existing<R: tauri::Runtime>(app: &tauri::AppHandle<R>) {
    let handle = app.clone();
    let _ = app.run_on_main_thread(move || {
        let Some(window) = handle.get_window("main") else {
            return;
        };
        let Some(main) = objc2_foundation::MainThreadMarker::new() else {
            return;
        };
        let app = objc2_app_kit::NSApplication::sharedApplication(main);
        // Tao's set_focus checks isMiniaturized and can silently skip
        // activation while the Dock is restoring the window. Request app
        // activation independently, then order the same window front once.
        if !app.isActive() {
            // An executable relaunch has no cooperating foreground app to
            // yield activation. Match Tao's explicit focus request here:
            // NSApp.activate() can leave the original window behind it.
            #[allow(deprecated)]
            app.activateIgnoringOtherApps(true);
        }
        let _ = window.unminimize();
        let _ = window.show();
    });
}

fn current_euid() -> u32 {
    // SAFETY: geteuid takes no arguments and has no preconditions.
    unsafe { libc::geteuid() }
}

// A launcher can spell the same file as /tmp/... or /private/tmp/....
// Compare both processes using the kernel's paths, without re-resolving
// any caller-supplied symlinks or accepting a basename-only match.
fn kernel_executable(pid: u32) -> Option<PathBuf> {
    let mut buf = [0u8; libc::PROC_PIDPATHINFO_MAXSIZE as usize];
    // SAFETY: pass an initialized byte buffer and its exact capacity. The
    // reported length excludes the trailing NUL.
    let len = unsafe { libc::proc_pidpath(pid as _, buf.as_mut_ptr().cast(), buf.len() as _) };
    if len <= 0 || len as usize >= buf.len() || buf[0] != b'/' {
        return None;
    }
    Some(PathBuf::from(OsStr::from_bytes(&buf[..len as usize])))
}

fn verify_peer_stream(stream: &UnixStream, expected_executable: &Path) -> bool {
    let uid = current_euid();
    let (mut peer_uid, mut peer_gid) = (0, 0);
    // SAFETY: both output pointers are valid for the call on a live local socket.
    let rc = unsafe { libc::getpeereid(stream.as_raw_fd(), &mut peer_uid, &mut peer_gid) };
    if rc != 0 || peer_uid != uid {
        return false;
    }
    let Some(pid) = crate::control::local_peer_pid(stream) else {
        return false;
    };
    kernel_executable(pid).is_some_and(|peer| peer.as_os_str() == expected_executable.as_os_str())
}

fn private_socket_paths(sage_home: &Path) -> (PathBuf, PathBuf, PathBuf) {
    let run_dir = sage_home.join("run");
    let sock = run_dir.join("shell-instance.sock");
    let lock = run_dir.join("shell-instance.lock");
    if sock.as_os_str().as_bytes().len() <= MAX_UNIX_SUN_PATH_BYTES {
        return (run_dir, sock, lock);
    }
    // macOS sockaddr_un.sun_path is 104 bytes. For unusually deep SAGE_HOME
    // paths (e.g. temp fixtures), fall back to a per-UID 0700 subdir inside
    // the OS per-user temp dir ($TMPDIR, never world-writable /tmp/<name>).
    let mut hash = Sha256::new();
    hash.update(sage_home.as_os_str().as_bytes());
    let digest = hash.finalize();
    let tag: String = digest[..8].iter().map(|b| format!("{b:02x}")).collect();
    let fallback_dir = std::env::temp_dir().join(format!("sage-si-{}", current_euid()));
    let fallback_sock = fallback_dir.join(format!("{tag}.sock"));
    let fallback_lock = fallback_dir.join(format!("{tag}.lock"));
    (fallback_dir, fallback_sock, fallback_lock)
}

fn verify_private_dir(dir: &Path) -> io::Result<()> {
    let meta = dir.symlink_metadata()?;
    if meta.file_type().is_symlink()
        || !meta.is_dir()
        || meta.uid() != current_euid()
        || meta.permissions().mode() & 0o077 != 0
    {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "unsafe SAGE single-instance runtime directory",
        ));
    }
    Ok(())
}

fn ensure_private_dir(dir: &Path) -> io::Result<()> {
    if !dir.exists() {
        DirBuilder::new().recursive(true).mode(0o700).create(dir)?;
    }
    let meta = dir.symlink_metadata()?;
    if meta.file_type().is_symlink() || !meta.is_dir() || meta.uid() != current_euid() {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "unsafe SAGE single-instance runtime directory",
        ));
    }
    if meta.permissions().mode() & 0o077 != 0 {
        std::fs::set_permissions(dir, std::fs::Permissions::from_mode(0o700))?;
    }
    verify_private_dir(dir)
}

/// Attempts to hand off focus (and an optional validated route) to an existing
/// primary instance owned by the same user and executable.
pub fn try_handoff(sage_home: &Path, route: Option<&str>) -> bool {
    let Some(executable) = kernel_executable(std::process::id()) else {
        return false;
    };
    let (dir, sock, _) = private_socket_paths(sage_home);
    try_notify_at(&dir, &sock, &executable, route).unwrap_or(false)
}

fn try_notify_at(
    dir: &Path,
    socket_path: &Path,
    executable: &Path,
    route: Option<&str>,
) -> io::Result<bool> {
    verify_private_dir(dir)?;
    let meta = socket_path.symlink_metadata()?;
    if meta.file_type().is_symlink()
        || !meta.file_type().is_socket()
        || meta.uid() != current_euid()
        || meta.permissions().mode() & 0o077 != 0
    {
        return Ok(false);
    }
    let mut stream = UnixStream::connect(socket_path)?;
    let _ = stream.set_write_timeout(Some(Duration::from_millis(500)));
    let _ = stream.set_read_timeout(Some(Duration::from_millis(500)));
    if !verify_peer_stream(&stream, executable) {
        return Ok(false);
    }
    if let Some(route) = route {
        stream.write_all(route.as_bytes())?;
    }
    stream.flush()?;
    stream.shutdown(std::net::Shutdown::Write)?;
    // Wait for a 1-byte acknowledgement so this process stays alive while the
    // primary verifies getpeereid + LOCAL_PEERPID + proc_pidpath.
    let mut ack = [0u8; 1];
    Ok(stream.read_exact(&mut ack).is_ok() && ack == [1])
}

/// Acquires the exclusive per-profile lock and starts listening on the private
/// `0600` socket inside `$SAGE_HOME/run/`. Returns `Ok(None)` if another
/// primary already holds the lock (caller should hand off and exit).
pub fn acquire_and_listen(
    sage_home: &Path,
    on_reopen: impl Fn(Option<String>) + Send + 'static,
) -> io::Result<Option<InstanceGuard>> {
    let Some(executable) = kernel_executable(std::process::id()) else {
        return Err(io::Error::other(
            "could not resolve current executable path",
        ));
    };
    let (dir, socket_path, lock_path) = private_socket_paths(sage_home);
    ensure_private_dir(&dir)?;

    let lock_file = OpenOptions::new()
        .create(true)
        .truncate(false)
        .read(true)
        .write(true)
        .mode(0o600)
        .open(&lock_path)?;
    // SAFETY: lock_file owns a valid open fd for the non-blocking flock call.
    let rc = unsafe { libc::flock(lock_file.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) };
    if rc != 0 {
        let err = io::Error::last_os_error();
        if err.kind() == io::ErrorKind::WouldBlock {
            return Ok(None);
        }
        return Err(err);
    }

    if let Ok(meta) = socket_path.symlink_metadata() {
        if meta.file_type().is_symlink() {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "refusing symlink at SAGE single-instance socket path",
            ));
        }
        let _ = std::fs::remove_file(&socket_path);
    }

    let listener = UnixListener::bind(&socket_path)?;
    std::fs::set_permissions(&socket_path, std::fs::Permissions::from_mode(0o600))?;

    std::thread::spawn(move || {
        for incoming in listener.incoming() {
            let Ok(mut stream) = incoming else {
                continue;
            };
            let _ = stream.set_read_timeout(Some(Duration::from_millis(500)));
            let _ = stream.set_write_timeout(Some(Duration::from_millis(500)));
            if !verify_peer_stream(&stream, &executable) {
                continue;
            }
            let mut payload = Vec::new();
            let _ = (&stream)
                .take(MAX_REOPEN_PAYLOAD_BYTES)
                .read_to_end(&mut payload);
            let _ = stream.write_all(&[1]);
            let route = std::str::from_utf8(&payload)
                .ok()
                .map(str::trim)
                .filter(|value| !value.is_empty())
                .map(str::to_owned);
            on_reopen(route);
        }
    });

    Ok(Some(InstanceGuard {
        _lock_file: lock_file,
        socket_path,
    }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::fs::symlink;
    use std::sync::mpsc;

    fn temp_home(tag: &str) -> PathBuf {
        let nonce = getrandom::u64().unwrap();
        std::env::temp_dir().join(format!("sage-si-{tag}-{nonce:x}"))
    }

    #[test]
    fn private_socket_never_targets_shared_tmp_root() {
        let home = PathBuf::from("/Users/example/.sage");
        let (dir, sock, _) = private_socket_paths(&home);
        assert_eq!(dir, PathBuf::from("/Users/example/.sage/run"));
        assert_eq!(
            sock,
            PathBuf::from("/Users/example/.sage/run/shell-instance.sock")
        );
        assert!(!sock.starts_with("/tmp/"));
    }

    #[test]
    fn primary_listener_enforces_private_modes_and_forwards_verified_reopen() {
        let home = temp_home("loop");
        let (tx, rx) = mpsc::channel();
        let guard = acquire_and_listen(&home, move |route| {
            let _ = tx.send(route);
        })
        .expect("acquire primary instance")
        .expect("primary must win lock");

        // Second acquirer cannot steal the lock while primary holds it.
        assert!(
            acquire_and_listen(&home, |_| {})
                .expect("contended acquire")
                .is_none()
        );

        let (dir, sock, _) = private_socket_paths(&home);
        assert_eq!(
            dir.symlink_metadata().unwrap().permissions().mode() & 0o077,
            0
        );
        assert_eq!(
            sock.symlink_metadata().unwrap().permissions().mode() & 0o077,
            0
        );

        // Plain focus handoff (no route).
        assert!(try_handoff(&home, None));
        assert_eq!(rx.recv_timeout(Duration::from_secs(1)).unwrap(), None);

        // Deep-link route handoff.
        assert!(try_handoff(&home, Some("/tasks")));
        assert_eq!(
            rx.recv_timeout(Duration::from_secs(1)).unwrap(),
            Some("/tasks".into())
        );

        // Reject symlinked socket path and mismatched executable.
        let executable = kernel_executable(std::process::id()).unwrap();
        let link = sock.with_extension("link");
        symlink(&sock, &link).unwrap();
        assert!(!try_notify_at(&dir, &link, &executable, None).unwrap());
        let _ = std::fs::remove_file(&link);
        assert!(!try_notify_at(&dir, &sock, Path::new("/another/app"), None).unwrap());

        drop(guard);
        assert!(!sock.exists(), "socket removed when primary exits");
        let _ = std::fs::remove_dir_all(&home);
    }

    #[test]
    fn relaunch_via_directory_alias_reaches_the_existing_process() {
        const CHILD_HOME: &str = "SAGE_TEST_REOPEN_HOME";
        if let Ok(home) = std::env::var(CHILD_HOME) {
            assert!(try_handoff(Path::new(&home), Some("/network")));
            return;
        }

        let home = temp_home("alias");
        std::fs::create_dir_all(&home).unwrap();
        let (tx, rx) = mpsc::channel();
        let guard = acquire_and_listen(&home, move |route| {
            let _ = tx.send(route);
        })
        .unwrap()
        .unwrap();

        let executable = std::env::current_exe().unwrap();
        let alias = home.join("alias-dir");
        symlink(executable.parent().unwrap(), &alias).unwrap();
        let status = std::process::Command::new(alias.join(executable.file_name().unwrap()))
            .args([
                "--exact",
                "reopen::tests::relaunch_via_directory_alias_reaches_the_existing_process",
            ])
            .env(CHILD_HOME, &home)
            .status();
        assert!(status.unwrap().success());
        assert_eq!(
            rx.recv_timeout(Duration::from_secs(1)).unwrap(),
            Some("/network".into())
        );

        drop(guard);
        let _ = std::fs::remove_dir_all(&home);
    }
}
