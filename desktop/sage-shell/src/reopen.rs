//! Hardened single-instance IPC without world-writable `/tmp` sockets or
//! D-Bus (`zbus`):
//! - Unix (macOS & Linux): private `0700` runtime directory
//!   (`$SAGE_HOME/run/shell-instance.sock` with exclusive `flock`), peer UID
//!   and peer executable path verification (`getpeereid` + `LOCAL_PEERPID`/
//!   `proc_pidpath` on macOS; `SO_PEERCRED` + `/proc/<pid>/exe` on Linux).
//! - Windows: session-local `Local\sage-shell-instance-<hash>` named mutex
//!   plus a local-only named pipe (`PIPE_REJECT_REMOTE_CLIENTS |
//!   FILE_FLAG_FIRST_PIPE_INSTANCE`) with anonymous impersonation flags.

#[cfg(unix)]
mod imp {
    use sha2::{Digest, Sha256};
    #[cfg(target_os = "macos")]
    use std::ffi::OsStr;
    use std::ffi::{c_int, c_void};
    use std::fs::{DirBuilder, File, OpenOptions};
    use std::io::{self, Read, Write};
    use std::os::fd::AsRawFd;
    use std::os::unix::ffi::OsStrExt;
    use std::os::unix::fs::{
        DirBuilderExt, FileTypeExt, MetadataExt, OpenOptionsExt, PermissionsExt,
    };
    use std::os::unix::net::{UnixListener, UnixStream};
    use std::path::{Path, PathBuf};
    use std::time::Duration;

    const MAX_REOPEN_PAYLOAD_BYTES: u64 = 4096;
    const MAX_UNIX_SUN_PATH_BYTES: usize = 96;
    const LOCK_EX: c_int = 2;
    const LOCK_NB: c_int = 4;

    #[cfg(target_os = "macos")]
    const SOL_LOCAL: c_int = 0;
    #[cfg(target_os = "macos")]
    const LOCAL_PEERPID: c_int = 0x002;
    #[cfg(target_os = "macos")]
    const PROC_PIDPATHINFO_MAXSIZE: usize = 4096;

    #[cfg(target_os = "linux")]
    const SOL_SOCKET: c_int = 1;
    #[cfg(target_os = "linux")]
    const SO_PEERCRED: c_int = 17;

    #[cfg(target_os = "macos")]
    const LOCK_O_NOFOLLOW: i32 = 0x0100;
    #[cfg(all(target_os = "linux", any(target_arch = "aarch64", target_arch = "arm")))]
    const LOCK_O_NOFOLLOW: i32 = 0x8000;
    #[cfg(all(
        target_os = "linux",
        not(any(target_arch = "aarch64", target_arch = "arm"))
    ))]
    const LOCK_O_NOFOLLOW: i32 = 0x20000;

    unsafe extern "C" {
        fn geteuid() -> u32;
        fn flock(fd: c_int, operation: c_int) -> c_int;
        #[cfg(any(target_os = "macos", target_os = "linux"))]
        fn getsockopt(
            socket: c_int,
            level: c_int,
            option_name: c_int,
            option_value: *mut c_void,
            option_len: *mut u32,
        ) -> c_int;
        #[cfg(target_os = "macos")]
        fn getpeereid(fildes: c_int, euid: *mut u32, egid: *mut u32) -> c_int;
        #[cfg(target_os = "macos")]
        fn proc_pidpath(pid: c_int, buffer: *mut c_void, buffersize: u32) -> c_int;
    }

    pub struct InstanceGuard {
        _lock_file: File,
        socket_path: PathBuf,
    }

    impl Drop for InstanceGuard {
        fn drop(&mut self) {
            let _ = std::fs::remove_file(&self.socket_path);
        }
    }

    fn current_euid() -> u32 {
        // SAFETY: geteuid takes no arguments and has no preconditions.
        unsafe { geteuid() }
    }

    #[cfg(target_os = "macos")]
    fn local_peer_pid(stream: &UnixStream) -> Option<u32> {
        let mut pid: i32 = 0;
        let size = std::mem::size_of_val(&pid) as u32;
        let mut len = size;
        // SAFETY: stream owns a live Unix socket fd and pid/len match LOCAL_PEERPID.
        let rc = unsafe {
            getsockopt(
                stream.as_raw_fd(),
                SOL_LOCAL,
                LOCAL_PEERPID,
                std::ptr::addr_of_mut!(pid).cast(),
                &mut len,
            )
        };
        (rc == 0 && len == size && pid > 0).then_some(pid as u32)
    }

    #[cfg(target_os = "macos")]
    pub fn current_executable() -> Option<PathBuf> {
        kernel_executable(std::process::id())
    }

    #[cfg(target_os = "macos")]
    fn kernel_executable(pid: u32) -> Option<PathBuf> {
        let mut buf = [0u8; PROC_PIDPATHINFO_MAXSIZE];
        // SAFETY: buf is an initialized writable byte buffer with its exact capacity.
        let len = unsafe { proc_pidpath(pid as c_int, buf.as_mut_ptr().cast(), buf.len() as u32) };
        if len <= 0 || len as usize >= buf.len() || buf[0] != b'/' {
            return None;
        }
        Some(PathBuf::from(OsStr::from_bytes(&buf[..len as usize])))
    }

    #[cfg(target_os = "linux")]
    fn kernel_executable(pid: u32) -> Option<PathBuf> {
        std::fs::read_link(format!("/proc/{pid}/exe")).ok()
    }

    #[cfg(all(unix, not(any(target_os = "macos", target_os = "linux"))))]
    fn kernel_executable(_pid: u32) -> Option<PathBuf> {
        None
    }

    #[cfg(target_os = "macos")]
    fn verify_peer_stream(stream: &UnixStream, expected_executable: &Path) -> bool {
        let uid = current_euid();
        let (mut peer_uid, mut peer_gid) = (0u32, 0u32);
        // SAFETY: peer_uid and peer_gid are valid writable pointers on a live fd.
        let rc = unsafe { getpeereid(stream.as_raw_fd(), &mut peer_uid, &mut peer_gid) };
        if rc != 0 || peer_uid != uid {
            return false;
        }
        let Some(pid) = local_peer_pid(stream) else {
            return false;
        };
        kernel_executable(pid)
            .is_some_and(|peer| peer.as_os_str() == expected_executable.as_os_str())
    }

    #[cfg(target_os = "linux")]
    fn verify_peer_stream(stream: &UnixStream, expected_executable: &Path) -> bool {
        #[repr(C)]
        struct UCred {
            pid: i32,
            uid: u32,
            gid: u32,
        }
        let mut cred = UCred {
            pid: 0,
            uid: 0,
            gid: 0,
        };
        let mut len = std::mem::size_of::<UCred>() as u32;
        // SAFETY: stream owns a live Unix socket fd and cred/len match Linux SO_PEERCRED.
        let rc = unsafe {
            getsockopt(
                stream.as_raw_fd(),
                SOL_SOCKET,
                SO_PEERCRED,
                std::ptr::addr_of_mut!(cred).cast::<c_void>(),
                &mut len,
            )
        };
        if rc != 0
            || len as usize != std::mem::size_of::<UCred>()
            || cred.uid != current_euid()
            || cred.pid <= 0
        {
            return false;
        }
        kernel_executable(cred.pid as u32)
            .is_some_and(|peer| peer.as_os_str() == expected_executable.as_os_str())
    }

    #[cfg(all(unix, not(any(target_os = "macos", target_os = "linux"))))]
    fn verify_peer_stream(_stream: &UnixStream, _expected_executable: &Path) -> bool {
        false
    }

    fn private_socket_paths(sage_home: &Path) -> (PathBuf, PathBuf, PathBuf) {
        let run_dir = sage_home.join("run");
        let sock = run_dir.join("shell-instance.sock");
        let lock = run_dir.join("shell-instance.lock");
        if sock.as_os_str().as_bytes().len() <= MAX_UNIX_SUN_PATH_BYTES {
            return (run_dir, sock, lock);
        }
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
        let mut ack = [0u8; 1];
        Ok(stream.read_exact(&mut ack).is_ok() && ack == [1])
    }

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

        if let Ok(meta) = lock_path.symlink_metadata()
            && (meta.file_type().is_symlink() || !meta.is_file() || meta.uid() != current_euid())
        {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "refusing unsafe SAGE single-instance lockfile path",
            ));
        }
        let mut lock_options = OpenOptions::new();
        lock_options
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .mode(0o600);
        #[cfg(any(target_os = "macos", target_os = "linux"))]
        lock_options.custom_flags(LOCK_O_NOFOLLOW);
        let lock_file = lock_options.open(&lock_path)?;
        let lock_meta = lock_file.metadata()?;
        if !lock_meta.is_file() || lock_meta.uid() != current_euid() {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "unsafe SAGE single-instance lockfile",
            ));
        }
        // SAFETY: lock_file owns a valid open fd for the non-blocking flock call.
        let rc = unsafe { flock(lock_file.as_raw_fd(), LOCK_EX | LOCK_NB) };
        if rc != 0 {
            let err = io::Error::last_os_error();
            if err.kind() == io::ErrorKind::WouldBlock {
                return Ok(None);
            }
            return Err(err);
        }

        if let Ok(meta) = socket_path.symlink_metadata() {
            if meta.file_type().is_symlink()
                || !meta.file_type().is_socket()
                || meta.uid() != current_euid()
            {
                return Err(io::Error::new(
                    io::ErrorKind::PermissionDenied,
                    "refusing unsafe SAGE single-instance socket path",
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
        use std::sync::mpsc;

        #[test]
        fn private_socket_never_targets_shared_tmp_root() {
            let home = PathBuf::from("/Users/example/.sage");
            let (dir, sock, lock) = private_socket_paths(&home);
            assert_eq!(dir, home.join("run"));
            assert_eq!(sock, home.join("run").join("shell-instance.sock"));
            assert_eq!(lock, home.join("run").join("shell-instance.lock"));
        }

        #[test]
        fn primary_listener_enforces_private_modes_and_forwards_verified_reopen() {
            let root = std::env::temp_dir().join(format!("sage-reopen-{}", std::process::id()));
            let _ = std::fs::remove_dir_all(&root);
            std::fs::create_dir_all(&root).unwrap();

            let (tx, rx) = mpsc::channel();
            let guard = acquire_and_listen(&root, move |route| {
                let _ = tx.send(route);
            })
            .unwrap()
            .expect("primary acquires exclusive lock");

            let (dir, sock, _) = private_socket_paths(&root);
            assert_eq!(
                dir.symlink_metadata().unwrap().permissions().mode() & 0o077,
                0
            );
            assert_eq!(
                sock.symlink_metadata().unwrap().permissions().mode() & 0o077,
                0
            );
            assert!(acquire_and_listen(&root, |_| {}).unwrap().is_none());
            assert!(try_handoff(&root, Some("/tasks")));
            assert_eq!(
                rx.recv_timeout(Duration::from_secs(1)).unwrap(),
                Some("/tasks".into())
            );

            drop(guard);
            let _ = std::fs::remove_dir_all(&root);
        }
        #[test]
        fn relaunch_via_directory_alias_reaches_the_existing_process() {
            const CHILD_HOME: &str = "SAGE_TEST_REOPEN_HOME";
            if let Ok(home) = std::env::var(CHILD_HOME) {
                assert!(try_handoff(Path::new(&home), Some("/network")));
                return;
            }

            let root =
                std::env::temp_dir().join(format!("sage-reopen-alias-{}", std::process::id()));
            let _ = std::fs::remove_dir_all(&root);
            std::fs::create_dir_all(&root).unwrap();

            let (tx, rx) = mpsc::channel();
            let guard = acquire_and_listen(&root, move |route| {
                let _ = tx.send(route);
            })
            .unwrap()
            .unwrap();

            let executable = std::env::current_exe().unwrap();
            let alias = root.join("alias-dir");
            std::os::unix::fs::symlink(executable.parent().unwrap(), &alias).unwrap();
            let status = std::process::Command::new(alias.join(executable.file_name().unwrap()))
                .args([
                    "--exact",
                    "reopen::imp::tests::relaunch_via_directory_alias_reaches_the_existing_process",
                ])
                .env(CHILD_HOME, &root)
                .status();
            assert!(status.unwrap().success());
            assert_eq!(
                rx.recv_timeout(Duration::from_secs(1)).unwrap(),
                Some("/network".into())
            );

            drop(guard);
            let _ = std::fs::remove_dir_all(&root);
        }
    }
}

#[cfg(windows)]
mod imp {
    use sha2::{Digest, Sha256};
    use std::io;
    use std::os::windows::io::{AsRawHandle, FromRawHandle, OwnedHandle};
    use std::path::Path;
    use windows_sys::Win32::Foundation::{
        ERROR_ALREADY_EXISTS, ERROR_PIPE_CONNECTED, GENERIC_READ, GENERIC_WRITE, GetLastError,
        INVALID_HANDLE_VALUE,
    };
    use windows_sys::Win32::Storage::FileSystem::{
        CreateFileW, FILE_FLAG_FIRST_PIPE_INSTANCE, FlushFileBuffers, OPEN_EXISTING,
        PIPE_ACCESS_DUPLEX, ReadFile, SECURITY_ANONYMOUS, SECURITY_SQOS_PRESENT, WriteFile,
    };
    use windows_sys::Win32::System::Pipes::{
        ConnectNamedPipe, CreateNamedPipeW, DisconnectNamedPipe, PIPE_READMODE_BYTE,
        PIPE_REJECT_REMOTE_CLIENTS, PIPE_TYPE_BYTE, PIPE_WAIT,
    };
    use windows_sys::Win32::System::Threading::CreateMutexW;

    const MAX_REOPEN_PAYLOAD_BYTES: usize = 4096;

    pub struct InstanceGuard {
        _mutex: OwnedHandle,
    }

    fn profile_tag(sid: &str, sage_home: &Path) -> String {
        let mut hash = Sha256::new();
        hash.update(sid.as_bytes());
        hash.update([0]);
        hash.update(sage_home.to_string_lossy().to_ascii_lowercase().as_bytes());
        let digest = hash.finalize();
        digest[..8].iter().map(|b| format!("{b:02x}")).collect()
    }

    fn to_wide(s: &str) -> Vec<u16> {
        s.encode_utf16().chain(std::iter::once(0)).collect()
    }

    fn pipe_name(sid: &str, sage_home: &Path) -> String {
        format!(
            r"\\.\pipe\sage-shell-reopen-{}",
            profile_tag(sid, sage_home)
        )
    }

    fn mutex_name(sid: &str, sage_home: &Path) -> String {
        format!(r"Local\sage-shell-instance-{}", profile_tag(sid, sage_home))
    }

    pub fn try_handoff(sage_home: &Path, route: Option<&str>) -> bool {
        let Ok(sid) = crate::control::current_user_sid() else {
            return false;
        };
        let wide = to_wide(&pipe_name(&sid, sage_home));
        // SAFETY: wide is NUL-terminated; CreateFileW returns INVALID_HANDLE_VALUE on error.
        let raw = unsafe {
            CreateFileW(
                wide.as_ptr(),
                GENERIC_READ | GENERIC_WRITE,
                0,
                std::ptr::null(),
                OPEN_EXISTING,
                SECURITY_SQOS_PRESENT | SECURITY_ANONYMOUS,
                std::ptr::null_mut(),
            )
        };
        if raw == INVALID_HANDLE_VALUE {
            return false;
        }
        // SAFETY: raw is a valid newly opened handle.
        let handle = unsafe { OwnedHandle::from_raw_handle(raw) };
        if crate::control::verify_windows_pipe_owner(&handle, &sid).is_err() {
            return false;
        }
        let payload = format!("{}\n", route.unwrap_or(""));
        let bytes = &payload.as_bytes()[..payload.len().min(MAX_REOPEN_PAYLOAD_BYTES)];
        let mut written: u32 = 0;
        // SAFETY: handle is valid and bytes slice lives across WriteFile.
        let ok = unsafe {
            WriteFile(
                handle.as_raw_handle(),
                bytes.as_ptr(),
                bytes.len() as u32,
                &mut written,
                std::ptr::null_mut(),
            )
        };
        if ok == 0 {
            return false;
        }
        let mut ack = [0u8; 1];
        let mut read_len: u32 = 0;
        // SAFETY: handle is valid and ack buffer lives across ReadFile.
        let ok = unsafe {
            ReadFile(
                handle.as_raw_handle(),
                ack.as_mut_ptr(),
                1,
                &mut read_len,
                std::ptr::null_mut(),
            )
        };
        ok != 0 && read_len == 1 && ack == [1]
    }

    pub fn acquire_and_listen(
        sage_home: &Path,
        on_reopen: impl Fn(Option<String>) + Send + 'static,
    ) -> io::Result<Option<InstanceGuard>> {
        let sid = crate::control::current_user_sid()
            .map_err(|err| io::Error::new(io::ErrorKind::PermissionDenied, err))?;
        let wide_mutex = to_wide(&mutex_name(&sid, sage_home));
        // SAFETY: wide_mutex is NUL-terminated.
        let raw_mutex = unsafe { CreateMutexW(std::ptr::null(), 0, wide_mutex.as_ptr()) };
        if raw_mutex.is_null() {
            return Err(io::Error::last_os_error());
        }
        // SAFETY: raw_mutex is a valid newly returned mutex handle.
        let mutex = unsafe { OwnedHandle::from_raw_handle(raw_mutex) };
        // SAFETY: GetLastError has no preconditions.
        if unsafe { GetLastError() } == ERROR_ALREADY_EXISTS {
            return Ok(None);
        }

        let wide_pipe = to_wide(&pipe_name(&sid, sage_home));
        // SAFETY: wide_pipe is NUL-terminated; local-only first-instance named pipe.
        let raw_pipe = unsafe {
            CreateNamedPipeW(
                wide_pipe.as_ptr(),
                PIPE_ACCESS_DUPLEX | FILE_FLAG_FIRST_PIPE_INSTANCE,
                PIPE_TYPE_BYTE | PIPE_READMODE_BYTE | PIPE_WAIT | PIPE_REJECT_REMOTE_CLIENTS,
                1,
                MAX_REOPEN_PAYLOAD_BYTES as u32,
                MAX_REOPEN_PAYLOAD_BYTES as u32,
                500,
                std::ptr::null(),
            )
        };
        if raw_pipe == INVALID_HANDLE_VALUE {
            return Err(io::Error::last_os_error());
        }
        // SAFETY: raw_pipe is a valid newly created named-pipe handle.
        let pipe = unsafe { OwnedHandle::from_raw_handle(raw_pipe) };

        std::thread::spawn(move || {
            let mut buf = [0u8; MAX_REOPEN_PAYLOAD_BYTES];
            loop {
                // SAFETY: pipe owns a valid named-pipe server handle.
                let connected =
                    unsafe { ConnectNamedPipe(pipe.as_raw_handle(), std::ptr::null_mut()) };
                if connected == 0 && unsafe { GetLastError() } != ERROR_PIPE_CONNECTED {
                    continue;
                }
                let mut read_len: u32 = 0;
                // SAFETY: pipe is connected and buf is writable for buf.len() bytes.
                let ok = unsafe {
                    ReadFile(
                        pipe.as_raw_handle(),
                        buf.as_mut_ptr(),
                        buf.len() as u32,
                        &mut read_len,
                        std::ptr::null_mut(),
                    )
                };
                if ok != 0 {
                    let ack = [1u8; 1];
                    let mut written: u32 = 0;
                    let _ = unsafe {
                        WriteFile(
                            pipe.as_raw_handle(),
                            ack.as_ptr(),
                            1,
                            &mut written,
                            std::ptr::null_mut(),
                        )
                    };
                    let _ = unsafe { FlushFileBuffers(pipe.as_raw_handle()) };
                    let route = std::str::from_utf8(&buf[..read_len as usize])
                        .ok()
                        .map(str::trim)
                        .filter(|value| !value.is_empty())
                        .map(str::to_owned);
                    on_reopen(route);
                }
                let _ = unsafe { DisconnectNamedPipe(pipe.as_raw_handle()) };
            }
        });

        Ok(Some(InstanceGuard { _mutex: mutex }))
    }
}

#[cfg(target_os = "macos")]
pub use imp::current_executable;
pub use imp::{InstanceGuard, acquire_and_listen, try_handoff};

#[cfg(target_os = "macos")]
// The single-instance listener runs on a worker. Resolve the window on the
// main thread so a queued request cannot activate an already closed window.
pub fn focus_existing<R: tauri::Runtime>(app: &tauri::AppHandle<R>) {
    use tauri::Manager;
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
