#![cfg_attr(not(debug_assertions), windows_subsystem = "windows")]

mod control;
#[cfg(target_os = "macos")]
mod reopen;

use std::collections::VecDeque;
use std::fs::{File, OpenOptions};
use std::io::Write;
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::sync::{Arc, Mutex, mpsc};
use std::thread;
use std::time::Duration;
use tauri::{Manager, WebviewUrl, WebviewWindowBuilder};
use tauri_plugin_deep_link::DeepLinkExt;
use url::Url;

const MAX_PENDING_ROUTES: usize = 32;
const MAX_ROUTE_BYTES: usize = 2_048;
const SHELL_STARTUP_CHALLENGE_ENV: &str = "SAGE_SHELL_STARTUP_CHALLENGE";
const DAEMON_ALREADY_RUNNING_EXIT_CODE: i32 = 73;

#[derive(Clone, Debug, PartialEq, Eq)]
struct OriginPin {
    scheme: String,
    host: String,
    port: u16,
}

impl OriginPin {
    fn from_url(url: &Url) -> Self {
        Self {
            scheme: url.scheme().to_owned(),
            host: url.host_str().expect("validated host").to_owned(),
            port: url.port().expect("validated explicit port"),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum RecoveryView {
    Starting,
    Locked,
    Draining,
    Failed,
    Unavailable,
    Incompatible,
}

impl RecoveryView {
    fn fragment(self) -> &'static str {
        match self {
            Self::Starting => "starting",
            Self::Locked => "locked",
            Self::Draining => "draining",
            Self::Failed => "failed",
            Self::Unavailable => "unavailable",
            Self::Incompatible => "incompatible",
        }
    }
}

#[derive(Default)]
struct ShellSession {
    pin: Option<OriginPin>,
    generation: Option<String>,
    attached: bool,
    pending_routes: VecDeque<String>,
    last_route: Option<String>,
    recovery_view: Option<RecoveryView>,
    browser_fallback: Option<OriginPin>,
}

type SharedSession = Arc<Mutex<ShellSession>>;

struct LaunchAttempt {
    expected_proof: String,
    child: Option<Child>,
    attach_existing: bool,
}

impl LaunchAttempt {
    fn observe_exit(&mut self) -> Result<(), String> {
        let Some(child) = self.child.as_mut() else {
            return Ok(());
        };
        match child.try_wait().map_err(|error| error.to_string())? {
            Some(status) => {
                self.attach_existing = allows_existing_attachment_exit_code(status.code());
                self.child = None;
                Ok(())
            }
            None => Ok(()),
        }
    }

    fn allows_existing_attachment(&mut self) -> Result<bool, String> {
        self.observe_exit()?;
        Ok(self.attach_existing)
    }

    fn hand_off(mut self) {
        if let Some(mut child) = self.child.take() {
            thread::spawn(move || {
                let _ = child.wait();
            });
        }
    }
}

fn allows_existing_attachment_exit_code(code: Option<i32>) -> bool {
    code == Some(DAEMON_ALREADY_RUNNING_EXIT_CODE)
}

#[cfg(target_os = "macos")]
fn early_macos_sage_home() -> PathBuf {
    let user_home = std::env::var_os("HOME")
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from("."));
    let Some(path) = std::env::var_os("SAGE_HOME")
        .map(PathBuf::from)
        .filter(|path| !path.as_os_str().is_empty())
    else {
        return user_home.join(".sage");
    };
    if let Ok(relative) = path.strip_prefix("~") {
        return user_home.join(relative);
    }
    path
}

fn main() {
    let initial_route = route_from_args(std::env::args());
    #[cfg(target_os = "macos")]
    let macos_home = early_macos_sage_home();
    #[cfg(target_os = "macos")]
    if reopen::try_handoff(&macos_home, initial_route.as_deref()) {
        return;
    }

    let session = Arc::new(Mutex::new(ShellSession::default()));
    if let Some(route) = initial_route {
        enqueue_route(&session, route);
    }

    let builder = tauri::Builder::default();
    #[cfg(not(target_os = "macos"))]
    let builder = {
        let single_session = Arc::clone(&session);
        builder.plugin(tauri_plugin_single_instance::init(
            move |app, args, _cwd| {
                if let Some(route) = route_from_args(args) {
                    enqueue_route(&single_session, route);
                }
                focus_main_window(app);
            },
        ))
    };
    builder
        .plugin(tauri_plugin_deep_link::init())
        .setup({
            let session = Arc::clone(&session);
            move |app| {
                #[cfg(target_os = "macos")]
                {
                    let reopen_session = Arc::clone(&session);
                    let reopen_handle = app.handle().clone();
                    match reopen::acquire_and_listen(&macos_home, move |route| {
                        if let Some(route) = route.filter(|r| valid_route(r)) {
                            enqueue_route(&reopen_session, route);
                        }
                        focus_main_window(&reopen_handle);
                    }) {
                        Ok(Some(guard)) => {
                            app.manage(guard);
                        }
                        Ok(None) => {
                            let _ = reopen::try_handoff(
                                &macos_home,
                                route_from_args(std::env::args()).as_deref(),
                            );
                            app.handle().exit(0);
                            return Ok(());
                        }
                        Err(error) => {
                            eprintln!(
                                "SAGE shell: private single-instance listener unavailable: {error}"
                            );
                        }
                    }
                }
                // SSCP negotiation and daemon launch are control-plane work. Keep
                // them independent of WebView construction: on Windows the
                // renderer can transiently stall during initialization, but that
                // must not prevent the verified daemon from starting or exposing
                // its status pipe.
                let app_handle = app.handle().clone();
                let supervisor_session = Arc::clone(&session);
                let (supervisor_started, supervisor_ready) = mpsc::sync_channel(1);
                thread::spawn(move || {
                    supervise(
                        app_handle.clone(),
                        sage_home(&app_handle),
                        supervisor_session,
                        Some(supervisor_started),
                    )
                });
                supervisor_ready
                    .recv_timeout(Duration::from_secs(5))
                    .map_err(|error| {
                        std::io::Error::other(format!(
                            "native-shell control plane did not initialize: {error}"
                        ))
                    })?;

                let nav_session = Arc::clone(&session);
                WebviewWindowBuilder::new(app, "main", WebviewUrl::App("index.html".into()))
                    .title("SAGE")
                    .inner_size(1180.0, 800.0)
                    .min_inner_size(720.0, 520.0)
                    // Windows otherwise maps bundled assets to http://tauri.localhost,
                    // while the fail-closed navigation policy pins the secure asset
                    // origin. This setting makes the builder and policy agree.
                    .use_https_scheme(true)
                    .devtools(cfg!(debug_assertions))
                    .on_navigation(move |url| navigation_allowed(url, &nav_session))
                    .on_new_window({
                        let external_session = Arc::clone(&session);
                        move |url, _| {
                            if external_url_allowed(&url, &external_session) {
                                open_external(url.as_str());
                            }
                            tauri::webview::NewWindowResponse::Deny
                        }
                    })
                    .build()?;

                let deep_session = Arc::clone(&session);
                let deep_handle = app.handle().clone();
                app.deep_link().on_open_url(move |event| {
                    for url in event.urls() {
                        if let Some(route) = parse_deep_link(url.as_str()) {
                            enqueue_route(&deep_session, route);
                        }
                    }
                    focus_main_window(&deep_handle);
                });

                Ok(())
            }
        })
        // Leave a normal main-window close to Tauri/Wry's native lifecycle.
        // CloseRequested first permits Windows to destroy WebView2; the
        // resulting last-window Destroyed event then exits the event loop.
        // Calling AppHandle::exit from CloseRequested races that teardown and
        // can leave the installed Windows shell resident indefinitely. The
        // bundled daemon is a separate process and therefore keeps serving.
        .run(tauri::generate_context!())
        .expect("SAGE native shell runtime failed");
}

fn supervise<R: tauri::Runtime>(
    app: tauri::AppHandle<R>,
    sage_home: PathBuf,
    session: SharedSession,
    mut initialized: Option<mpsc::SyncSender<()>>,
) {
    let mut launch_attempt = None;
    let mut launch_attempted = false;
    loop {
        match control::status(&sage_home) {
            Ok(status) if status.state.can_render() => {
                if status_matches_launch_attempt(&status, &mut launch_attempt) {
                    if let Some(attempt) = launch_attempt.take() {
                        attempt.hand_off();
                    }
                    attach_ready(&app, &session, &status);
                } else {
                    show_recovery(&app, &session, RecoveryView::Incompatible, None);
                }
            }
            Ok(status) => {
                if status_matches_launch_attempt(&status, &mut launch_attempt) {
                    let view = match status.state {
                        control::DaemonState::Starting => RecoveryView::Starting,
                        control::DaemonState::Locked => RecoveryView::Locked,
                        control::DaemonState::Draining => RecoveryView::Draining,
                        control::DaemonState::Failed => RecoveryView::Failed,
                        control::DaemonState::Ready | control::DaemonState::Degraded => {
                            unreachable!()
                        }
                    };
                    show_recovery(&app, &session, view, Some(status.instance_generation));
                } else {
                    show_recovery(&app, &session, RecoveryView::Incompatible, None);
                }
            }
            Err(error) => {
                if let Some(attempt) = launch_attempt.as_mut() {
                    let _ = attempt.observe_exit();
                }
                let view = if error.is_incompatible() {
                    RecoveryView::Incompatible
                } else {
                    if !launch_attempted {
                        launch_attempted = true;
                        if let Ok(attempt) = launch_bundled_daemon(&app, &sage_home) {
                            launch_attempt = Some(attempt);
                            show_recovery(&app, &session, RecoveryView::Starting, None);
                            signal_initialized(&mut initialized);
                            thread::sleep(Duration::from_millis(250));
                            continue;
                        }
                    }
                    RecoveryView::Unavailable
                };
                if view == RecoveryView::Incompatible {
                    let browser_fallback_allowed =
                        launch_attempt_allows_browser_fallback(&error, &mut launch_attempt);
                    let browser_fallback = if browser_fallback_allowed {
                        error.browser_origin().map(OriginPin::from_url)
                    } else {
                        None
                    };
                    show_recovery_with_browser(&app, &session, view, None, browser_fallback);
                } else {
                    show_recovery(&app, &session, view, None);
                }
            }
        }
        signal_initialized(&mut initialized);
        thread::sleep(Duration::from_millis(250));
    }
}

fn signal_initialized(initialized: &mut Option<mpsc::SyncSender<()>>) {
    if let Some(sender) = initialized.take() {
        let _ = sender.send(());
    }
}

fn launch_attempt_allows_browser_fallback(
    error: &control::StatusError,
    launch_attempt: &mut Option<LaunchAttempt>,
) -> bool {
    let Some(attempt) = launch_attempt.as_mut() else {
        return true;
    };
    // A browser handoff still requires the startup proof unless the child
    // conclusively lost the daemon instance-lock race.
    error.startup_proof() == Some(attempt.expected_proof.as_str())
        || attempt.allows_existing_attachment().unwrap_or(false)
}

fn status_matches_launch_attempt(
    status: &control::Status,
    launch_attempt: &mut Option<LaunchAttempt>,
) -> bool {
    let Some(attempt) = launch_attempt.as_mut() else {
        return true;
    };
    if status.startup_proof == attempt.expected_proof {
        return true;
    }
    // A daemon that was already acquiring the authoritative instance lock can
    // win a race with our bounded launch. Only the dedicated lock-contention
    // exit result means this child never owned the daemon; any other child exit
    // leaves the startup proof mandatory and fails closed.
    attempt.allows_existing_attachment().unwrap_or(false)
}

fn launch_bundled_daemon<R: tauri::Runtime>(
    app: &tauri::AppHandle<R>,
    sage_home: &std::path::Path,
) -> Result<LaunchAttempt, String> {
    let daemon = bundled_daemon_path(app)?;
    let mut launch_log = open_launch_log(sage_home)?;
    writeln!(launch_log, "\n--- SAGE native shell daemon launch ---")
        .map_err(|error| format!("write native-shell launch log: {error}"))?;
    let launch_stdout = launch_log
        .try_clone()
        .map_err(|error| format!("duplicate native-shell launch log: {error}"))?;
    let mut challenge = [0u8; 32];
    getrandom::fill(&mut challenge).map_err(|error| error.to_string())?;
    let expected_proof = control::startup_proof(&challenge);
    let mut child = Command::new(daemon)
        .arg("serve")
        .env("SAGE_NO_BROWSER", "1")
        .env(SHELL_STARTUP_CHALLENGE_ENV, "1")
        .stdin(Stdio::piped())
        .stdout(Stdio::from(launch_stdout))
        .stderr(Stdio::from(launch_log))
        .spawn()
        .map_err(|error| format!("start bundled SAGE daemon: {error}"))?;
    let Some(mut stdin) = child.stdin.take() else {
        let _ = child.kill();
        let _ = child.wait();
        return Err("bundled SAGE daemon did not expose its startup pipe".into());
    };
    if let Err(error) = stdin.write_all(&challenge) {
        drop(stdin);
        let _ = child.kill();
        let _ = child.wait();
        return Err(format!("send native-shell startup challenge: {error}"));
    }
    // Closing the anonymous pipe is part of the one-shot protocol. The daemon
    // reads exactly 32 bytes before it creates the control endpoint.
    drop(stdin);
    Ok(LaunchAttempt {
        expected_proof,
        child: Some(child),
        attach_existing: false,
    })
}

fn open_launch_log(sage_home: &std::path::Path) -> Result<File, String> {
    let log_dir = sage_home.join("logs");
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt;
        let mut builder = std::fs::DirBuilder::new();
        builder.recursive(true).mode(0o700);
        builder
            .create(&log_dir)
            .map_err(|error| format!("create SAGE log directory: {error}"))?;
    }
    #[cfg(not(unix))]
    std::fs::create_dir_all(&log_dir)
        .map_err(|error| format!("create SAGE log directory: {error}"))?;

    let log_path = log_dir.join("sage.log");
    #[cfg(unix)]
    {
        use std::os::unix::fs::{MetadataExt, PermissionsExt};
        let euid = current_unix_euid();
        let dir_meta = log_dir
            .symlink_metadata()
            .map_err(|error| format!("inspect SAGE log directory: {error}"))?;
        if dir_meta.file_type().is_symlink() || !dir_meta.is_dir() || dir_meta.uid() != euid {
            return Err("refusing unsafe SAGE log directory".into());
        }
        if dir_meta.permissions().mode() & 0o077 != 0 {
            std::fs::set_permissions(&log_dir, std::fs::Permissions::from_mode(0o700))
                .map_err(|error| format!("tighten SAGE log directory mode: {error}"))?;
        }
        if let Ok(meta) = log_path.symlink_metadata()
            && (meta.file_type().is_symlink() || !meta.is_file() || meta.uid() != euid)
        {
            return Err("refusing unsafe SAGE launch log path".into());
        }
    }
    #[cfg(not(unix))]
    {
        if let Ok(meta) = log_dir.symlink_metadata()
            && meta.file_type().is_symlink()
        {
            return Err("refusing symlinked SAGE log directory".into());
        }
        if let Ok(meta) = log_path.symlink_metadata()
            && meta.file_type().is_symlink()
        {
            return Err("refusing symlinked SAGE launch log".into());
        }
    }
    let mut options = OpenOptions::new();
    options.create(true).append(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
        #[cfg(target_os = "macos")]
        {
            const O_NOFOLLOW: i32 = 0x0100;
            options.custom_flags(O_NOFOLLOW);
        }
        #[cfg(all(target_os = "linux", any(target_arch = "aarch64", target_arch = "arm")))]
        {
            const O_NOFOLLOW: i32 = 0x8000;
            options.custom_flags(O_NOFOLLOW);
        }
        #[cfg(all(
            target_os = "linux",
            not(any(target_arch = "aarch64", target_arch = "arm"))
        ))]
        {
            const O_NOFOLLOW: i32 = 0x20000;
            options.custom_flags(O_NOFOLLOW);
        }
    }
    let file = options
        .open(&log_path)
        .map_err(|error| format!("open SAGE launch log: {error}"))?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::{MetadataExt, PermissionsExt};
        let meta = file
            .metadata()
            .map_err(|error| format!("stat SAGE launch log: {error}"))?;
        if !meta.is_file() || meta.uid() != current_unix_euid() {
            return Err("refusing non-regular or foreign-owned SAGE launch log".into());
        }
        if meta.permissions().mode() & 0o077 != 0 {
            file.set_permissions(std::fs::Permissions::from_mode(0o600))
                .map_err(|error| format!("tighten SAGE launch log mode: {error}"))?;
        }
    }
    Ok(file)
}

#[cfg(unix)]
fn current_unix_euid() -> u32 {
    unsafe extern "C" {
        fn geteuid() -> u32;
    }
    // SAFETY: POSIX geteuid has no preconditions and cannot fail.
    unsafe { geteuid() }
}

fn bundled_daemon_path<R: tauri::Runtime>(app: &tauri::AppHandle<R>) -> Result<PathBuf, String> {
    let filename = if cfg!(windows) {
        "sage-gui.exe"
    } else {
        "sage-gui"
    };
    let path = app
        .path()
        .resource_dir()
        .map_err(|error| format!("locate bundled SAGE daemon: {error}"))?
        .join("binaries")
        .join(filename);
    let metadata = std::fs::metadata(&path)
        .map_err(|error| format!("bundled SAGE daemon is unavailable: {error}"))?;
    if !metadata.is_file() {
        return Err("bundled SAGE daemon path is not a regular file".into());
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        if metadata.permissions().mode() & 0o111 == 0 {
            return Err("bundled SAGE daemon is not executable".into());
        }
    }
    Ok(path)
}

fn attach_ready<R: tauri::Runtime>(
    app: &tauri::AppHandle<R>,
    session: &SharedSession,
    status: &control::Status,
) {
    let Some(window) = app.get_webview_window("main") else {
        return;
    };
    let Ok(origin) = control::validate_origin(&status.ui_origin) else {
        show_recovery(app, session, RecoveryView::Incompatible, None);
        return;
    };
    let pin = OriginPin::from_url(&origin);

    let current_url = window.url().ok();
    let (should_navigate, route) = {
        let mut state = session.lock().expect("shell session lock");
        remember_current_route(&mut state, current_url.as_ref());
        let changed = !state.attached
            || state.generation.as_deref() != Some(status.instance_generation.as_str())
            || state.pin.as_ref() != Some(&pin);
        state.pin = Some(pin.clone());
        state.generation = Some(status.instance_generation.clone());
        state.attached = true;
        state.recovery_view = None;
        state.browser_fallback = None;
        let route = state
            .pending_routes
            .pop_front()
            .or_else(|| changed.then(|| state.last_route.clone()).flatten());
        if let Some(route) = &route {
            state.last_route = Some(route.clone());
        }
        (changed || route.is_some(), route)
    };

    if should_navigate {
        let url = pinned_ui_url(&pin, route.as_deref());
        if window.navigate(url).is_err() {
            show_recovery(app, session, RecoveryView::Unavailable, None);
        }
    }
}

fn show_recovery<R: tauri::Runtime>(
    app: &tauri::AppHandle<R>,
    session: &SharedSession,
    view: RecoveryView,
    generation: Option<String>,
) {
    show_recovery_with_browser(app, session, view, generation, None);
}

fn show_recovery_with_browser<R: tauri::Runtime>(
    app: &tauri::AppHandle<R>,
    session: &SharedSession,
    view: RecoveryView,
    generation: Option<String>,
    browser_fallback: Option<OriginPin>,
) {
    let Some(window) = app.get_webview_window("main") else {
        return;
    };
    let current_url = window.url().ok();
    let should_navigate = {
        let mut state = session.lock().expect("shell session lock");
        remember_current_route(&mut state, current_url.as_ref());
        let changed = state.recovery_view != Some(view)
            || state.attached
            || state.browser_fallback != browser_fallback;
        state.pin = None;
        state.attached = false;
        if let Some(generation) = generation {
            state.generation = Some(generation);
        }
        state.recovery_view = Some(view);
        state.browser_fallback = browser_fallback.clone();
        changed
    };
    if should_navigate {
        let _ = window.navigate(recovery_url(view, browser_fallback.as_ref()));
    }
}

fn remember_current_route(state: &mut ShellSession, current: Option<&Url>) {
    let (Some(pin), Some(url)) = (state.pin.as_ref(), current) else {
        return;
    };
    if url_matches_pin(url, pin)
        && let Some(fragment) = url.fragment()
        && valid_route(fragment)
    {
        state.last_route = Some(fragment.to_owned());
    }
}

fn enqueue_route(session: &SharedSession, route: String) {
    let mut state = session.lock().expect("shell session lock");
    if state.pending_routes.len() == MAX_PENDING_ROUTES {
        state.pending_routes.pop_front();
    }
    state.pending_routes.push_back(route);
}

fn focus_main_window<R: tauri::Runtime, M: Manager<R>>(manager: &M) {
    if let Some(window) = manager.get_webview_window("main") {
        let _ = window.show();
        let _ = window.unminimize();
        let _ = window.set_focus();
    }
}

fn sage_home<R: tauri::Runtime>(app: &tauri::AppHandle<R>) -> PathBuf {
    std::env::var_os("SAGE_HOME")
        .map(PathBuf::from)
        .unwrap_or_else(|| {
            app.path()
                .home_dir()
                .expect("home directory unavailable")
                .join(".sage")
        })
}

fn navigation_allowed(url: &Url, session: &SharedSession) -> bool {
    let mut state = session.lock().expect("shell session lock");
    if bundled_asset_url(url) {
        return true;
    }
    let allowed = state
        .pin
        .as_ref()
        .is_some_and(|pin| url_matches_pin(url, pin));
    if allowed {
        remember_current_route(&mut state, Some(url));
    }
    allowed
}

fn bundled_asset_url(url: &Url) -> bool {
    let no_credentials = url.username().is_empty() && url.password().is_none();
    no_credentials
        && ((url.scheme() == "tauri" && url.host_str() == Some("localhost"))
            || (url.scheme() == "https" && url.host_str() == Some("tauri.localhost")))
}

fn url_matches_pin(url: &Url, pin: &OriginPin) -> bool {
    url.scheme() == pin.scheme
        && url
            .host_str()
            .is_some_and(|candidate| candidate.eq_ignore_ascii_case(&pin.host))
        && url.port() == Some(pin.port)
        && url.username().is_empty()
        && url.password().is_none()
}

fn pinned_ui_url(pin: &OriginPin, route: Option<&str>) -> Url {
    let mut url = Url::parse(&format!(
        "{}://{}:{}/ui/",
        pin.scheme,
        format_host(&pin.host),
        pin.port
    ))
    .expect("validated pin builds a URL");
    if let Some(route) = route {
        url.set_fragment(Some(route));
    }
    url
}

fn format_host(host: &str) -> String {
    if host.contains(':') {
        format!("[{host}]")
    } else {
        host.to_owned()
    }
}

#[cfg(windows)]
fn recovery_base_url() -> Url {
    Url::parse("https://tauri.localhost/index.html").expect("static recovery URL")
}

#[cfg(not(windows))]
fn recovery_base_url() -> Url {
    Url::parse("tauri://localhost/index.html").expect("static recovery URL")
}

fn recovery_url(view: RecoveryView, browser_fallback: Option<&OriginPin>) -> Url {
    let mut url = recovery_base_url();
    if let Some(pin) = browser_fallback {
        let browser_url = pinned_ui_url(pin, None);
        url.query_pairs_mut()
            .append_pair("browser", browser_url.as_str());
    }
    url.set_fragment(Some(view.fragment()));
    url
}

fn route_from_args<I, S>(args: I) -> Option<String>
where
    I: IntoIterator<Item = S>,
    S: AsRef<str>,
{
    args.into_iter()
        .find_map(|arg| parse_deep_link(arg.as_ref()))
}

fn allowed_external_host(host: &str) -> bool {
    let host = host.strip_suffix('.').unwrap_or(host).to_ascii_lowercase();
    if host.is_empty() || host.starts_with('.') || host.contains("..") {
        return false;
    }
    matches!(
        host.as_str(),
        "github.com"
            | "l33tdawg.github.io"
            | "sageprotocol.ai"
            | "sage.foundation"
            | "platform.openai.com"
            | "developers.openai.com"
            | "chatgpt.com"
            | "dash.cloudflare.com"
    ) || host.ends_with(".sageprotocol.ai")
        || host.ends_with(".sage.foundation")
}

fn safe_external_url(url: &Url) -> bool {
    url.scheme() == "https"
        && url.port().is_none()
        && url.username().is_empty()
        && url.password().is_none()
        && url.host_str().is_some_and(allowed_external_host)
}

fn external_url_allowed(url: &Url, session: &SharedSession) -> bool {
    if safe_external_url(url) {
        return true;
    }
    let state = session.lock().expect("shell session lock");
    state.browser_fallback.as_ref().is_some_and(|pin| {
        url_matches_pin(url, pin)
            && url.path() == "/ui/"
            && url.query().is_none()
            && url.fragment().is_none()
    })
}

#[cfg(any(target_os = "macos", target_os = "linux"))]
fn scrub_sage_env(cmd: &mut Command) {
    for (key, _) in std::env::vars_os() {
        if key
            .to_str()
            .is_some_and(|name| name.to_ascii_uppercase().starts_with("SAGE_"))
        {
            cmd.env_remove(&key);
        }
    }
}

#[cfg(target_os = "macos")]
fn open_external(url: &str) {
    if !url.starts_with("https://") && !url.starts_with("http://") {
        return;
    }
    let mut cmd = std::process::Command::new("/usr/bin/open");
    scrub_sage_env(&mut cmd);
    let _ = cmd.arg("--").arg(url).spawn();
}

#[cfg(target_os = "linux")]
fn open_external(url: &str) {
    // xdg-open does not accept `--`; require an explicit http(s):// scheme
    // prefix so `url` can never be parsed as an option flag.
    if !url.starts_with("https://") && !url.starts_with("http://") {
        return;
    }
    let mut cmd = std::process::Command::new("xdg-open");
    scrub_sage_env(&mut cmd);
    let _ = cmd.arg(url).spawn();
}

#[cfg(windows)]
fn open_external(url: &str) {
    use std::iter;
    use windows_sys::Win32::UI::Shell::ShellExecuteW;
    let operation: Vec<u16> = "open".encode_utf16().chain(iter::once(0)).collect();
    let target: Vec<u16> = url.encode_utf16().chain(iter::once(0)).collect();
    unsafe {
        ShellExecuteW(
            std::ptr::null_mut(),
            operation.as_ptr(),
            target.as_ptr(),
            std::ptr::null(),
            std::ptr::null(),
            1,
        );
    }
}

fn parse_deep_link(raw: &str) -> Option<String> {
    let url = Url::parse(raw).ok()?;
    if url.scheme() != "sage"
        || url.query().is_some()
        || url.fragment().is_some()
        || !url.username().is_empty()
    {
        return None;
    }
    let host = url.host_str()?;
    if !matches!(host, "brain" | "search" | "pipeline" | "tasks" | "settings") {
        return None;
    }
    let path = url.path().trim_matches('/');
    let route = if path.is_empty() {
        format!("/{host}")
    } else {
        format!("/{host}/{path}")
    };
    valid_route(&route).then_some(route)
}

fn valid_route(route: &str) -> bool {
    !route.is_empty()
        && route.len() <= MAX_ROUTE_BYTES
        && route
            .chars()
            .all(|character| character.is_ascii_alphanumeric() || "-_/".contains(character))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn deep_links_are_bounded_routes() {
        assert_eq!(
            parse_deep_link("sage://search/agent-123"),
            Some("/search/agent-123".into())
        );
        assert_eq!(parse_deep_link("sage://tasks"), Some("/tasks".into()));
        assert_eq!(parse_deep_link("sage://admin/root"), None);
        assert_eq!(parse_deep_link("sage://search/a?token=secret"), None);
        assert_eq!(parse_deep_link("javascript:alert(1)"), None);
        assert_eq!(
            parse_deep_link(&format!("sage://search/{}", "a".repeat(MAX_ROUTE_BYTES))),
            None
        );
    }

    #[test]
    fn only_bundled_assets_and_pinned_origin_can_navigate() {
        let session = Arc::new(Mutex::new(ShellSession {
            pin: Some(OriginPin {
                scheme: "http".into(),
                host: "127.0.0.1".into(),
                port: 8080,
            }),
            ..ShellSession::default()
        }));
        assert!(navigation_allowed(
            &Url::parse("http://127.0.0.1:8080/ui/#/brain").unwrap(),
            &session
        ));
        {
            let state = session.lock().unwrap();
            assert_eq!(state.last_route.as_deref(), Some("/brain"));
        }
        assert!(navigation_allowed(
            &Url::parse("https://tauri.localhost/index.html#starting").unwrap(),
            &session
        ));
        assert!(!navigation_allowed(
            &Url::parse("http://tauri.localhost/index.html").unwrap(),
            &session
        ));
        assert!(!navigation_allowed(
            &Url::parse("http://127.0.0.1:8081/ui/#/tasks").unwrap(),
            &session
        ));
        assert!(!navigation_allowed(
            &Url::parse("file:///tmp/key").unwrap(),
            &session
        ));
        assert!(!navigation_allowed(
            &Url::parse("data:text/html,nope").unwrap(),
            &session
        ));
        assert_eq!(
            session.lock().unwrap().last_route.as_deref(),
            Some("/brain")
        );
    }

    #[test]
    fn external_handoff_accepts_only_credential_free_https() {
        assert!(safe_external_url(
            &Url::parse("https://sage.foundation/docs").unwrap()
        ));
        assert!(safe_external_url(
            &Url::parse("https://github.com/l33tdawg/sage").unwrap()
        ));
        assert!(safe_external_url(
            &Url::parse("https://l33tdawg.github.io/sage/").unwrap()
        ));
        assert!(safe_external_url(
            &Url::parse("https://dash.cloudflare.com/sign-up").unwrap()
        ));
        assert!(safe_external_url(
            &Url::parse("https://chatgpt.com/#settings/Connectors").unwrap()
        ));
        assert!(!safe_external_url(
            &Url::parse("http://sage.foundation/docs").unwrap()
        ));
        assert!(!safe_external_url(
            &Url::parse("https://user@sage.foundation/docs").unwrap()
        ));
        assert!(!safe_external_url(
            &Url::parse("https://evil.example/exfil").unwrap()
        ));
        assert!(!safe_external_url(
            &Url::parse("https://github.com.evil.example/").unwrap()
        ));
        assert!(!safe_external_url(
            &Url::parse("https://github.com:8443/l33tdawg/sage").unwrap()
        ));
        assert!(!safe_external_url(
            &Url::parse("https://.sageprotocol.ai/docs").unwrap()
        ));
        assert!(!safe_external_url(
            &Url::parse("https://github.com../l33tdawg/sage").unwrap()
        ));
    }

    #[test]
    fn browser_fallback_is_exactly_the_authenticated_ui_root() {
        let session = Arc::new(Mutex::new(ShellSession {
            browser_fallback: Some(OriginPin {
                scheme: "http".into(),
                host: "127.0.0.1".into(),
                port: 8080,
            }),
            ..ShellSession::default()
        }));
        assert!(external_url_allowed(
            &Url::parse("http://127.0.0.1:8080/ui/").unwrap(),
            &session
        ));
        assert!(!external_url_allowed(
            &Url::parse("http://127.0.0.1:8080/v1/memory").unwrap(),
            &session
        ));
        assert!(!external_url_allowed(
            &Url::parse("http://127.0.0.1:8081/ui/").unwrap(),
            &session
        ));
    }

    #[test]
    fn recovery_url_carries_only_the_validated_browser_fallback() {
        let pin = OriginPin {
            scheme: "http".into(),
            host: "127.0.0.1".into(),
            port: 8080,
        };
        let url = recovery_url(RecoveryView::Incompatible, Some(&pin));
        assert_eq!(url.fragment(), Some("incompatible"));
        assert_eq!(
            url.query_pairs()
                .find(|(key, _)| key == "browser")
                .map(|(_, value)| value.into_owned()),
            Some("http://127.0.0.1:8080/ui/".into())
        );
    }

    #[test]
    fn launch_output_uses_the_existing_sage_log_location() {
        let home =
            std::env::temp_dir().join(format!("sage-shell-launch-log-test-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&home);
        let mut log = open_launch_log(&home).expect("open launch log");
        writeln!(log, "fixture launch output").expect("write launch log");
        drop(log);

        let path = home.join("logs").join("sage.log");
        assert_eq!(
            std::fs::read_to_string(&path).expect("read launch log"),
            "fixture launch output\n"
        );
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = std::fs::metadata(&path)
                .expect("stat launch log")
                .permissions()
                .mode();
            assert_eq!(mode & 0o077, 0);

            std::fs::remove_file(&path).expect("remove log before symlink check");
            let decoy = home.join("decoy.txt");
            std::fs::write(&decoy, "decoy").expect("write decoy");
            std::os::unix::fs::symlink(&decoy, &path).expect("create symlink");
            assert!(open_launch_log(&home).is_err());
        }
        std::fs::remove_dir_all(home).expect("remove launch log fixture");
    }

    #[test]
    fn pending_routes_are_bounded_and_ordered() {
        let session = Arc::new(Mutex::new(ShellSession::default()));
        for index in 0..(MAX_PENDING_ROUTES + 2) {
            enqueue_route(&session, format!("/tasks/{index}"));
        }
        let state = session.lock().unwrap();
        assert_eq!(state.pending_routes.len(), MAX_PENDING_ROUTES);
        assert_eq!(state.pending_routes.front().unwrap(), "/tasks/2");
    }

    // The single-instance plugin hands a second launch's argv to
    // route_from_args and enqueues whatever it returns. That seam is what makes
    // `open sage://tasks` reach an already-running window, and it is not
    // reachable from the black-box package harnesses: the route is delivered to
    // the webview as a URL fragment, so it never reaches the daemon and leaves
    // no observable trace outside this process.
    #[test]
    fn a_relaunch_forwards_only_a_bounded_route_from_its_arguments() {
        // A real second launch: argv[0] is the executable, not a route.
        assert_eq!(
            route_from_args(["/Applications/SAGE.app/Contents/MacOS/SAGE", "sage://tasks"]),
            Some("/tasks".into())
        );
        // The first valid route wins rather than the last.
        assert_eq!(
            route_from_args(["sage", "sage://brain", "sage://settings"]),
            Some("/brain".into())
        );
        // Ordinary launches carry no route at all.
        assert_eq!(
            route_from_args(["/Applications/SAGE.app/Contents/MacOS/SAGE"]),
            None
        );
        assert_eq!(route_from_args(Vec::<String>::new()), None);
        // Rejected deep links must not become routes just because they arrived
        // through argv instead of the OS handler.
        assert_eq!(route_from_args(["sage", "sage://admin/root"]), None);
        assert_eq!(
            route_from_args(["sage", "sage://search/a?token=secret"]),
            None
        );
        assert_eq!(route_from_args(["sage", "javascript:alert(1)"]), None);
        assert_eq!(route_from_args(["sage", "file:///etc/passwd"]), None);
        assert_eq!(route_from_args(["sage", "--some-flag", "not-a-url"]), None);
        // A rejected argument must not mask a later valid one.
        assert_eq!(
            route_from_args(["sage", "sage://admin/root", "sage://tasks"]),
            Some("/tasks".into())
        );
    }

    #[test]
    fn a_forwarded_relaunch_route_reaches_the_pending_queue() {
        let session = Arc::new(Mutex::new(ShellSession::default()));
        if let Some(route) = route_from_args(["sage", "sage://search/agent-123"]) {
            enqueue_route(&session, route);
        }
        // A rejected link in the same position must enqueue nothing.
        if let Some(route) = route_from_args(["sage", "sage://admin/root"]) {
            enqueue_route(&session, route);
        }
        let state = session.lock().unwrap();
        assert_eq!(state.pending_routes.len(), 1);
        assert_eq!(state.pending_routes.front().unwrap(), "/search/agent-123");
    }

    #[test]
    fn only_explicit_lock_contention_allows_attachment_without_proof() {
        assert!(allows_existing_attachment_exit_code(Some(
            DAEMON_ALREADY_RUNNING_EXIT_CODE
        )));
        assert!(!allows_existing_attachment_exit_code(Some(1)));
        assert!(!allows_existing_attachment_exit_code(None));
    }

    #[test]
    fn browser_fallback_keeps_the_spawn_proof_boundary() {
        let matching = control::StatusError::Incompatible {
            message: "version skew".into(),
            browser_origin: Some(Box::new(Url::parse("http://127.0.0.1:8080").unwrap())),
            startup_proof: Some("expected".into()),
        };
        let missing = control::StatusError::Incompatible {
            message: "version skew".into(),
            browser_origin: Some(Box::new(Url::parse("http://127.0.0.1:8080").unwrap())),
            startup_proof: None,
        };

        let mut ordinary_attach = None;
        assert!(launch_attempt_allows_browser_fallback(
            &missing,
            &mut ordinary_attach
        ));

        let mut spawned = Some(LaunchAttempt {
            expected_proof: "expected".into(),
            child: None,
            attach_existing: false,
        });
        assert!(launch_attempt_allows_browser_fallback(
            &matching,
            &mut spawned
        ));
        assert!(!launch_attempt_allows_browser_fallback(
            &missing,
            &mut spawned
        ));

        spawned.as_mut().unwrap().attach_existing = true;
        assert!(launch_attempt_allows_browser_fallback(
            &missing,
            &mut spawned
        ));
    }
}
